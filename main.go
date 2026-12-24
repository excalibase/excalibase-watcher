package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/excalibase/watcher-go/internal/config"
	"github.com/excalibase/watcher-go/internal/health"
	mysqllistener "github.com/excalibase/watcher-go/internal/mysql"
	natsPublisher "github.com/excalibase/watcher-go/internal/nats"
	pglistener "github.com/excalibase/watcher-go/internal/postgres"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/spf13/cobra"
)

var cfgFile string

var rootCmd = &cobra.Command{
	Use:   "watcher",
	Short: "excalibase-watcher — CDC agent for PostgreSQL and MySQL",
	Long:  "Streams Change Data Capture events from PostgreSQL WAL and MySQL binlog to NATS JetStream.",
	RunE: func(cmd *cobra.Command, args []string) error {
		return run()
	},
}

func init() {
	rootCmd.PersistentFlags().StringVar(&cfgFile, "config", "config.yaml", "config file path")
}

func run() error {
	cfg, err := config.Load(cfgFile)
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	service := cdc.NewService()
	defer service.Shutdown()

	pub, stopPub, err := startNATS(ctx, cfg, service)
	if err != nil {
		return err
	}
	if stopPub != nil {
		defer stopPub()
	}

	// Serving health before the listeners start keeps a pod that is waiting
	// for its database alive, and not ready, instead of restarting it.
	var starting atomic.Bool
	starting.Store(true)
	var pgListener atomic.Pointer[pglistener.Listener]
	server := startHTTPServer(cfg, service, pub, starting.Load, func() bool {
		listener := pgListener.Load()
		return listener == nil || listener.SlotUsable()
	})

	listener, err := startPostgres(ctx, cfg, service, pub)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	if listener != nil {
		pgListener.Store(listener)
		defer listener.Stop()
	}

	mysqlListener, err := startMySQL(ctx, cfg, service, pub)
	if err != nil {
		return err
	}
	if mysqlListener != nil {
		defer mysqlListener.Stop()
	}

	starting.Store(false)
	slog.Info("excalibase-watcher started")
	runErr := waitForShutdown(ctx, publisherFailures(pub), mysqlFailures(mysqlListener))

	slog.Info("shutting down...")
	stop()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		slog.Warn("HTTP server shutdown error", "error", err)
	}

	return runErr
}

func startNATS(ctx context.Context, cfg *config.Config, service *cdc.Service) (*natsPublisher.Publisher, func(), error) {
	if !cfg.NATS.Enabled {
		return nil, nil, nil
	}
	pub := natsPublisher.NewPublisher(cfg.NATS, service)
	if err := pub.Start(ctx); err != nil {
		return nil, nil, fmt.Errorf("starting NATS publisher: %w", err)
	}
	slog.Info("NATS JetStream publisher started; connecting in the background")
	return pub, pub.Stop, nil
}

func startPostgres(ctx context.Context, cfg *config.Config, service *cdc.Service, pub *natsPublisher.Publisher) (*pglistener.Listener, error) {
	if !cfg.Postgres.Enabled {
		return nil, nil
	}
	pgListener, err := pglistener.NewListener(cfg.Postgres, service)
	if err != nil {
		return nil, fmt.Errorf("creating postgres listener: %w", err)
	}
	pgListener.SetStreamID(cfg.NATS.SubjectPrefix)
	if pub != nil {
		// Wired before Start so no event can be published without being observed;
		// the slot is only confirmed up to what NATS has acknowledged.
		pub.AddOnPublished(pgListener.PublishedObserver())
		if cfg.Postgres.Mode == config.ModeDocumentDB {
			store, err := pglistener.NewKVNameStore(ctx, pub.JetStream(), cfg.Postgres.NamesBucket,
				pglistener.NamesKey(cfg.NATS.SubjectPrefix, cfg.Postgres.SlotName), cfg.Postgres.NamesReplicas)
			if err != nil {
				return nil, fmt.Errorf("opening the documentdb names store: %w", err)
			}
			pgListener.SetNameStore(store)
		}
	}
	if err := pgListener.Start(ctx); err != nil {
		return nil, fmt.Errorf("starting postgres listener: %w", err)
	}
	service.MarkRunning()
	slog.Info("PostgreSQL CDC listener started")
	return pgListener, nil
}

func startMySQL(ctx context.Context, cfg *config.Config, service *cdc.Service, pub *natsPublisher.Publisher) (*mysqllistener.Listener, error) {
	if !cfg.MySQL.Enabled {
		return nil, nil
	}
	mysqlListener, err := mysqllistener.NewListener(cfg.MySQL, service)
	if err != nil {
		return nil, fmt.Errorf("creating mysql listener: %w", err)
	}
	if pub != nil {
		// Wired before Start: the offset only advances past transactions
		// whose every row NATS has acknowledged.
		pub.AddOnPublished(mysqlListener.PublishedObserver())
		if cfg.MySQL.OffsetFile == "" {
			store, err := mysqllistener.NewKVOffsetStore(ctx, pub.JetStream(), cfg.MySQL.OffsetBucket,
				mysqllistener.OffsetKey(cfg.NATS.SubjectPrefix, cfg.MySQL.Schema), cfg.MySQL.OffsetReplicas)
			if err != nil {
				return nil, fmt.Errorf("opening mysql offset store: %w", err)
			}
			mysqlListener.SetOffsetStore(store)
		}
	}
	if err := mysqlListener.Start(ctx); err != nil {
		return nil, fmt.Errorf("starting mysql listener: %w", err)
	}
	service.MarkRunning()
	slog.Info("MySQL CDC listener started")
	return mysqlListener, nil
}

func startHTTPServer(cfg *config.Config, service *cdc.Service, pub *natsPublisher.Publisher,
	isStarting, slotUsable func() bool) *http.Server {
	checker := health.NewChecker(service.IsRunning, service.TotalSubscriberCount).
		WithStartup(isStarting).
		WithReadiness("replication slot dropped or invalidated", slotUsable)
	if pub != nil {
		checker = checker.WithReadiness("NATS not connected", pub.Ready)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", checker.HealthHandler)
	mux.HandleFunc("/readyz", checker.ReadyHandler)
	if cfg.Metrics.Enabled {
		mux.Handle("/metrics", promhttp.Handler())
	}

	server := &http.Server{
		Addr:         fmt.Sprintf("%s:%d", cfg.Health.BindAddress, cfg.Health.Port),
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  30 * time.Second,
	}

	go func() {
		slog.Info("HTTP server starting", "addr", server.Addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("HTTP server error", "error", err)
		}
	}()

	return server
}

// publisherFailures is nil without a publisher; receiving from it blocks forever.
func publisherFailures(pub *natsPublisher.Publisher) <-chan error {
	if pub == nil {
		return nil
	}
	return pub.Failed()
}

func mysqlFailures(listener *mysqllistener.Listener) <-chan error {
	if listener == nil {
		return nil
	}
	return listener.Failed()
}

func waitForShutdown(ctx context.Context, natsFailures, mysqlFailures <-chan error) error {
	select {
	case <-ctx.Done():
		return nil
	case err := <-natsFailures:
		return fmt.Errorf("NATS publisher: %w", err)
	case err := <-mysqlFailures:
		return fmt.Errorf("MySQL listener: %w", err)
	}
}

func main() {
	if err := rootCmd.Execute(); err != nil {
		os.Exit(1)
	}
}
