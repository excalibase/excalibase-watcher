//go:build integration && linux

package postgres

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	dockerclient "github.com/docker/docker/client"
	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcnetwork "github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// deadBound is how long the client may take to give up on a vanished server:
// the 25s limit plus the kernel's retransmission timer granularity.
const deadBound = 45 * time.Second

// cuttable is a Postgres reached by its own address on a network it can be
// taken off, which drops packets and closes nothing (EXC-1043).
type cuttable struct {
	url     string
	id      string
	network string
	docker  *dockerclient.Client
}

func startCuttablePostgres(t *testing.T) *cuttable {
	t.Helper()
	ctx := context.Background()
	nw, err := tcnetwork.New(ctx)
	if err != nil {
		t.Fatalf("network: %v", err)
	}
	t.Cleanup(func() { _ = nw.Remove(context.Background()) })
	container, err := tcpostgres.Run(ctx, "postgres:16-alpine",
		tcpostgres.WithDatabase("testdb"),
		tcpostgres.WithUsername("testuser"),
		tcpostgres.WithPassword("testpass"),
		tcnetwork.WithNetwork(nil, nw),
		testcontainers.CustomizeRequest(testcontainers.GenericContainerRequest{
			ContainerRequest: testcontainers.ContainerRequest{
				Cmd: []string{"-c", "wal_level=logical"},
			},
		}),
		testcontainers.WithWaitStrategy(wait.ForLog("database system is ready to accept connections").
			WithOccurrence(2).WithStartupTimeout(time.Minute)),
	)
	if err != nil {
		t.Fatalf("starting postgres: %v", err)
	}
	t.Cleanup(func() { _ = container.Terminate(context.Background()) })
	ip, err := container.ContainerIP(ctx)
	if err != nil {
		t.Fatalf("container address: %v", err)
	}
	docker, err := dockerclient.NewClientWithOpts(dockerclient.FromEnv, dockerclient.WithAPIVersionNegotiation())
	if err != nil {
		t.Fatalf("docker client: %v", err)
	}
	t.Cleanup(func() { _ = docker.Close() })
	u := url.URL{Scheme: "postgres", User: url.UserPassword("testuser", "testpass"),
		Host: net.JoinHostPort(ip, "5432"), Path: "/testdb", RawQuery: "sslmode=disable"}
	return &cuttable{url: u.String(), id: container.GetContainerID(), network: nw.Name, docker: docker}
}

func (c *cuttable) cut(t *testing.T) {
	t.Helper()
	if err := c.docker.NetworkDisconnect(context.Background(), c.network, c.id, true); err != nil {
		t.Fatalf("cutting the network: %v", err)
	}
}

func (c *cuttable) restore(t *testing.T) {
	t.Helper()
	if err := c.docker.NetworkConnect(context.Background(), c.network, c.id, nil); err != nil {
		t.Fatalf("restoring the network: %v", err)
	}
}

// requireGivesUp runs call, which has to send to the vanished server, and
// fails unless it returns an error within deadBound.
func requireGivesUp(t *testing.T, call func(ctx context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), deadBound)
	defer cancel()
	started := time.Now()
	err := call(ctx)
	if err == nil {
		t.Fatal("a call to a vanished server succeeded")
	}
	if ctx.Err() != nil {
		t.Fatalf("still waiting on the vanished server after %s: %v", deadBound, err)
	}
	t.Logf("gave up after %s: %v", time.Since(started).Round(time.Second), err)
}

func TestVanishedServer_SentBytesAreGivenUp(t *testing.T) {
	db := startCuttablePostgres(t)
	cfg := makeConfig(db.url)
	listener := &Listener{cfg: cfg}
	ctx := context.Background()

	calls := map[string]func(t *testing.T) func(context.Context) error{
		"standard connection": func(t *testing.T) func(context.Context) error {
			conn, err := connectStandard(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			return func(ctx context.Context) error {
				_, err := conn.Exec(ctx, "select 1")
				return err
			}
		},
		"maintenance pool": func(t *testing.T) func(context.Context) error {
			pool, err := newMaintenancePool(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(pool.Close)
			conn, err := pool.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			return func(ctx context.Context) error {
				defer conn.Release()
				_, err := conn.Exec(ctx, "select 1")
				return err
			}
		},
		"replication connection": func(t *testing.T) func(context.Context) error {
			conn, err := listener.openReplicationConn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			return func(ctx context.Context) error {
				if err := pglogrepl.SendStandbyStatusUpdate(ctx, conn, pglogrepl.StandbyStatusUpdate{WALWritePosition: 1}); err != nil {
					return err
				}
				_, err := conn.ReceiveMessage(ctx)
				return err
			}
		},
	}
	opened := map[string]func(context.Context) error{}
	for name, open := range calls {
		opened[name] = open(t)
	}
	db.cut(t)
	var wg sync.WaitGroup
	for name, call := range opened {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t.Run(name, func(t *testing.T) { requireGivesUp(t, call) })
		}()
	}
	wg.Wait()
}

// The running listener must notice on its own, and stream again once the
// server is back: the old walsender may still hold the slot for a while.
func TestVanishedServer_ListenerReconnectsAndStreamsAgain(t *testing.T) {
	db := startCuttablePostgres(t)
	ctx := context.Background()
	createCutRows(t, db.url)

	logs := captureLogs(t)
	svc := cdc.NewService()
	listener, err := NewListener(makeConfig(db.url), svc)
	if err != nil {
		t.Fatal(err)
	}
	events, unsubscribe := svc.Subscribe("cut_rows")
	t.Cleanup(unsubscribe)
	if err := listener.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(listener.Stop)
	insertAndExpect(t, db.url, events, "before")

	db.cut(t)
	cutAt := time.Now()
	waitForLog(t, logs, "replication stream error", deadBound)
	t.Logf("listener gave up after %s", time.Since(cutAt).Round(time.Second))

	db.restore(t)
	insertAndExpect(t, db.url, events, "after")
}

// After the client gives up, the server's old walsender may still hold the
// slot for up to wal_sender_timeout. The listener must wait for it, not replace
// the slot (which would lose changes).
func TestVanishedServer_SlotStillHeldIsWaitedFor(t *testing.T) {
	db := startCuttablePostgres(t)
	ctx := context.Background()
	createCutRows(t, db.url)
	cfg := makeConfig(db.url)
	first, err := NewListener(cfg, cdc.NewService())
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Start(ctx); err != nil {
		t.Fatal(err)
	}
	first.Stop() // leaves the publication and the slot behind

	holder, err := first.openReplicationConn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.startReplication(ctx, holder); err != nil {
		t.Fatal(err)
	}

	logs := captureLogs(t)
	svc := cdc.NewService()
	events, unsubscribe := svc.Subscribe("cut_rows")
	t.Cleanup(unsubscribe)
	second, err := NewListener(cfg, svc)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Stop)
	waitForLog(t, logs, "is active for PID", 30*time.Second)

	_ = holder.Close(ctx)
	insertAndExpect(t, db.url, events, "released")
	if strings.Contains(logs.String(), "replication slot recreated") {
		t.Error("a slot that was only held was replaced")
	}
}

func createCutRows(t *testing.T, url string) {
	t.Helper()
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = admin.Close(ctx) }()
	if _, err := admin.Exec(ctx, "CREATE TABLE cut_rows (id serial PRIMARY KEY, name text)"); err != nil {
		t.Fatal(err)
	}
}

func waitForLog(t *testing.T, logs *lockedBuffer, text string, within time.Duration) {
	t.Helper()
	started := time.Now()
	for !strings.Contains(logs.String(), text) {
		if time.Since(started) > within {
			t.Fatalf("no %q in the log after %s:\n%s", text, within, logs.String())
		}
		time.Sleep(time.Second)
	}
}

func insertAndExpect(t *testing.T, url string, events <-chan cdc.Event, name string) {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(ctx) }()
	// The listener may still be taking the slot; rows written meanwhile are
	// kept by the slot and arrive once it streams.
	if _, err := conn.Exec(ctx, "INSERT INTO cut_rows (name) VALUES ($1)", name); err != nil {
		t.Fatal(err)
	}
	deadline := time.After(3 * time.Minute)
	for {
		select {
		case event := <-events:
			if event.Type == cdc.Insert && strings.Contains(event.Data, name) {
				return
			}
		case <-deadline:
			t.Fatalf("no insert event for %q", name)
		}
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureLogs(t *testing.T) *lockedBuffer {
	t.Helper()
	logs := &lockedBuffer{}
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	return logs
}
