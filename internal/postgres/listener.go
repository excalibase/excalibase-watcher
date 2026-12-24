package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/excalibase/watcher-go/internal/config"
	"github.com/excalibase/watcher-go/internal/deadpeer"
	"github.com/excalibase/watcher-go/internal/metrics"
	"github.com/excalibase/watcher-go/internal/schema"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	heartbeatInterval          = 30 * time.Second
	statusInterval             = 10 * time.Second
	maxReconnectDelay          = 30 * time.Second
	defaultSlotStatsInterval   = 15 * time.Second
	maintenanceQueryTimeout    = 5 * time.Second
	defaultSlotCleanupInterval = 10 * time.Minute
	defaultSlotStaleAfter      = 30 * time.Minute
	defaultSlotHeartbeat       = 30 * time.Second
)

type Listener struct {
	cfg         config.PostgresConfig
	service     *cdc.Service
	parser      *Parser
	schemaStore schema.HistoryStore
	lag         *lagTracker
	ack         *ackGate
	// txnIndex numbers the publishable events of the current transaction;
	// with its commit LSN it names each change the same way on every re-stream.
	txnIndex int
	registry *slotRegistry
	cleaner  *slotCleaner
	// names and nameStore are set in document mode only.
	names     *NameMap
	nameStore NameStore
	sampler   *slotSampler
	gap       gapState

	conn *pgconn.PgConn
	// maintenance serves slot-stat sampling; separate from the replication
	// connection, which cannot run SQL.
	maintenance *pgxpool.Pool
	running     atomic.Bool
	cancel      context.CancelFunc
	wg          sync.WaitGroup
}

// replicationState is the per-connection bookkeeping of one streaming session.
type replicationState struct {
	receivedLSN   pglogrepl.LSN // end of the last WAL record or keepalive position received
	lastFlushSent pglogrepl.LSN
	lastStatus    time.Time
	lastMessage   time.Time
}

func NewListener(cfg config.PostgresConfig, service *cdc.Service) (*Listener, error) {
	var tableFilter map[string]struct{}
	if len(cfg.Tables) > 0 {
		tableFilter = make(map[string]struct{}, len(cfg.Tables))
		for _, t := range cfg.Tables {
			tableFilter[t] = struct{}{}
		}
	}

	var store schema.HistoryStore
	if cfg.SchemaHistoryDir != "" {
		var err error
		store, err = schema.NewFileHistoryStore(cfg.SchemaHistoryDir)
		if err != nil {
			return nil, fmt.Errorf("creating schema history store: %w", err)
		}
	}

	listener := &Listener{
		cfg:         cfg,
		service:     service,
		parser:      NewParser(tableFilter, cfg.CaptureDDL, store),
		schemaStore: store,
		lag:         newLagTracker(time.Now),
		ack:         newAckGate(),
	}
	listener.sampler = listener.newSlotSampler()
	listener.parser.SetEventHandler(listener.emit)
	return listener, nil
}

// PublishedObserver enables ack gating and returns the callback the NATS
// publisher must invoke after each successful publish. Until wired, the
// listener confirms every received LSN to the primary.
func (l *Listener) PublishedObserver() func(cdc.Event) {
	l.ack.Enable()
	return func(event cdc.Event) {
		if event.Type == cdc.Gap {
			l.gap.toldNumber.Store(event.GapNumber)
		}
		l.ack.ObservePublished(event)
	}
}

// emit hands an event to the bus. Publishable events are numbered so the
// standby status can be held back until NATS acks them.
func (l *Listener) emit(event cdc.Event) {
	switch {
	case event.Type == cdc.Begin:
		l.txnIndex = 0
		l.ack.Begin()
	case event.Type == cdc.Commit:
		l.ack.Committed(l.parser.CommitEndLSN())
	case cdc.IsPublishable(event.Type):
		event.SourceID = fmt.Sprintf("pg:%s:%d", l.parser.TransactionLSN(), l.txnIndex)
		l.txnIndex++
		event = l.ack.Hand(event)
		if !l.service.HandleEvent(event) {
			l.ack.Unhand()
		}
		return
	}
	l.service.HandleEvent(event)
}

func (l *Listener) Start(ctx context.Context) error {
	if l.running.Load() {
		return errors.New("listener already running")
	}

	ctx, l.cancel = context.WithCancel(ctx)

	// Setup: publication, slot, DDL triggers (use standard connection, not replication)
	setupConn, err := waitForDatabase(ctx, func(ctx context.Context) (*pgx.Conn, error) {
		return connectStandard(ctx, l.cfg)
	}, startupBackoff{next: firstStartupDelay, max: maxReconnectDelay})
	if err != nil {
		return fmt.Errorf("setup connection: %w", err)
	}

	if l.cfg.CreatePublication {
		if err := createPublicationIfNotExists(ctx, setupConn, l.cfg.PublicationName); err != nil {
			setupConn.Close(ctx)
			return err
		}
	}
	// Registered before the slot exists so a concurrent cleanup never sees an
	// unowned slot.
	l.setupSlotOwnership(ctx, setupConn)
	// Before the slot is created, so that a missing one can still be seen.
	if err := l.openGapMarker(ctx, setupConn); err != nil {
		_ = setupConn.Close(ctx) // the start fails on err
		return err
	}
	if l.documentMode() {
		if err := l.startDocumentNames(ctx, setupConn); err != nil {
			setupConn.Close(ctx)
			return err
		}
	} else if l.cfg.CreateSlot {
		if err := createReplicationSlotIfNotExists(ctx, setupConn, l.cfg.SlotName); err != nil {
			setupConn.Close(ctx)
			return err
		}
	}
	l.recordStream(ctx, setupConn)
	if l.cfg.CaptureDDL {
		if err := createDDLTriggerIfNotExists(ctx, setupConn); err != nil {
			setupConn.Close(ctx)
			return err
		}
	}
	setupConn.Close(ctx)

	// Run snapshot if configured
	if err := l.runSnapshot(ctx); err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}

	pool, err := newMaintenancePool(ctx, l.cfg)
	if err != nil {
		return fmt.Errorf("maintenance pool: %w", err)
	}
	l.maintenance = pool

	// Start replication + slot sampling in background
	l.running.Store(true)
	l.wg.Add(3)
	go l.listenLoop(ctx)
	go l.sampleSlotStats(ctx)
	go l.settleGaps(ctx)
	l.startSlotMaintenance(ctx)

	return nil
}

// setupSlotOwnership creates the owner registry and claims this watcher's
// slot. Failure (typically missing CREATE privilege) disables the registry
// and the cleanup routine but never prevents CDC from starting.
func (l *Listener) setupSlotOwnership(ctx context.Context, db execer) {
	if !l.cfg.SlotCleanup.Enabled {
		return
	}
	registry := newSlotRegistry(l.cfg.SlotName, l.cfg.OwnerID)
	if err := registry.ensureTable(ctx, db); err != nil {
		slog.Warn("slot owner registry unavailable, slot cleanup disabled", "error", err)
		return
	}
	if err := registry.register(ctx, db); err != nil {
		slog.Warn("slot owner registration failed, slot cleanup disabled", "error", err)
		return
	}
	l.registry = registry
	l.cleaner = l.newSlotCleaner()
}

func (l *Listener) newSlotCleaner() *slotCleaner {
	pattern, err := compileSlotPattern(l.cfg.SlotCleanup.SlotPattern)
	if err != nil {
		slog.Warn("invalid slot_cleanup.slot_pattern, slot cleanup disabled", "error", err)
		return nil
	}
	rules := orphanRules{
		ownSlot:           l.cfg.SlotName,
		pattern:           pattern,
		staleAfter:        minutesOrDefault(l.cfg.SlotCleanup.StaleAfterMinutes, defaultSlotStaleAfter),
		retainedThreshold: uint64(max(l.cfg.SlotCleanup.RetainedWALThresholdBytes, 0)),
		now:               time.Now,
	}
	interval := minutesOrDefault(l.cfg.SlotCleanup.IntervalMinutes, defaultSlotCleanupInterval)
	fetch := func(ctx context.Context) ([]slotCandidate, error) {
		ctx, cancel := context.WithTimeout(ctx, maintenanceQueryTimeout)
		defer cancel()
		return fetchSlotCandidates(ctx, l.maintenance)
	}
	drop := func(ctx context.Context, name string) error {
		ctx, cancel := context.WithTimeout(ctx, maintenanceQueryTimeout)
		defer cancel()
		return dropReplicationSlot(ctx, l.maintenance, name)
	}
	return newSlotCleaner(rules, interval, l.cfg.SlotCleanup.DryRun, fetch, drop)
}

func (l *Listener) startSlotMaintenance(ctx context.Context) {
	if l.registry == nil {
		return
	}
	heartbeat := defaultSlotHeartbeat
	if l.cfg.SlotCleanup.HeartbeatSeconds > 0 {
		heartbeat = time.Duration(l.cfg.SlotCleanup.HeartbeatSeconds) * time.Second
	}
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		l.registry.runHeartbeat(ctx, l.maintenance, heartbeat)
	}()
	if l.cleaner == nil {
		return
	}
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		l.cleaner.run(ctx)
	}()
}

// releaseSlotOwnership marks the registry row on graceful shutdown so a
// deliberate stop (scale-down, project pause) lets the next cleanup drop the
// slot without waiting for the heartbeat to go stale.
func (l *Listener) releaseSlotOwnership() {
	if l.registry == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), maintenanceQueryTimeout)
	defer cancel()
	if err := l.registry.release(ctx, l.maintenance); err != nil {
		slog.Warn("could not release slot ownership", "error", err)
	}
}

func minutesOrDefault(minutes int, fallback time.Duration) time.Duration {
	if minutes <= 0 {
		return fallback
	}
	return time.Duration(minutes) * time.Minute
}

func (l *Listener) Stop() {
	if !l.running.Swap(false) {
		return
	}
	if l.cancel != nil {
		l.cancel()
	}
	l.wg.Wait()
	l.settleOnStop()
	if l.conn != nil {
		l.conn.Close(context.Background())
		l.conn = nil
	}
	l.releaseSlotOwnership()
	if l.maintenance != nil {
		l.maintenance.Close()
		l.maintenance = nil
	}
}

func (l *Listener) slotStatsInterval() time.Duration {
	if l.cfg.SlotStatsIntervalSeconds <= 0 {
		return defaultSlotStatsInterval
	}
	return time.Duration(l.cfg.SlotStatsIntervalSeconds) * time.Second
}

func (l *Listener) newSlotSampler() *slotSampler {
	return newSlotSampler(l.slotStatsInterval(), l.lag, func(ctx context.Context) (SlotStats, error) {
		ctx, cancel := context.WithTimeout(ctx, maintenanceQueryTimeout)
		defer cancel()
		return querySlotStats(ctx, l.maintenance, l.cfg.SlotName)
	})
}

func (l *Listener) sampleSlotStats(ctx context.Context) {
	defer l.wg.Done()
	l.sampler.run(ctx)
}

// startStreaming starts replication; when that fails because the slot is gone
// or invalidated, the slot is recreated so the next attempt succeeds.
func (l *Listener) startStreaming(ctx context.Context, conn *pgconn.PgConn) error {
	err := l.startReplication(ctx, conn)
	if err == nil {
		return nil
	}
	return errors.Join(err, l.recreateUnusableSlot(ctx))
}

// recreateUnusableSlot replaces a dropped or invalidated slot with a new one
// at the current WAL position, so streaming resumes from now. What happened in
// between is lost; the counter and the error log make that gap visible.
func (l *Listener) recreateUnusableSlot(ctx context.Context) error {
	if !l.cfg.CreateSlot {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 4*maintenanceQueryTimeout)
	defer cancel()
	stats, lookupErr := querySlotStats(ctx, l.maintenance, l.cfg.SlotName)
	needsRecreating, err := slotNeedsRecreating(stats, lookupErr)
	if err != nil || !needsRecreating {
		return err
	}
	l.oweGap(ctx, l.maintenance)
	if l.documentMode() {
		if err := l.recreateDocumentSlot(ctx); err != nil {
			return err
		}
	} else {
		if lookupErr == nil {
			if err := dropReplicationSlot(ctx, l.maintenance, l.cfg.SlotName); err != nil {
				return fmt.Errorf("dropping invalidated slot: %w", err)
			}
		}
		if err := createReplicationSlotIfNotExists(ctx, l.maintenance, l.cfg.SlotName); err != nil {
			return err
		}
	}
	metrics.IncSlotRecreated()
	slog.Error("replication slot recreated at the current WAL position; changes since its last confirmed position are lost",
		"slot", l.cfg.SlotName)
	return nil
}

// SlotUsable is false once the replication slot was found dropped or
// invalidated: the watcher cannot stream again without losing changes.
func (l *Listener) SlotUsable() bool {
	return l.sampler.SlotUsable()
}

func (l *Listener) IsRunning() bool {
	return l.running.Load()
}

func (l *Listener) listenLoop(ctx context.Context) {
	defer l.wg.Done()
	delay := time.Second

	for l.running.Load() {
		if err := l.connectAndStream(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Warn("replication stream error, reconnecting",
				"error", err, "delay", delay)
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return
			}
			delay = min(delay*2, maxReconnectDelay)
		} else {
			delay = time.Second // reset on success
		}
	}
}

func (l *Listener) connectAndStream(ctx context.Context) error {
	conn, err := l.openReplicationConn(ctx)
	if err != nil {
		return err
	}
	l.conn = conn
	defer func() {
		conn.Close(ctx)
		l.conn = nil
	}()

	if err := l.startStreaming(ctx, conn); err != nil {
		return err
	}

	if err := l.rewindNames(ctx); err != nil {
		return err
	}
	if !l.slotNoted() {
		l.noteSlot(ctx, l.maintenance)
	}
	l.tellGap()
	l.ack.NewSession()
	state := &replicationState{lastStatus: time.Now(), lastMessage: time.Now()}
	l.parser.SetLSNProvider(func() string { return state.receivedLSN.String() })

	for l.running.Load() {
		if ctx.Err() != nil {
			return nil
		}

		rawMsg, err := conn.ReceiveMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("receive message: %w", err)
		}

		if err := l.handleMessage(ctx, conn, rawMsg, state); err != nil {
			return err
		}

		if err := l.maintainHeartbeatAndStatus(ctx, conn, state); err != nil {
			return err
		}
	}

	return nil
}

// sendStatus confirms the ack-gated flush position to the primary: the end of
// the last fully delivered commit, or an idle keepalive position. A zero
// position (nothing confirmable yet in this process) is sent as-is: Postgres
// treats it as "no progress" while still counting it as a keepalive reply.
func (l *Listener) sendStatus(ctx context.Context, conn *pgconn.PgConn, state *replicationState) error {
	flush := l.ack.Flush()
	if err := l.saveNames(ctx, flush); err != nil {
		return err
	}
	err := pglogrepl.SendStandbyStatusUpdate(ctx, conn,
		pglogrepl.StandbyStatusUpdate{WALWritePosition: flush})
	if err != nil {
		return fmt.Errorf("send status: %w", err)
	}
	state.lastFlushSent = flush
	state.lastStatus = time.Now()
	return nil
}

func (l *Listener) openReplicationConn(ctx context.Context) (*pgconn.PgConn, error) {
	if err := validateIdentifier(l.cfg.PublicationName); err != nil {
		return nil, fmt.Errorf("invalid publication name: %w", err)
	}
	if err := validateIdentifier(l.cfg.SlotName); err != nil {
		return nil, fmt.Errorf("invalid slot name: %w", err)
	}

	connStr := l.cfg.URL
	if l.cfg.Username != "" {
		if u, err := url.Parse(connStr); err == nil && u.User == nil {
			u.User = url.UserPassword(l.cfg.Username, l.cfg.Password)
			connStr = u.String()
		}
	}
	connStr = ensureReplicationParam(connStr)
	connCfg, err := pgconn.ParseConfig(connStr)
	if err != nil {
		return nil, fmt.Errorf("connecting: %w", err)
	}
	connCfg.DialFunc = deadpeer.DialContext
	conn, err := pgconn.ConnectConfig(ctx, connCfg)
	if err != nil {
		return nil, fmt.Errorf("connecting: %w", err)
	}
	return conn, nil
}

func (l *Listener) startReplication(ctx context.Context, conn *pgconn.PgConn) error {
	if _, err := pglogrepl.IdentifySystem(ctx, conn); err != nil {
		return fmt.Errorf("identify system: %w", err)
	}
	err := pglogrepl.StartReplication(ctx, conn, l.cfg.SlotName, 0,
		pglogrepl.StartReplicationOptions{
			PluginArgs: []string{
				"proto_version '1'",
				"publication_names '" + l.cfg.PublicationName + "'",
			},
		})
	if err != nil {
		return fmt.Errorf("start replication: %w", err)
	}
	return nil
}

func (l *Listener) handleMessage(ctx context.Context, conn *pgconn.PgConn, rawMsg pgproto3.BackendMessage,
	state *replicationState) error {
	copyData, ok := rawMsg.(*pgproto3.CopyData)
	if !ok {
		slog.Debug("unexpected message type", "msg", fmt.Sprintf("%T", rawMsg))
		return nil
	}
	switch copyData.Data[0] {
	case pglogrepl.PrimaryKeepaliveMessageByteID:
		return l.handleKeepalive(ctx, conn, copyData.Data[1:], state)
	case pglogrepl.XLogDataByteID:
		return l.handleXLogData(copyData.Data[1:], state)
	}
	return nil
}

// handleKeepalive processes a primary keepalive. The walsender sends one when
// it has nothing more to send, so its position is safe to receive (every
// record before it was already streamed) and, if no event awaits a NATS ack,
// the watcher is caught up. A status is sent when the primary asks for a
// reply or when the confirmable position moved since the last status, which
// lets restart_lsn advance promptly during idle periods.
func (l *Listener) handleKeepalive(ctx context.Context, conn *pgconn.PgConn, data []byte,
	state *replicationState) error {
	pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(data)
	if err != nil {
		return fmt.Errorf("parse keepalive: %w", err)
	}
	if pkm.ServerWALEnd > state.receivedLSN {
		state.receivedLSN = pkm.ServerWALEnd
	}
	if !l.ack.Pending() {
		l.lag.ObserveCaughtUp()
	}
	l.ack.Idle(pkm.ServerWALEnd)
	if !pkm.ReplyRequested && l.ack.Flush() == state.lastFlushSent {
		return nil
	}
	return l.sendStatus(ctx, conn, state)
}

func (l *Listener) handleXLogData(data []byte, state *replicationState) error {
	xld, err := pglogrepl.ParseXLogData(data)
	if err != nil {
		return fmt.Errorf("parse xlog data: %w", err)
	}
	state.receivedLSN = xld.WALStart + pglogrepl.LSN(len(xld.WALData))
	state.lastMessage = time.Now()
	metrics.SetLastEventTimestamp(state.lastMessage)

	event := l.parser.Parse(xld.WALData, state.receivedLSN.String())
	if event == nil {
		return nil
	}
	if event.Type == cdc.Commit && event.SourceTimestamp > 0 {
		l.lag.ObserveCommit(time.UnixMilli(event.SourceTimestamp))
	}
	l.emit(*event)
	return nil
}

func (l *Listener) maintainHeartbeatAndStatus(ctx context.Context, conn *pgconn.PgConn,
	state *replicationState) error {
	if time.Since(state.lastStatus) >= statusInterval {
		if err := l.sendStatus(ctx, conn, state); err != nil {
			return err
		}
	}
	if time.Since(state.lastMessage) >= heartbeatInterval {
		e := cdc.NewEvent(cdc.Heartbeat, "", "", "", "HEARTBEAT", state.receivedLSN.String())
		l.service.HandleEvent(e)
		state.lastMessage = time.Now()
		if err := l.sendStatus(ctx, conn, state); err != nil {
			return err
		}
	}
	return nil
}

func (l *Listener) runSnapshot(ctx context.Context) error {
	schemaName := parseSchema(l.cfg.URL)

	switch l.cfg.SnapshotMode {
	case "chunked":
		connStr := stripReplicationParam(l.cfg.URL)
		return RunChunkedSnapshot(ctx, connStr, schemaName, l.cfg.Tables,
			l.cfg.SnapshotChunkSize, func(e cdc.Event) {
				l.service.HandleEvent(e)
			})
	case "backup_file":
		if l.cfg.SnapshotBackupFile == "" {
			return errors.New("snapshot_backup_file required for backup_file mode")
		}
		return ParseDumpFile(l.cfg.SnapshotBackupFile, l.cfg.SnapshotStartLSN,
			func(e cdc.Event) {
				l.service.HandleEvent(e)
			})
	default:
		return nil // "none" or empty
	}
}

// connectStandard creates a standard (non-replication) pgx connection.
func connectStandard(ctx context.Context, cfg config.PostgresConfig) (*pgx.Conn, error) {
	return connectSQL(ctx, standardConnString(cfg))
}

// connectSQL is pgx.Connect with sockets that give up on a vanished server.
func connectSQL(ctx context.Context, connStr string) (*pgx.Conn, error) {
	connCfg, err := pgx.ParseConfig(connStr)
	if err != nil {
		return nil, err
	}
	connCfg.DialFunc = deadpeer.DialContext
	return pgx.ConnectConfig(ctx, connCfg)
}

// newMaintenancePool is a tiny lazily-connecting pool for periodic SQL
// (slot stats). It reconnects on its own after the database restarts or
// resumes from hibernation, so no maintenance goroutine has to manage that.
func newMaintenancePool(ctx context.Context, cfg config.PostgresConfig) (*pgxpool.Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(standardConnString(cfg))
	if err != nil {
		return nil, err
	}
	poolCfg.ConnConfig.DialFunc = deadpeer.DialContext
	poolCfg.MaxConns = 3
	poolCfg.MinConns = 0
	poolCfg.MaxConnIdleTime = time.Minute
	return pgxpool.NewWithConfig(ctx, poolCfg)
}

func standardConnString(cfg config.PostgresConfig) string {
	connStr := stripReplicationParam(cfg.URL)
	if cfg.Username != "" {
		// Inject credentials if not in URL
		u, err := url.Parse(connStr)
		if err == nil && u.User == nil {
			u.User = url.UserPassword(cfg.Username, cfg.Password)
			connStr = u.String()
		}
	}
	return connStr
}

func ensureReplicationParam(connStr string) string {
	if strings.Contains(connStr, "replication=") {
		return connStr
	}
	if strings.Contains(connStr, "?") {
		return connStr + "&replication=database"
	}
	return connStr + "?replication=database"
}

func stripReplicationParam(connStr string) string {
	// Remove replication=database from connection string for standard connections
	connStr = strings.ReplaceAll(connStr, "&replication=database", "")
	connStr = strings.ReplaceAll(connStr, "?replication=database&", "?")
	connStr = strings.ReplaceAll(connStr, "?replication=database", "")
	return connStr
}

func parseSchema(connStr string) string {
	u, err := url.Parse(connStr)
	if err != nil {
		return "public"
	}
	if s := u.Query().Get("currentSchema"); s != "" {
		return s
	}
	if s := u.Query().Get("search_path"); s != "" {
		return s
	}
	return "public"
}
