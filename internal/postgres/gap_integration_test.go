//go:build integration

package postgres

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/excalibase/watcher-go/internal/config"
	"github.com/jackc/pgx/v5"
)

// A slot that had to be made anew is a gap in the changes, and the watcher says so once the new slot streams.

type gapRun struct {
	listener  *Listener
	events    <-chan cdc.Event
	published func(cdc.Event)
	stop      func()
}

func startGapRun(t *testing.T, cfg config.PostgresConfig, streamID string, names NameStore) gapRun {
	t.Helper()
	svc := cdc.NewService()
	ch, unsub := svc.SubscribeAll()
	listener, err := NewListener(cfg, svc)
	if err != nil {
		t.Fatalf("NewListener: %v", err)
	}
	listener.SetStreamID(streamID)
	if names != nil {
		listener.SetNameStore(names)
	}
	published := listener.PublishedObserver()
	if err := listener.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			listener.Stop()
			unsub()
			svc.Shutdown()
		}
	}
	t.Cleanup(stop)
	return gapRun{listener: listener, events: ch, published: published, stop: stop}
}

func gapDatabase(t *testing.T, settings ...string) (string, *pgx.Conn) {
	t.Helper()
	connStr, cleanup := setupPostgresWith(t, settings...)
	t.Cleanup(cleanup)
	conn, err := pgx.Connect(context.Background(), stripReplicationParam(connStr))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { conn.Close(context.Background()) })
	return connStr, conn
}

func execSQL(t *testing.T, conn *pgx.Conn, sql string) {
	t.Helper()
	if _, err := conn.Exec(context.Background(), sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// gapsBefore reads events, acking each as a publisher would, until the insert holding marker; it returns
// the gap events that came before it.
func gapsBefore(t *testing.T, run gapRun, marker string) []cdc.Event {
	t.Helper()
	var gaps []cdc.Event
	deadline := time.After(60 * time.Second)
	for {
		select {
		case event := <-run.events:
			if cdc.IsPublishable(event.Type) {
				run.published(event)
			}
			if event.Type == cdc.Gap {
				gaps = append(gaps, event)
			}
			if event.Type == cdc.Insert && strings.Contains(event.Data, marker) {
				return gaps
			}
		case <-deadline:
			t.Fatalf("the insert %q never arrived", marker)
		}
	}
}

func insertUser(t *testing.T, conn *pgx.Conn, name string) {
	t.Helper()
	execSQL(t, conn, "INSERT INTO cdc_test_users (name) VALUES ('"+name+"')")
}

func dropSlotWhileDown(t *testing.T, conn *pgx.Conn, slot string) {
	t.Helper()
	waitUntil(t, 30*time.Second, "the slot to be free", func() bool {
		_, err := conn.Exec(context.Background(), "SELECT pg_drop_replication_slot($1)", slot)
		return err == nil
	})
}

func gapOwed(t *testing.T, conn *pgx.Conn) bool {
	t.Helper()
	var owed bool
	err := conn.QueryRow(context.Background(),
		"SELECT released_at IS NOT NULL FROM "+slotOwnersTable+" WHERE slot_name LIKE '%#%'").Scan(&owed)
	if err != nil {
		t.Fatalf("read the gap marker: %v", err)
	}
	return owed
}

func TestAFirstStartAndARestartWithItsSlotAreNotGaps(t *testing.T) {
	connStr, conn := gapDatabase(t)
	first := startGapRun(t, makeConfig(connStr), "cdc.p1", nil)
	insertUser(t, conn, "one")
	if gaps := gapsBefore(t, first, "one"); len(gaps) != 0 {
		t.Fatalf("a first start told of a gap: %+v", gaps)
	}
	first.stop()

	again := startGapRun(t, makeConfig(connStr), "cdc.p1", nil)
	insertUser(t, conn, "two")
	if gaps := gapsBefore(t, again, "two"); len(gaps) != 0 {
		t.Fatalf("a restart with its slot told of a gap: %+v", gaps)
	}
}

func TestASlotMissingAtStartIsToldOnceItStreams(t *testing.T) {
	connStr, conn := gapDatabase(t)
	cfg := makeConfig(connStr)
	first := startGapRun(t, cfg, "cdc.p1", nil)
	insertUser(t, conn, "one")
	gapsBefore(t, first, "one")
	first.stop()
	dropSlotWhileDown(t, conn, cfg.SlotName)
	insertUser(t, conn, "lost")

	run := startGapRun(t, cfg, "cdc.p1", nil)

	told := firstPublishableGap(t, run, true)
	if got := querySlotStatsDirect(t, connStr, cfg.SlotName); !got.Active {
		t.Fatalf("told before the new slot streams: %+v", got)
	}
	// What is written from here is either streamed or read by whoever reloads now.
	insertUser(t, conn, "after-the-gap")
	if more := gapsBefore(t, run, "after-the-gap"); len(more) != 0 {
		t.Fatalf("told twice: %+v", more)
	}
	wire, _ := json.Marshal(told)
	for _, internal := range []string{cfg.SlotName, "lsn", "slot", "wal", "data"} {
		if strings.Contains(string(wire), internal) {
			t.Errorf("the gap event carries %q: %s", internal, wire)
		}
	}
}

func TestASlotLostWhileRunningIsTold(t *testing.T) {
	connStr, conn := gapDatabase(t, "max_slot_wal_keep_size=32MB")
	run := startGapRun(t, makeConfig(connStr), "cdc.p1", nil)
	insertUser(t, conn, "one")
	gapsBefore(t, run, "one")

	// Nothing reads the bus while this is written, so the slot is never confirmed past it.
	writePastTheWALCap(t, context.Background(), conn)

	firstPublishableGap(t, run, false)
}

// firstPublishableGap reads until the gap, acking as a publisher would; with first set, the gap has to be
// the first publishable event there is.
func firstPublishableGap(t *testing.T, run gapRun, first bool) cdc.Event {
	t.Helper()
	deadline := time.After(90 * time.Second)
	for {
		select {
		case event := <-run.events:
			if !cdc.IsPublishable(event.Type) {
				continue
			}
			run.published(event)
			if event.Type == cdc.Gap {
				return event
			}
			if first {
				t.Fatalf("first event = %s, want the gap ahead of every change", event.Type)
			}
		case <-deadline:
			t.Fatal("nothing told of the gap")
		}
	}
}

func TestAGapNotYetPublishedIsToldAgainAndAPublishedOneIsNot(t *testing.T) {
	connStr, conn := gapDatabase(t)
	cfg := makeConfig(connStr)
	first := startGapRun(t, cfg, "cdc.p1", nil)
	insertUser(t, conn, "one")
	gapsBefore(t, first, "one")
	first.stop()
	dropSlotWhileDown(t, conn, cfg.SlotName)

	// The watcher dies before the bus took the event.
	unheard := startGapRun(t, cfg, "cdc.p1", nil)
	unacked := unheard
	unacked.published = func(cdc.Event) {}
	firstPublishableGap(t, unacked, true)
	unheard.stop()

	heard := startGapRun(t, cfg, "cdc.p1", nil)
	insertUser(t, conn, "two")
	if gaps := gapsBefore(t, heard, "two"); len(gaps) != 1 {
		t.Fatalf("gaps = %d, want the unpublished one again", len(gaps))
	}
	waitUntil(t, 90*time.Second, "the marker to be cleared", func() bool {
		insertUser(t, conn, "tick")
		gapsBefore(t, heard, "tick")
		return !gapOwed(t, conn)
	})
	heard.stop()

	last := startGapRun(t, cfg, "cdc.p1", nil)
	insertUser(t, conn, "three")
	if gaps := gapsBefore(t, last, "three"); len(gaps) != 0 {
		t.Fatalf("a published gap was told again: %+v", gaps)
	}
}

// A database restored into another project carries the old marker: that project's first start is not a gap.
func TestAnotherProjectsMarkerIsNotAGap(t *testing.T) {
	connStr, conn := gapDatabase(t)
	cfg := makeConfig(connStr)
	first := startGapRun(t, cfg, "cdc.p1", nil)
	insertUser(t, conn, "one")
	gapsBefore(t, first, "one")
	first.stop()
	dropSlotWhileDown(t, conn, cfg.SlotName)

	other := startGapRun(t, cfg, "cdc.p2", nil)
	insertUser(t, conn, "two")

	if gaps := gapsBefore(t, other, "two"); len(gaps) != 0 {
		t.Fatalf("a new project's first start told of a gap: %+v", gaps)
	}
}

func TestADocumentSlotMissingAtStartIsTold(t *testing.T) {
	connStr, conn := gapDatabase(t)
	execSQL(t, conn, documentFixture)
	cfg := makeConfig(connStr)
	cfg.Mode = config.ModeDocumentDB
	cfg.CreatePublication = false
	cfg.PublicationName = "docs_pub"
	store := &memoryNameStore{}
	first := startGapRun(t, cfg, "cdc.p1", store)
	first.stop()
	dropSlotWhileDown(t, conn, cfg.SlotName)

	run := startGapRun(t, cfg, "cdc.p1", store)

	firstPublishableGap(t, run, true)
}

// Nothing but Stop clears the marker here: a restart right after a gap must not tell it again.
func TestAPublishedGapIsSettledByAStop(t *testing.T) {
	connStr, conn := gapDatabase(t)
	cfg := makeConfig(connStr)
	first := startGapRun(t, cfg, "cdc.p1", nil)
	insertUser(t, conn, "one")
	gapsBefore(t, first, "one")
	first.stop()
	dropSlotWhileDown(t, conn, cfg.SlotName)

	told := startGapRun(t, cfg, "cdc.p1", nil)
	firstPublishableGap(t, told, true)
	told.stop()

	if gapOwed(t, conn) {
		t.Fatal("the published gap is still owed after a graceful stop")
	}
}

// With create_slot off the watcher makes no slot: one an operator adds later was never lost.
func TestASlotThatNeverExistedIsNotAGap(t *testing.T) {
	connStr, conn := gapDatabase(t)
	cfg := makeConfig(connStr)
	cfg.CreateSlot = false
	notes := func() (count int) {
		if err := conn.QueryRow(context.Background(),
			"SELECT count(*) FROM "+slotOwnersTable+" WHERE slot_name LIKE '%#%'").Scan(&count); err != nil {
			t.Fatalf("count the notes: %v", err)
		}
		return count
	}
	first := startGapRun(t, cfg, "cdc.p1", nil)
	first.stop()
	if got := notes(); got != 0 {
		t.Fatalf("notes of a slot that does not exist = %d", got)
	}
	execSQL(t, conn, "SELECT pg_create_logical_replication_slot('"+cfg.SlotName+"', 'pgoutput')")

	run := startGapRun(t, cfg, "cdc.p1", nil)
	insertUser(t, conn, "one")

	if gaps := gapsBefore(t, run, "one"); len(gaps) != 0 {
		t.Fatalf("a slot that never existed was told as lost: %+v", gaps)
	}
	if got := notes(); got != 1 {
		t.Fatalf("notes once the slot streams = %d, want 1", got)
	}
}

// A full disk holds the database read-only (EXC-1046): the cluster says read-only, the platform's own
// logins, the watcher's among them, are set writable again (server-go disk_guard_sql.go).
func TestUnderADiskHoldTheGapIsToldAndSettled(t *testing.T) {
	for _, watcherMayWrite := range []bool{true, false} {
		connStr, conn := gapDatabase(t)
		cfg := makeConfig(connStr)
		first := startGapRun(t, cfg, "cdc.p1", nil)
		insertUser(t, conn, "one")
		gapsBefore(t, first, "one")
		first.stop()
		dropSlotWhileDown(t, conn, cfg.SlotName)
		if watcherMayWrite {
			execSQL(t, conn, "ALTER ROLE testuser SET default_transaction_read_only = off")
		}
		execSQL(t, conn, "ALTER SYSTEM SET default_transaction_read_only = on")
		execSQL(t, conn, "SELECT pg_reload_conf()")
		execSQL(t, conn, "SET default_transaction_read_only = off")

		// Told but not acknowledged: what is in the note now is what a watcher dying here would leave behind.
		held := startGapRun(t, cfg, "cdc.p1", nil)
		unacked := held
		unacked.published = func(cdc.Event) {}
		firstPublishableGap(t, unacked, true)
		if owed := gapOwed(t, conn); owed != watcherMayWrite {
			t.Fatalf("watcher may write = %v, gap noted = %v", watcherMayWrite, owed)
		}
		held.stop()
	}
}

// A database held read-only before the watcher ever made the registry: the watcher starts, and makes the
// registry once writing is allowed again.
func TestAReadOnlyStartWithoutTheRegistryMakesItLater(t *testing.T) {
	connStr, conn := gapDatabase(t)
	cfg := makeConfig(connStr)
	cfg.CreatePublication = false
	execSQL(t, conn, "CREATE PUBLICATION "+cfg.PublicationName+" FOR TABLE cdc_test_users")
	execSQL(t, conn, "ALTER SYSTEM SET default_transaction_read_only = on")
	execSQL(t, conn, "SELECT pg_reload_conf()")
	execSQL(t, conn, "SET default_transaction_read_only = off")

	run := startGapRun(t, cfg, "cdc.p1", nil)
	insertUser(t, conn, "one")
	if gaps := gapsBefore(t, run, "one"); len(gaps) != 0 {
		t.Fatalf("told of a gap: %+v", gaps)
	}

	execSQL(t, conn, "ALTER SYSTEM RESET default_transaction_read_only")
	execSQL(t, conn, "SELECT pg_reload_conf()")
	// The watcher's open sessions take the reloaded setting; the next retry makes the table.
	waitUntil(t, 2*time.Minute, "the stream to be noted", func() bool {
		var noted bool
		err := conn.QueryRow(context.Background(),
			"SELECT count(*) = 1 FROM "+slotOwnersTable+" WHERE slot_name LIKE '%#%' AND released_at IS NULL").Scan(&noted)
		return err == nil && noted
	})
}
