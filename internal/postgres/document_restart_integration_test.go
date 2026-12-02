//go:build integration

package postgres

import (
	"context"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/excalibase/watcher-go/internal/config"
	"github.com/jackc/pgx/v5"
)

const renameOrdersToSales = `UPDATE documentdb_api_catalog.collections SET collection_name = 'sales' WHERE collection_id = 5`

// documentDatabase starts Postgres with the DocumentDB fixture and returns an
// admin connection to it.
func documentDatabase(t *testing.T) (string, *pgx.Conn) {
	t.Helper()
	connStr, cleanup := setupPostgres(t)
	t.Cleanup(cleanup)
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, connStr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close(ctx) })
	if _, err := admin.Exec(ctx, documentFixture); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	return connStr, admin
}

func execAll(t *testing.T, admin *pgx.Conn, statements ...string) {
	t.Helper()
	for _, statement := range statements {
		if _, err := admin.Exec(context.Background(), statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

func insertOrder(t *testing.T, admin *pgx.Conn, id string) {
	t.Helper()
	execAll(t, admin, `INSERT INTO documentdb_data.documents_5 VALUES (1, '`+id+`', '{ "_id" : "`+id+`" }')`)
}

// insertedAs waits for the insert of the document id and returns its collection.
func insertedAs(t *testing.T, ch <-chan cdc.Event, id string) string {
	t.Helper()
	deadline := time.After(30 * time.Second)
	for {
		select {
		case event := <-ch:
			if event.Type == cdc.Insert && strings.Contains(event.Data, `"`+id+`"`) {
				return event.Table
			}
		case <-deadline:
			t.Fatalf("no insert of %s was published", id)
			return ""
		}
	}
}

// waitConfirmedPast waits until the slot has confirmed everything written so far.
func waitConfirmedPast(t *testing.T, admin *pgx.Conn) {
	t.Helper()
	ctx := context.Background()
	var written string
	if err := admin.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&written); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 60*time.Second, "the slot to confirm "+written, func() bool {
		var passed bool
		err := admin.QueryRow(ctx, "SELECT confirmed_flush_lsn >= $1::pg_lsn FROM pg_replication_slots WHERE slot_name = 'test_slot'", written).Scan(&passed)
		return err == nil && passed
	})
}

// dropActiveSlot ends the watcher's stream and drops its slot before it
// reconnects.
func dropActiveSlot(t *testing.T, admin *pgx.Conn) {
	t.Helper()
	ctx := context.Background()
	waitUntil(t, 60*time.Second, "the slot to be dropped", func() bool {
		_, _ = admin.Exec(ctx, "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = 'test_slot' AND active_pid IS NOT NULL")
		_, err := admin.Exec(ctx, "SELECT pg_drop_replication_slot('test_slot')")
		return err == nil
	})
}

// A slot replaced while running must not stream before its map is saved: a
// slot kept after a failed save streams under the names of the old position.
func TestDocumentModeRecreatedSlotStreamsOnlyWithItsMapSaved(t *testing.T) {
	connStr, admin := documentDatabase(t)
	store := &memoryNameStore{}
	_, ch, stop := documentListener(t, connStr, store)
	defer stop()

	store.failNext(1)
	// The rename is kept out of the stream, so only the new slot's snapshot knows it.
	execAll(t, admin,
		`ALTER PUBLICATION docs_pub DROP TABLE documentdb_api_catalog.collections`,
		renameOrdersToSales,
		`ALTER PUBLICATION docs_pub ADD TABLE documentdb_api_catalog.collections`)
	dropActiveSlot(t, admin)

	waitUntil(t, 60*time.Second, "the recreated slot's map to be saved", func() bool {
		state, saves := store.snapshot()
		return saves == 2 && state.Collections["5"].Collection == "sales"
	})
	insertOrder(t, admin, "a1")
	if table := insertedAs(t, ch, "a1"); table != "sales" {
		t.Fatalf("published as %s, want sales", table)
	}
}

// A restart resumes from the saved map: a rename the slot confirmed is in it.
func TestDocumentModeRestartKeepsARenameTheSlotConfirmed(t *testing.T) {
	connStr, admin := documentDatabase(t)
	store := &memoryNameStore{}
	_, ch, stop := documentListener(t, connStr, store)

	execAll(t, admin, renameOrdersToSales)
	insertOrder(t, admin, "a1")
	if table := insertedAs(t, ch, "a1"); table != "sales" {
		t.Fatalf("published as %s, want sales", table)
	}
	waitConfirmedPast(t, admin)
	stop()

	_, ch, stop = documentListener(t, connStr, store)
	defer stop()
	insertOrder(t, admin, "a2")
	if table := insertedAs(t, ch, "a2"); table != "sales" {
		t.Fatalf("after the restart published as %s, want sales", table)
	}
}

// A reconnect in the same process gets back what the slot did not confirm:
// those changes are named as of their place in the stream again.
func TestDocumentModeReconnectNamesResentChangesByTheirOwnTime(t *testing.T) {
	connStr, admin := documentDatabase(t)
	cfg := makeConfig(connStr)
	cfg.Mode = config.ModeDocumentDB
	cfg.CreatePublication = false
	cfg.PublicationName = "docs_pub"
	svc := cdc.NewService()
	defer svc.Shutdown()
	ch, unsub := svc.SubscribeAll()
	defer unsub()
	listener, err := NewListener(cfg, svc)
	if err != nil {
		t.Fatal(err)
	}
	listener.SetNameStore(&memoryNameStore{})
	listener.PublishedObserver() // never acked: nothing is confirmed
	if err := listener.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer listener.Stop()

	insertOrder(t, admin, "a1")
	execAll(t, admin, renameOrdersToSales)
	insertOrder(t, admin, "a2")
	if first, second := insertedAs(t, ch, "a1"), insertedAs(t, ch, "a2"); first != "orders" || second != "sales" {
		t.Fatalf("published as %s then %s", first, second)
	}
	execAll(t, admin, "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = 'test_slot'")

	if first, second := insertedAs(t, ch, "a1"), insertedAs(t, ch, "a2"); first != "orders" || second != "sales" {
		t.Fatalf("resent as %s then %s, want orders then sales", first, second)
	}
}

func TestDocumentModeRefusesADistributedCollection(t *testing.T) {
	connStr, admin := documentDatabase(t)
	// Citus lists its distributed tables in pg_dist_partition; plain Postgres has none.
	execAll(t, admin,
		`CREATE TABLE public.pg_dist_partition (logicalrelid regclass NOT NULL, partmethod "char" NOT NULL)`,
		`INSERT INTO public.pg_dist_partition VALUES ('documentdb_data.documents_5', 'h')`)
	cfg := makeConfig(connStr)
	cfg.Mode = config.ModeDocumentDB
	cfg.CreatePublication = false
	cfg.PublicationName = "docs_pub"
	svc := cdc.NewService()
	defer svc.Shutdown()
	listener, err := NewListener(cfg, svc)
	if err != nil {
		t.Fatal(err)
	}
	listener.SetNameStore(&memoryNameStore{})

	err = listener.Start(context.Background())
	if err == nil {
		listener.Stop()
		t.Fatal("started on a distributed collection")
	}
	if !strings.Contains(err.Error(), "documents_5") {
		t.Fatalf("err = %v, want it to name the table", err)
	}
	var slots int
	if err := admin.QueryRow(context.Background(), `SELECT count(*) FROM pg_replication_slots`).Scan(&slots); err != nil || slots != 0 {
		t.Fatalf("slots = %d, err = %v", slots, err)
	}
}

// The watcher runs with REPLICATION and SELECT on the catalog, nothing more.
func TestDocumentModeRunsWithExactlyItsGrants(t *testing.T) {
	connStr, admin := documentDatabase(t)
	execAll(t, admin,
		`CREATE ROLE cdc_watcher LOGIN REPLICATION PASSWORD 'watcherpass'`,
		`GRANT USAGE ON SCHEMA documentdb_api_catalog TO cdc_watcher`,
		`GRANT SELECT ON documentdb_api_catalog.collections TO cdc_watcher`)
	watcherURL, err := url.Parse(connStr)
	if err != nil {
		t.Fatal(err)
	}
	watcherURL.User = url.UserPassword("cdc_watcher", "watcherpass")
	ctx := context.Background()
	watcher, err := pgx.Connect(ctx, watcherURL.String())
	if err != nil {
		t.Fatal(err)
	}
	defer watcher.Close(ctx)
	if _, err := watcher.Exec(ctx, "SELECT 1 FROM documentdb_data.documents_5"); err == nil {
		t.Fatal("the role reads the data tables; the grants are wider than the plan's")
	}

	_, ch, stop := documentListener(t, watcherURL.String(), &memoryNameStore{})
	defer stop()
	insertOrder(t, admin, "a1")

	if table := insertedAs(t, ch, "a1"); table != "orders" {
		t.Fatalf("published as %s, want orders", table)
	}
}
