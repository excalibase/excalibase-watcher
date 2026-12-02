//go:build integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/excalibase/watcher-go/internal/config"
	"github.com/jackc/pgx/v5"
)

// A plain Postgres with the two DocumentDB shapes the watcher reads: the
// catalog, and a data table whose document column carries extended JSON.
const documentFixture = `
CREATE SCHEMA documentdb_api_catalog;
CREATE TABLE documentdb_api_catalog.collections (
  database_name text NOT NULL, collection_name text NOT NULL, collection_id bigint NOT NULL UNIQUE,
  shard_key text, collection_uuid uuid, PRIMARY KEY (database_name, collection_name));
CREATE SCHEMA documentdb_data;
CREATE TABLE documentdb_data.documents_5 (shard_key_value bigint NOT NULL, object_id text NOT NULL, document text NOT NULL);
ALTER TABLE documentdb_data.documents_5 REPLICA IDENTITY FULL;
ALTER TABLE documentdb_api_catalog.collections REPLICA IDENTITY DEFAULT;
INSERT INTO documentdb_api_catalog.collections VALUES ('shop', 'orders', 5);
CREATE PUBLICATION docs_pub FOR TABLES IN SCHEMA documentdb_data, TABLE documentdb_api_catalog.collections;`

func documentListener(t *testing.T, connStr string, store NameStore) (*Listener, <-chan cdc.Event, func()) {
	t.Helper()
	cfg := makeConfig(connStr)
	cfg.Mode = config.ModeDocumentDB
	cfg.CreatePublication = false
	cfg.PublicationName = "docs_pub"
	svc := cdc.NewService()
	ch, unsub := svc.SubscribeAll()
	listener, err := NewListener(cfg, svc)
	if err != nil {
		t.Fatalf("NewListener: %v", err)
	}
	listener.SetNameStore(store)
	if err := listener.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return listener, ch, func() { listener.Stop(); unsub(); svc.Shutdown() }
}

func TestDocumentModePublishesDocumentsUnderTheirCollectionAndFollowsARename(t *testing.T) {
	connStr, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, connStr)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	if _, err := admin.Exec(ctx, documentFixture); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	store := &memoryNameStore{}
	_, ch, stop := documentListener(t, connStr, store)
	defer stop()

	if store.saves != 1 || store.state.Collections["5"].Collection != "orders" {
		t.Fatalf("the first map was not saved from the slot's snapshot: %+v", store.state)
	}
	if _, err := admin.Exec(ctx, `INSERT INTO documentdb_data.documents_5 VALUES (1, 'a1', '{ "_id" : "a1", "owner" : "alice" }')`); err != nil {
		t.Fatal(err)
	}
	insert := drainUntilType(t, ch, cdc.Insert, 15*time.Second)
	if insert.Schema != "shop" || insert.Table != "orders" {
		t.Fatalf("insert published as %s.%s", insert.Schema, insert.Table)
	}

	if _, err := admin.Exec(ctx, `UPDATE documentdb_api_catalog.collections SET collection_name = 'sales' WHERE collection_id = 5`); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.Exec(ctx, `UPDATE documentdb_data.documents_5 SET document = '{ "_id" : "a1", "owner" : "bob" }'`); err != nil {
		t.Fatal(err)
	}
	update := drainUntilType(t, ch, cdc.Update, 15*time.Second)
	if update.Table != "sales" {
		t.Fatalf("update after the rename published as %s", update.Table)
	}
}

func TestDocumentModeRefusesToStartWhenTheSlotExistsButItsMapIsGone(t *testing.T) {
	connStr, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, connStr)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	if _, err := admin.Exec(ctx, documentFixture); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	if _, err := admin.Exec(ctx, `SELECT pg_create_logical_replication_slot('test_slot', 'pgoutput')`); err != nil {
		t.Fatalf("slot: %v", err)
	}
	cfg := makeConfig(connStr)
	cfg.Mode = config.ModeDocumentDB
	cfg.PublicationName = "docs_pub"
	cfg.CreatePublication = false
	svc := cdc.NewService()
	defer svc.Shutdown()
	listener, err := NewListener(cfg, svc)
	if err != nil {
		t.Fatal(err)
	}
	listener.SetNameStore(&memoryNameStore{})

	if err := listener.Start(ctx); err == nil {
		listener.Stop()
		t.Fatal("started with a slot but no saved map")
	}
}

// A rename done while the watcher is down must not rename the changes that
// came before it: replay names each change as of its place in the stream.
func TestDocumentModeNamesReplayedChangesByTheirOwnTime(t *testing.T) {
	connStr, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, connStr)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	if _, err := admin.Exec(ctx, documentFixture); err != nil {
		t.Fatalf("fixture: %v", err)
	}
	store := &memoryNameStore{}
	_, _, stop := documentListener(t, connStr, store)
	stop()

	for _, statement := range []string{
		`INSERT INTO documentdb_data.documents_5 VALUES (1, 'a1', '{ "_id" : "a1" }')`,
		`UPDATE documentdb_api_catalog.collections SET collection_name = 'sales' WHERE collection_id = 5`,
		`INSERT INTO documentdb_data.documents_5 VALUES (2, 'a2', '{ "_id" : "a2" }')`,
	} {
		if _, err := admin.Exec(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	_, ch, stop := documentListener(t, connStr, store)
	defer stop()

	first := drainUntilType(t, ch, cdc.Insert, 15*time.Second)
	second := drainUntilType(t, ch, cdc.Insert, 15*time.Second)
	if first.Table != "orders" || second.Table != "sales" {
		t.Fatalf("replayed as %s then %s, want orders then sales", first.Table, second.Table)
	}
}

type failingSaveStore struct{ memoryNameStore }

func (failingSaveStore) Save(NamesState) error { return errors.New("kv down") }

// A start that fails after creating the slot must not leave a slot with no
// saved map, which every later start would refuse.
func TestDocumentModeDropsTheSlotItCreatedWhenTheMapCannotBeSaved(t *testing.T) {
	connStr, cleanup := setupPostgres(t)
	defer cleanup()
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, connStr)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	if _, err := admin.Exec(ctx, documentFixture); err != nil {
		t.Fatalf("fixture: %v", err)
	}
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
	listener.SetNameStore(&failingSaveStore{})

	if err := listener.Start(ctx); err == nil {
		listener.Stop()
		t.Fatal("started although the map could not be saved")
	}

	var slots int
	if err := admin.QueryRow(ctx, `SELECT count(*) FROM pg_replication_slots WHERE slot_name = 'test_slot'`).Scan(&slots); err != nil || slots != 0 {
		t.Fatalf("slots = %d, err = %v; the slot was left behind", slots, err)
	}
}
