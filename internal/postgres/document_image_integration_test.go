//go:build integration

package postgres

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/excalibase/watcher-go/internal/config"
	"github.com/excalibase/watcher-go/internal/metrics"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// documentDBImage is the Postgres 17 image the platform runs DocumentDB
// projects on (documentdb 0.117-0), pinned as its catalogue pins it.
const documentDBImage = "excalibase/postgresql@sha256:78ed31b7fbf9a07375ff22aee8da3e12c072cd72c5f5464cd0df2c390b1bb664"

const documentDBServer = `mkdir -p /tmp/pg && initdb -D /tmp/pg/data -U postgres --auth=trust >/dev/null &&
printf 'host all all all trust\nhost replication all all trust\n' >> /tmp/pg/data/pg_hba.conf &&
exec postgres -D /tmp/pg/data -c listen_addresses='*' -c unix_socket_directories=/tmp -c wal_level=logical \
  -c shared_preload_libraries=pg_cron,pg_documentdb_core,pg_documentdb -c cron.database_name=postgres`

// What provisioning sets up in a DocumentDB project's database (the
// platform's documentdb_realtime.sql): whole old images, the publication, the
// registry the watcher may write but not create, and the watcher's grants.
// One statement per call: the extension must commit before a collection.
var documentDBRealtimeSetup = []string{
	`CREATE EXTENSION documentdb CASCADE`,
	`SELECT documentdb_api.create_collection('shop', 'orders')`,
	`DO $full$
DECLARE t record;
BEGIN
  FOR t IN SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = 'documentdb_data' AND c.relkind = 'r' LOOP
    EXECUTE format('ALTER TABLE documentdb_data.%I REPLICA IDENTITY FULL', t.relname);
  END LOOP;
END $full$`,
	`CREATE PUBLICATION documentdb_watcher_pub FOR TABLES IN SCHEMA documentdb_data, TABLE documentdb_api_catalog.collections`,
	`CREATE SCHEMA excalibase_cdc`,
	`REVOKE ALL ON SCHEMA excalibase_cdc FROM PUBLIC`,
	`CREATE TABLE excalibase_cdc.excalibase_cdc_slot_owners (slot_name text PRIMARY KEY, owner_id text NOT NULL,
  heartbeat_at timestamptz NOT NULL DEFAULT now(), released_at timestamptz)`,
	`CREATE ROLE cdc_watcher LOGIN REPLICATION`,
	`GRANT USAGE ON SCHEMA excalibase_cdc TO cdc_watcher`,
	`GRANT SELECT, INSERT, UPDATE ON excalibase_cdc.excalibase_cdc_slot_owners TO cdc_watcher`,
	`GRANT USAGE ON SCHEMA documentdb_api_catalog TO cdc_watcher`,
	`GRANT SELECT ON documentdb_api_catalog.collections TO cdc_watcher`,
	// DocumentDB's planner hook resolves its types in these on any function call.
	`GRANT USAGE ON SCHEMA documentdb_core, documentdb_api_internal TO cdc_watcher`,
}

// realDocumentDB starts the platform's DocumentDB image set up as provisioning
// sets it up, and returns the watcher's URL and an admin connection.
func realDocumentDB(t *testing.T) (string, *pgx.Conn) {
	t.Helper()
	ctx := context.Background()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        documentDBImage,
			Entrypoint:   []string{"sh", "-c", documentDBServer},
			ExposedPorts: []string{"5432/tcp"},
			WaitingFor: wait.ForLog("database system is ready to accept connections").
				WithStartupTimeout(90 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("start %s: %v", documentDBImage, err)
	}
	t.Cleanup(func() { _ = container.Terminate(ctx) })
	host, err := container.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := container.MappedPort(ctx, "5432/tcp")
	if err != nil {
		t.Fatal(err)
	}
	adminURL := fmt.Sprintf("postgres://postgres@%s:%s/postgres?sslmode=disable", host, port.Port())
	var admin *pgx.Conn
	for deadline := time.Now().Add(30 * time.Second); ; {
		if admin, err = pgx.Connect(ctx, adminURL); err == nil || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { admin.Close(ctx) })
	execAll(t, admin, documentDBRealtimeSetup...)
	watcherURL, _ := url.Parse(adminURL)
	watcherURL.User = url.User("cdc_watcher")
	return watcherURL.String(), admin
}

func realDocumentListener(t *testing.T, watcherURL string) (*Listener, <-chan cdc.Event) {
	t.Helper()
	cfg := makeConfig(watcherURL)
	cfg.Mode = config.ModeDocumentDB
	cfg.SlotName = "cdc_documentdb"
	cfg.PublicationName = "documentdb_watcher_pub"
	cfg.CreatePublication = false
	cfg.OwnerID = "pod-1"
	cfg.SlotCleanup = config.SlotCleanupConfig{Enabled: true, IntervalMinutes: 10, StaleAfterMinutes: 30, SlotPattern: "^cdc_"}
	svc := cdc.NewService()
	ch, unsub := svc.SubscribeAll()
	listener, err := NewListener(cfg, svc)
	if err != nil {
		t.Fatal(err)
	}
	listener.SetNameStore(&memoryNameStore{})
	if err := listener.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { listener.Stop(); unsub(); svc.Shutdown() })
	return listener, ch
}

func documentAPI(t *testing.T, admin *pgx.Conn, call string) {
	t.Helper()
	if _, err := admin.Exec(context.Background(), "SELECT "+call); err != nil {
		t.Fatalf("%s: %v", call, err)
	}
}

// waitForDocument waits for a change of the given type whose document
// carries text, and returns it.
func waitForDocument(t *testing.T, ch <-chan cdc.Event, typ cdc.EventType, text string) cdc.Event {
	t.Helper()
	deadline := time.After(30 * time.Second)
	for {
		select {
		case event := <-ch:
			if event.Type == typ && strings.Contains(event.Data, text) {
				return event
			}
		case <-deadline:
			t.Fatalf("no %s carrying %s was published", typ, text)
			return cdc.Event{}
		}
	}
}

// The image sends documentdb_core.bson as BSONHEX text (bsonUseEJson is off);
// the watcher decodes it and names the collection, with exactly the grants
// provisioning gives it and a registry it may write but not create.
func TestDocumentModeOnTheShippedImage(t *testing.T) {
	watcherURL, admin := realDocumentDB(t)
	var useEJSON string
	if err := admin.QueryRow(context.Background(), "SHOW documentdb_core.bsonUseEJson").Scan(&useEJSON); err != nil || useEJSON != "off" {
		t.Fatalf("bsonUseEJson = %q (%v); the text form this test pins changed", useEJSON, err)
	}
	listener, ch := realDocumentListener(t, watcherURL)
	if listener.registry == nil {
		t.Fatal("the slot registry is off with provisioning's grants")
	}

	documentAPI(t, admin, `documentdb_api.insert_one('shop', 'orders', '{"_id": "a1", "owner": "alice", "total": 5}')`)
	insert := waitForDocument(t, ch, cdc.Insert, "alice")
	if insert.Schema != "shop" || insert.Table != "orders" || strings.Contains(insert.Data, bsonHexPrefix) {
		t.Fatalf("insert published as %s.%s: %s", insert.Schema, insert.Table, insert.Data)
	}
	documentAPI(t, admin, `documentdb_api.update('shop', '{"update": "orders", "updates": [{"q": {"_id": "a1"}, "u": {"$set": {"owner": "bob"}}}]}')`)
	update := waitForDocument(t, ch, cdc.Update, "bob")
	if !strings.Contains(update.Data, "alice") {
		t.Fatalf("the update carries no old document: %s", update.Data)
	}
	documentAPI(t, admin, `documentdb_api.delete('shop', '{"delete": "orders", "deletes": [{"q": {"_id": "a1"}, "limit": 1}]}')`)
	waitForDocument(t, ch, cdc.Delete, "bob")
}

// A reshard copies every document into a new table; the copy is withheld and
// counted, never published as inserts, and the collection streams on after.
func TestAReshardOnTheShippedImagePublishesNoCopiedDocuments(t *testing.T) {
	watcherURL, admin := realDocumentDB(t)
	_, ch := realDocumentListener(t, watcherURL)
	documentAPI(t, admin, `documentdb_api.insert_one('shop', 'orders', '{"_id": "r1", "owner": "carol"}')`)
	waitForDocument(t, ch, cdc.Insert, "carol")
	copies := testutil.ToFloat64(metrics.DocumentEventsWithheld.WithLabelValues(reasonNotACollection))

	documentAPI(t, admin, `documentdb_api.shard_collection('shop', 'orders', '{"owner": "hashed"}', false)`)
	documentAPI(t, admin, `documentdb_api.insert_one('shop', 'orders', '{"_id": "r2", "owner": "dave"}')`)
	for {
		event := waitForDocument(t, ch, cdc.Insert, "")
		if strings.Contains(event.Data, "carol") {
			t.Fatalf("the reshard copy was published: %s", event.Data)
		}
		if strings.Contains(event.Data, "dave") {
			if event.Table != "orders" {
				t.Fatalf("after the reshard published as %s", event.Table)
			}
			break
		}
	}
	if got := testutil.ToFloat64(metrics.DocumentEventsWithheld.WithLabelValues(reasonNotACollection)); got <= copies {
		t.Fatalf("the copy was not counted as withheld: %v then %v", copies, got)
	}
}
