package postgres

import (
	"context"
	"fmt"
	"strings"

	"github.com/excalibase/watcher-go/internal/config"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
)

// SetNameStore sets where document mode keeps its collection-name map.
func (l *Listener) SetNameStore(store NameStore) {
	l.nameStore = store
}

func (l *Listener) documentMode() bool {
	return l.cfg.Mode == config.ModeDocumentDB
}

// startDocumentNames settles the slot and the name map together: an existing
// slot resumes from its saved map and nothing else; a new slot is created with
// an exported snapshot, and the catalog is read in that snapshot, so the map
// is exactly what the slot's first change follows.
func (l *Listener) startDocumentNames(ctx context.Context, db *pgx.Conn) error {
	if l.nameStore == nil {
		return fmt.Errorf("documentdb: no name store; the watcher needs NATS JetStream for the collection-name map")
	}
	var exists bool
	if err := db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)", l.cfg.SlotName).Scan(&exists); err != nil {
		return fmt.Errorf("checking replication slot: %w", err)
	}
	if !exists && !l.cfg.CreateSlot {
		return fmt.Errorf("documentdb: replication slot %q does not exist and create_slot is off", l.cfg.SlotName)
	}
	names, err := StartNames(exists, l.nameStore, func() (map[int64]CollectionName, pglogrepl.LSN, error) {
		return l.createSlotWithCatalog(ctx)
	})
	if err != nil {
		return err
	}
	l.names = names
	l.parser.EnableDocuments(names)
	return nil
}

// createSlotWithCatalog creates the slot over a replication connection with an
// exported snapshot, and reads the catalog in that snapshot before the
// connection does anything else (the snapshot lives only until then).
func (l *Listener) createSlotWithCatalog(ctx context.Context) (map[int64]CollectionName, pglogrepl.LSN, error) {
	conn, err := l.openReplicationConn(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer conn.Close(ctx)
	created, err := pglogrepl.CreateReplicationSlot(ctx, conn, l.cfg.SlotName, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{SnapshotAction: "EXPORT_SNAPSHOT"})
	if err != nil {
		return nil, 0, fmt.Errorf("creating replication slot: %w", err)
	}
	point, err := pglogrepl.ParseLSN(created.ConsistentPoint)
	if err != nil {
		return nil, 0, fmt.Errorf("consistent point %q: %w", created.ConsistentPoint, err)
	}
	names, err := l.readCatalogIn(ctx, created.SnapshotName)
	return names, point, err
}

func (l *Listener) readCatalogIn(ctx context.Context, snapshot string) (map[int64]CollectionName, error) {
	db, err := connectStandard(ctx, l.cfg)
	if err != nil {
		return nil, err
	}
	defer db.Close(ctx)
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	// The snapshot name comes from the server, but is quoted all the same.
	if _, err := tx.Exec(ctx, "SET TRANSACTION SNAPSHOT "+quoteLiteral(snapshot)); err != nil {
		return nil, fmt.Errorf("using the slot's snapshot: %w", err)
	}
	rows, err := tx.Query(ctx, "SELECT collection_id, database_name, collection_name FROM documentdb_api_catalog.collections")
	if err != nil {
		return nil, fmt.Errorf("reading the collection catalog: %w", err)
	}
	defer rows.Close()
	names := map[int64]CollectionName{}
	for rows.Next() {
		var id int64
		var name CollectionName
		if err := rows.Scan(&id, &name.Database, &name.Collection); err != nil {
			return nil, err
		}
		names[id] = name
	}
	return names, rows.Err()
}

func quoteLiteral(text string) string {
	return "'" + strings.ReplaceAll(text, "'", "''") + "'"
}

// saveNames writes the map as of flush before flush is confirmed: a restart
// then finds a map at least as new as the slot. A failed save keeps the
// confirmation back.
func (l *Listener) saveNames(flush pglogrepl.LSN) error {
	if l.names == nil || flush == 0 || !l.names.PendingAt(flush) {
		return nil
	}
	if err := l.nameStore.Save(StateOf(flush, l.names.MapAt(flush))); err != nil {
		return fmt.Errorf("saving the collection-name map: %w", err)
	}
	l.names.Compact(flush)
	return nil
}
