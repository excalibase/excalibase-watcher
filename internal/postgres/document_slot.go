package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
// is exactly what the slot's first change follows. A slot this start created
// is dropped again when the map cannot be had, so a passing failure never
// leaves a slot with no map behind.
func (l *Listener) startDocumentNames(ctx context.Context, db *pgx.Conn) error {
	if l.nameStore == nil {
		return fmt.Errorf("documentdb: no name store; the watcher needs NATS JetStream for the collection-name map")
	}
	if err := refuseDistributedCollections(ctx, db); err != nil {
		return err
	}
	var exists bool
	if err := db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)", l.cfg.SlotName).Scan(&exists); err != nil {
		return fmt.Errorf("checking replication slot: %w", err)
	}
	if !exists && !l.cfg.CreateSlot {
		return fmt.Errorf("documentdb: replication slot %q does not exist and create_slot is off", l.cfg.SlotName)
	}
	names, err := StartNames(exists, l.nameStore,
		func() (pglogrepl.LSN, error) {
			stats, err := querySlotStats(ctx, db, l.cfg.SlotName)
			return pglogrepl.LSN(stats.ConfirmedFlushLSN), err
		},
		func() (map[int64]CollectionName, pglogrepl.LSN, error) {
			return l.createSlotWithCatalog(ctx)
		})
	if err != nil {
		if !exists {
			l.dropNewSlot(ctx, db)
		}
		return err
	}
	l.names = names
	l.parser.EnableDocuments(names)
	return nil
}

// refuseDistributedCollections stops the start when Citus distributes a data
// table: its rows live in shards this slot does not decode as the collection.
// pg_dist_partition is looked up unqualified, so Citus' own in pg_catalog wins.
func refuseDistributedCollections(ctx context.Context, db *pgx.Conn) error {
	var hasCitus bool
	if err := db.QueryRow(ctx, "SELECT to_regclass('pg_dist_partition') IS NOT NULL").Scan(&hasCitus); err != nil {
		return fmt.Errorf("documentdb: looking for Citus: %w", err)
	}
	if !hasCitus {
		return nil
	}
	var table string
	err := db.QueryRow(ctx, `SELECT c.relname FROM pg_dist_partition p
		JOIN pg_class c ON c.oid = p.logicalrelid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = $1 ORDER BY c.relname LIMIT 1`, documentSchema).Scan(&table)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("documentdb: reading Citus tables: %w", err)
	}
	return fmt.Errorf("documentdb: %s.%s is a Citus distributed table; document mode reads single-node collections only", documentSchema, table)
}

// dropNewSlot removes the slot this start created, best effort.
func (l *Listener) dropNewSlot(ctx context.Context, db *pgx.Conn) {
	if _, err := db.Exec(ctx, "SELECT pg_drop_replication_slot($1) FROM pg_replication_slots WHERE slot_name = $1", l.cfg.SlotName); err != nil {
		slog.Error("documentdb: could not drop the slot created for a start that failed; drop it by hand", "slot", l.cfg.SlotName, "error", err)
	}
}

// recreateDocumentSlot replaces an unusable slot with a new one whose map is
// read in its own snapshot, so no name is carried over from the old position.
func (l *Listener) recreateDocumentSlot(ctx context.Context) error {
	drop := func() error {
		_, err := l.maintenance.Exec(ctx, "SELECT pg_drop_replication_slot($1) FROM pg_replication_slots WHERE slot_name = $1", l.cfg.SlotName)
		return err
	}
	return replaceDocumentSlot(l.names, l.nameStore, drop, func() (map[int64]CollectionName, pglogrepl.LSN, error) {
		return l.createSlotWithCatalog(ctx)
	})
}

// replaceDocumentSlot drops the old slot, creates a new one and moves the map
// to the new slot's names. A new slot whose map cannot be saved is dropped
// again: kept, it would stream while the saved map still names the old
// position, and a restart would resume under those names. The map in memory
// stays the new slot's and due to be saved, should that drop fail too.
func replaceDocumentSlot(names *NameMap, store NameStore, drop func() error,
	create func() (map[int64]CollectionName, pglogrepl.LSN, error)) error {
	if err := drop(); err != nil {
		return fmt.Errorf("dropping invalidated slot: %w", err)
	}
	known, point, err := create()
	if err != nil {
		return err
	}
	names.Reset(point, known)
	if err := store.Save(StateOf(point, known)); err != nil {
		names.Unsaved()
		if dropErr := drop(); dropErr != nil {
			slog.Error("documentdb: could not drop the new slot whose map was not saved; drop it by hand", "error", dropErr)
		}
		return fmt.Errorf("saving the collection-name map: %w", err)
	}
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
// then finds a map at least as new as the slot, with the changes between the
// slot's on-disk position and flush so it can be put back exactly. A failed
// save keeps the confirmation back.
func (l *Listener) saveNames(ctx context.Context, flush pglogrepl.LSN) error {
	if l.names == nil || flush == 0 || !l.names.PendingAt(flush) {
		return nil
	}
	keep := pglogrepl.LSN(0)
	queryCtx, cancel := context.WithTimeout(ctx, maintenanceQueryTimeout)
	defer cancel()
	if stats, err := querySlotStats(queryCtx, l.maintenance, l.cfg.SlotName); err == nil {
		keep = pglogrepl.LSN(stats.RestartLSN)
	} else {
		slog.Warn("documentdb: could not read the slot's position; the saved map keeps its history", "error", err)
	}
	state := l.names.StateAt(flush, keep)
	if err := l.nameStore.Save(state); err != nil {
		return fmt.Errorf("saving the collection-name map: %w", err)
	}
	l.names.Saved(state, flush)
	return nil
}

// rewindNames puts the map back to the slot's confirmed position at the start
// of every streaming session: what the slot sends again is named as it was.
func (l *Listener) rewindNames(ctx context.Context) error {
	if l.names == nil {
		return nil
	}
	queryCtx, cancel := context.WithTimeout(ctx, maintenanceQueryTimeout)
	defer cancel()
	stats, err := querySlotStats(queryCtx, l.maintenance, l.cfg.SlotName)
	if err != nil {
		return fmt.Errorf("documentdb: reading the slot's confirmed position: %w", err)
	}
	l.names.Rewind(pglogrepl.LSN(stats.ConfirmedFlushLSN))
	return nil
}
