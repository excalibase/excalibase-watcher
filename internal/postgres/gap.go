package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/jackc/pgx/v5"
)

// A slot that has to be made anew leaves changes out. Subscribers are told once the new slot streams, so that
// what they read again then, with what is streamed from there, is everything.
//
// What must outlive a restart is kept in the slot owner registry, in a row no slot can be named like
// ("<slot>#<stream>"): the row says this stream has had a slot, and released_at says a gap has not been
// published yet. The stream is part of the key so that a database restored into another project, row and all,
// does not make that project's first start look like a gap.

const (
	gapSchema = "_cdc"
	gapTable  = "_gap"
)

const gapMarkerReadSQL = `SELECT released_at IS NOT NULL FROM ` + slotOwnersTable + ` WHERE slot_name = $1`

const gapMarkerWriteSQL = `
INSERT INTO ` + slotOwnersTable + ` (slot_name, owner_id, heartbeat_at, released_at)
VALUES ($1, $2, now(), CASE WHEN $3 THEN now() END)
ON CONFLICT (slot_name) DO UPDATE
	SET owner_id = EXCLUDED.owner_id, heartbeat_at = now(), released_at = EXCLUDED.released_at`

const slotExistsSQL = `SELECT EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name = $1)`

// gapState is the listener's account of gaps. Only toldNumber is written off the listener goroutine.
type gapState struct {
	// marked is false where the registry cannot be kept: gaps are then told only by the run that made them.
	marked bool
	key    string
	owner  string
	// found numbers the gaps of this run; sent and saved say how far they got.
	found, sent, saved uint64
	toldNumber         atomic.Uint64
}

// SetStreamID names the stream this watcher publishes to (its subject prefix). Call before Start.
func (l *Listener) SetStreamID(id string) {
	l.gap.key = l.cfg.SlotName + "#" + id
}

// openGapMarker looks, before the slot is created, whether this stream had a slot that is now gone or still
// owes the news of an earlier gap.
func (l *Listener) openGapMarker(ctx context.Context, db *pgx.Conn) {
	if l.gap.key == "" {
		l.gap.key = l.cfg.SlotName + "#"
	}
	l.gap.owner = l.cfg.OwnerID
	owed, had, err := readGapMarker(ctx, db, l.gap.key, l.cfg.SlotName)
	if err != nil {
		slog.Warn("gap marker unavailable: a gap made while the watcher was down is not told", "error", err)
		return
	}
	l.gap.marked = true
	if !owed && !had {
		return
	}
	l.oweGap(ctx, db)
}

// readGapMarker reports whether a gap is still unpublished, and whether the stream's slot has gone missing.
func readGapMarker(ctx context.Context, db *pgx.Conn, key, slot string) (owed, missing bool, err error) {
	if err := newSlotRegistry(slot, "").ensureTable(ctx, db); err != nil {
		return false, false, err
	}
	err = db.QueryRow(ctx, gapMarkerReadSQL, key).Scan(&owed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, fmt.Errorf("reading the gap marker: %w", err)
	}
	var exists bool
	if err := db.QueryRow(ctx, slotExistsSQL, slot).Scan(&exists); err != nil {
		return false, false, fmt.Errorf("looking for the replication slot: %w", err)
	}
	return owed, !exists, nil
}

// recordStream notes, once the slot is there, that this stream has one.
func (l *Listener) recordStream(ctx context.Context, db execer) {
	if l.gap.found == 0 {
		l.writeGapMarker(ctx, db, false)
	}
}

// oweGap records a gap before the new slot exists, so a watcher that dies in between still tells it.
func (l *Listener) oweGap(ctx context.Context, db execer) {
	l.gap.found++
	l.writeGapMarker(ctx, db, true)
}

func (l *Listener) writeGapMarker(ctx context.Context, db execer, owed bool) bool {
	if !l.gap.marked {
		return true
	}
	ctx, cancel := context.WithTimeout(ctx, maintenanceQueryTimeout)
	defer cancel()
	if _, err := db.Exec(ctx, gapMarkerWriteSQL, l.gap.key, l.gap.owner, owed); err != nil {
		slog.Warn("could not save the gap marker", "error", err)
		return false
	}
	return true
}

// tellGap is called once replication has started: it publishes a gap not yet sent, ahead of every change
// of the new slot.
func (l *Listener) tellGap() {
	if l.gap.sent >= l.gap.found {
		return
	}
	event := cdc.NewEvent(cdc.Gap, gapSchema, gapTable, "", "", "")
	event.SourceID = fmt.Sprintf("gap:%d", time.Now().UnixNano())
	event.GapNumber = l.gap.found
	if !l.service.HandleEvent(event) {
		return
	}
	l.gap.sent = l.gap.found
	if !l.ack.gated.Load() {
		l.gap.toldNumber.Store(event.GapNumber)
	}
}

// settleGap clears the debt once the bus has acknowledged the newest gap.
func (l *Listener) settleGap(ctx context.Context) {
	told := l.gap.toldNumber.Load()
	if told <= l.gap.saved || told < l.gap.found {
		return
	}
	if l.writeGapMarker(ctx, l.maintenance, false) {
		l.gap.saved = told
	}
}
