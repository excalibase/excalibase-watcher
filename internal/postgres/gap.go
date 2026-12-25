package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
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

// gapState is the listener's account of gaps.
type gapState struct {
	// marked is false where the registry cannot be kept: gaps are then told only by the run that made them.
	marked bool
	// unmade says the database was read-only at start: the registry is made once writing is allowed.
	unmade bool
	key    string
	owner  string
	// noted says the registry already tells that this stream has a slot.
	noted bool
	// mu keeps a new gap's note from being overwritten by the clearing of an older one.
	mu sync.Mutex
	// found numbers the gaps of this run; sent and saved say how far they got.
	found, sent, saved uint64
	toldNumber         atomic.Uint64
	// retryAt and failed space out the writes of a marker that cannot be cleared.
	retryAt time.Time
	failed  int
}

// settleEvery is how often a published gap's marker is looked at.
const settleEvery = time.Second

// settleRetries is how long to wait after each failed clearing; the last wait repeats.
var settleRetries = []time.Duration{5 * time.Second, 30 * time.Second, time.Minute}

const (
	markerReads        = 3
	markerReadPause    = time.Second
	insufficientRights = "42501"
	readOnlyDatabase   = "25006"
)

type markerStore interface {
	rowQuerier
	execer
}

// SetStreamID names the stream this watcher publishes to (its subject prefix). Call before Start.
func (l *Listener) SetStreamID(id string) {
	l.gap.key = l.cfg.SlotName + "#" + id
}

// openGapMarker looks, before the slot is created, whether this stream had a slot that is now gone or still
// owes the news of an earlier gap. An error fails the start: the slot is made next, and a gap not seen now is
// never seen. A role that may not use the registry starts without it.
func (l *Listener) openGapMarker(ctx context.Context, db markerStore) error {
	if l.gap.key == "" {
		l.gap.key = l.cfg.SlotName + "#"
	}
	l.gap.owner = l.cfg.OwnerID
	owed, known, missing, err := readGapMarkerRetrying(ctx, db, l.gap.key, l.cfg.SlotName)
	var refused *pgconn.PgError
	if errors.As(err, &refused) && (refused.Code == insufficientRights || refused.Code == readOnlyDatabase) {
		slog.Warn("gap marker unavailable: a gap made while the watcher was down is not told", "error", err)
		l.gap.unmade = refused.Code == readOnlyDatabase
		return nil
	}
	if err != nil {
		return err
	}
	l.gap.marked = true
	l.gap.noted = known
	if owed || missing {
		l.oweGap(ctx, db)
	}
	return nil
}

func readGapMarkerRetrying(ctx context.Context, db markerStore, key, slot string) (owed, known, missing bool, err error) {
	for attempt := 1; ; attempt++ {
		owed, known, missing, err = readGapMarker(ctx, db, key, slot)
		if err == nil || attempt == markerReads {
			return owed, known, missing, err
		}
		select {
		case <-ctx.Done():
			return false, false, false, ctx.Err()
		case <-time.After(markerReadPause):
		}
	}
}

// readGapMarker reports whether a gap is still unpublished, whether the stream is known to have had a slot,
// and whether that slot has gone missing.
func readGapMarker(ctx context.Context, db markerStore, key, slot string) (owed, known, missing bool, err error) {
	if err := newSlotRegistry(slot, "").ensureTable(ctx, db); err != nil {
		return false, false, false, err
	}
	err = db.QueryRow(ctx, gapMarkerReadSQL, key).Scan(&owed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, false, nil
	}
	if err != nil {
		return false, false, false, fmt.Errorf("reading the gap marker: %w", err)
	}
	var exists bool
	if err := db.QueryRow(ctx, slotExistsSQL, slot).Scan(&exists); err != nil {
		return false, false, false, fmt.Errorf("looking for the replication slot: %w", err)
	}
	return owed, true, !exists, nil
}

// recordStream notes that this stream has a slot, when it does; false when that could not be done.
func (l *Listener) recordStream(ctx context.Context, db markerStore) bool {
	var exists bool
	if err := db.QueryRow(ctx, slotExistsSQL, l.cfg.SlotName).Scan(&exists); err != nil {
		slog.Warn("could not look for the replication slot", "error", err)
		return false
	}
	return !exists || l.noteSlot(ctx, db)
}

// noteSlot marks the stream as one that has a slot; a gap still to be published keeps its own note.
func (l *Listener) noteSlot(ctx context.Context, db execer) bool {
	l.gap.mu.Lock()
	defer l.gap.mu.Unlock()
	l.gap.noted = true
	return l.gap.found > 0 || l.writeGapMarker(ctx, db, false)
}

func (l *Listener) slotNoted() bool {
	l.gap.mu.Lock()
	defer l.gap.mu.Unlock()
	return l.gap.noted
}

// oweGap records a gap before the new slot exists, so a watcher that dies in between still tells it.
func (l *Listener) oweGap(ctx context.Context, db execer) {
	l.gap.mu.Lock()
	defer l.gap.mu.Unlock()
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

// makeRegistry makes the registry a read-only database refused at start, and writes what it would hold by now.
func (l *Listener) makeRegistry(ctx context.Context, db markerStore, now time.Time) {
	l.gap.mu.Lock()
	unmade := l.gap.unmade && !now.Before(l.gap.retryAt)
	l.gap.mu.Unlock()
	if !unmade {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, maintenanceQueryTimeout)
	defer cancel()
	if err := newSlotRegistry(l.cfg.SlotName, "").ensureTable(ctx, db); err != nil {
		l.gap.mu.Lock()
		defer l.gap.mu.Unlock()
		l.delayRetry(now)
		return
	}
	written := l.writeFirstRow(ctx, db)
	l.gap.mu.Lock()
	defer l.gap.mu.Unlock()
	if !written {
		l.delayRetry(now)
		return
	}
	l.gap.unmade, l.gap.failed, l.gap.retryAt = false, 0, time.Time{}
}

// writeFirstRow writes what the new registry should hold: a gap found while there was none leaves its row,
// owed only if it was not told, and otherwise the stream is noted when its slot exists.
func (l *Listener) writeFirstRow(ctx context.Context, db markerStore) bool {
	l.gap.mu.Lock()
	l.gap.marked = true
	found := l.gap.found
	written := found == 0 || l.writeGapMarker(ctx, db, l.gap.toldNumber.Load() < found)
	l.gap.mu.Unlock()
	if found == 0 {
		return l.recordStream(ctx, db)
	}
	return written
}

// delayRetry spaces out the next write after a failed one. The caller holds mu.
func (l *Listener) delayRetry(now time.Time) {
	l.gap.retryAt = now.Add(settleRetries[min(l.gap.failed, len(settleRetries)-1)])
	l.gap.failed++
}

// settleGap clears the debt once the bus has acknowledged the newest gap.
func (l *Listener) settleGap(ctx context.Context, db execer, now time.Time) {
	l.gap.mu.Lock()
	defer l.gap.mu.Unlock()
	told := l.gap.toldNumber.Load()
	if told <= l.gap.saved || told < l.gap.found || now.Before(l.gap.retryAt) {
		return
	}
	if l.writeGapMarker(ctx, db, false) {
		l.gap.saved, l.gap.failed, l.gap.retryAt = told, 0, time.Time{}
		return
	}
	l.delayRetry(now)
}

// settleGaps runs beside the stream, which a slow or refused write must never hold.
func (l *Listener) settleGaps(ctx context.Context) {
	defer l.wg.Done()
	ticker := time.NewTicker(settleEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			l.makeRegistry(ctx, l.maintenance, now)
			l.settleGap(ctx, l.maintenance, now)
		}
	}
}

// settleOnStop clears a published gap's note, so that the next start does not tell it again.
func (l *Listener) settleOnStop() {
	if l.maintenance == nil {
		return
	}
	l.gap.retryAt = time.Time{}
	l.settleGap(context.Background(), l.maintenance, time.Now())
}
