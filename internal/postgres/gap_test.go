package postgres

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type markerDB struct {
	// failReads is how many reads fail before readErr is answered.
	failReads int
	execs     int
	execErr   error
	readErr   error
	// failWrites is how many marker writes fail; written holds the "owed" of each that did not.
	failWrites int
	written    []bool
}

func (d *markerDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	d.execs++
	if sql == gapMarkerWriteSQL && d.execErr == nil {
		if d.failWrites > 0 {
			d.failWrites--
			return pgconn.CommandTag{}, errors.New("connection reset")
		}
		d.written = append(d.written, args[2].(bool))
	}
	return pgconn.CommandTag{}, d.execErr
}

func (d *markerDB) QueryRow(context.Context, string, ...any) pgx.Row {
	if d.failReads > 0 {
		d.failReads--
		return markerRow{errors.New("connection reset")}
	}
	return markerRow{d.readErr}
}

type markerRow struct{ err error }

func (r markerRow) Scan(...any) error { return r.err }

func owedListener() *Listener {
	l := &Listener{}
	l.gap.marked, l.gap.found, l.gap.sent = true, 1, 1
	l.gap.toldNumber.Store(1)
	return l
}

func TestAMarkerThatCannotBeClearedIsNotRetriedOnEveryMessage(t *testing.T) {
	l := owedListener()
	db := &markerDB{execErr: errors.New("cannot execute INSERT in a read-only transaction")}
	start := time.Now()
	var tried []time.Duration

	for second := 0; second <= 200; second++ {
		before := db.execs
		l.settleGap(context.Background(), db, start.Add(time.Duration(second)*time.Second))
		if db.execs > before {
			tried = append(tried, time.Duration(second)*time.Second)
		}
	}

	want := []time.Duration{0, 5 * time.Second, 35 * time.Second, 95 * time.Second, 155 * time.Second}
	if !slices.Equal(tried, want) {
		t.Fatalf("tried at %v, want %v", tried, want)
	}
	db.execErr = nil
	l.settleGap(context.Background(), db, start.Add(time.Hour))
	l.settleGap(context.Background(), db, start.Add(2*time.Hour))
	if db.execs != len(want)+1 {
		t.Fatalf("writes = %d, want one that succeeds and then none", db.execs)
	}
}

func TestAStartThatCannotReadTheGapMarkerFailsRatherThanForgetTheGap(t *testing.T) {
	l := &Listener{}

	err := l.openGapMarker(context.Background(), &markerDB{readErr: errors.New("connection reset")})

	if err == nil {
		t.Fatal("a passing read error must fail the start: the slot is made next and nothing would tell")
	}
}

func TestARoleThatMayNotUseTheRegistryStillStarts(t *testing.T) {
	l := &Listener{}
	denied := &pgconn.PgError{Code: "42501"}

	for _, db := range []*markerDB{{execErr: denied}, {readErr: denied}} {
		if err := l.openGapMarker(context.Background(), db); err != nil || l.gap.marked {
			t.Fatalf("err = %v, marked = %v; want a start without the marker", err, l.gap.marked)
		}
	}
}

func TestAPassingReadErrorIsTriedAgain(t *testing.T) {
	l := &Listener{}
	db := &markerDB{readErr: pgx.ErrNoRows, failReads: 1}

	if err := l.openGapMarker(context.Background(), db); err != nil || !l.gap.marked {
		t.Fatalf("err = %v, marked = %v; want the second read to count", err, l.gap.marked)
	}
}

func unmadeListener(found, told uint64) *Listener {
	l := &Listener{}
	l.gap.unmade, l.gap.noted = true, true
	l.gap.found, l.gap.sent = found, found
	l.gap.toldNumber.Store(told)
	return l
}

// Without the row the next start does not know this stream had a slot, and a later loss goes untold.
func TestAGapToldBeforeTheRegistryWasMadeStillLeavesTheStreamsRow(t *testing.T) {
	l := unmadeListener(1, 1)
	db := &markerDB{}
	now := time.Now()

	l.settleGap(context.Background(), db, now)
	l.makeRegistry(context.Background(), db, now)

	if !slices.Equal(db.written, []bool{false}) {
		t.Fatalf("rows written (owed) = %v, want one that owes nothing", db.written)
	}
}

func TestARowThatFailsRightAfterTheRegistryIsMadeIsTriedAgain(t *testing.T) {
	l := unmadeListener(1, 0)
	db := &markerDB{failWrites: 1}
	now := time.Now()

	l.makeRegistry(context.Background(), db, now)
	l.makeRegistry(context.Background(), db, now.Add(time.Second))
	l.makeRegistry(context.Background(), db, now.Add(time.Minute))
	l.makeRegistry(context.Background(), db, now.Add(time.Hour))

	if !slices.Equal(db.written, []bool{true}) {
		t.Fatalf("rows written (owed) = %v, want the owed one, once", db.written)
	}
}
