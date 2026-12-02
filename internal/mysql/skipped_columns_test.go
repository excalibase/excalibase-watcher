package mysql

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/go-mysql-org/go-mysql/canal"
	"github.com/go-mysql-org/go-mysql/schema"
)

func ownedRowsEvent(action string, skipped [][]int, rows ...[]interface{}) *canal.RowsEvent {
	table := &schema.Table{Schema: "shop", Name: "notes", Columns: []schema.TableColumn{{Name: "id"}, {Name: "owner_id"}, {Name: "title"}}}
	return &canal.RowsEvent{Table: table, Action: action, Rows: rows, SkippedColumns: skipped}
}

func decoded(t *testing.T, event cdc.Event) map[string]map[string]any {
	t.Helper()
	var image map[string]map[string]any
	if err := json.Unmarshal([]byte(event.Data), &image); err != nil {
		t.Fatalf("data %q: %v", event.Data, err)
	}
	return image
}

// A MINIMAL image leaves out every column it does not need; writing those as
// null would read as real NULLs to a consumer judging a row rule such as
// owner_id IS NULL.
func TestColumnsAnImageSkippedAreLeftOutNotWrittenAsNull(t *testing.T) {
	h, ch := newHandler(t, "")
	mustDo(t, h.OnGTID(nil, txnGTID(1)))

	mustDo(t, h.OnRow(ownedRowsEvent(canal.DeleteAction, [][]int{{1, 2}}, []interface{}{7, nil, nil})))

	event := <-ch
	if strings.Contains(event.Data, "owner_id") || strings.Contains(event.Data, "title") {
		t.Fatalf("skipped columns were published: %s", event.Data)
	}
	if !strings.Contains(event.Data, `"id":7`) {
		t.Fatalf("the key column is missing: %s", event.Data)
	}
}

func TestARealNullInAFullImageIsStillNull(t *testing.T) {
	h, ch := newHandler(t, "")
	mustDo(t, h.OnGTID(nil, txnGTID(1)))

	mustDo(t, h.OnRow(ownedRowsEvent(canal.DeleteAction, [][]int{{}}, []interface{}{7, nil, "x"})))

	if event := <-ch; !strings.Contains(event.Data, `"owner_id":null`) {
		t.Fatalf("a NULL in a full image must stay null: %s", event.Data)
	}
}

func TestEachImageOfAnUpdateOmitsItsOwnSkippedColumns(t *testing.T) {
	h, ch := newHandler(t, "")
	mustDo(t, h.OnGTID(nil, txnGTID(1)))
	before := []interface{}{7, nil, nil}
	after := []interface{}{7, "bob", nil}

	mustDo(t, h.OnRow(ownedRowsEvent(canal.UpdateAction, [][]int{{1, 2}, {2}}, before, after)))

	image := decoded(t, <-ch)
	if _, present := image["old"]["owner_id"]; present {
		t.Fatalf("old image published a skipped column: %v", image["old"])
	}
	if image["new"]["owner_id"] != "bob" {
		t.Fatalf("new image lost a column it carried: %v", image["new"])
	}
	if _, present := image["new"]["title"]; present {
		t.Fatalf("new image published a skipped column: %v", image["new"])
	}
}

func TestAHaltedHandlerPublishesNothingMore(t *testing.T) {
	h, ch := newHandler(t, "")
	mustDo(t, h.OnGTID(nil, txnGTID(1)))
	h.halt(ErrServerNotReady)

	err := h.OnRow(ownedRowsEvent(canal.InsertAction, nil, []interface{}{1, "a", "b"}))

	if !errors.Is(err, ErrServerNotReady) {
		t.Fatalf("err = %v, want ErrServerNotReady", err)
	}
	select {
	case event := <-ch:
		t.Fatalf("published after the halt: %+v", event)
	default:
	}
}

// A table that changed since the event was written: the value is unknown or
// shifted, and writing null (or the neighbour's value) under a column name
// would mislead a consumer judging a row rule.
func TestARowOfAnotherWidthThanTheTableIsRefused(t *testing.T) {
	h, ch := newHandler(t, "")
	mustDo(t, h.OnGTID(nil, txnGTID(1)))

	err := h.OnRow(ownedRowsEvent(canal.InsertAction, nil, []interface{}{1, "a"}))

	if !errors.Is(err, errColumnCountMismatch) {
		t.Fatalf("err = %v, want errColumnCountMismatch", err)
	}
	select {
	case event := <-ch:
		t.Fatalf("published a row of the wrong width: %+v", event)
	default:
	}
}

// The guard may fire again while the first report is unread, and again after
// the listener stopped: neither may block, and rows stay refused.
func TestDriftHaltsTheHandlerAndReportsOnceWithoutBlocking(t *testing.T) {
	h, _ := newHandler(t, "")
	mustDo(t, h.OnGTID(nil, txnGTID(1)))
	l := &Listener{handler: h, failed: make(chan error, 1)}
	l.running.Store(true)
	drift := errors.New("binlog_row_image is MINIMAL")

	done := make(chan struct{})
	go func() {
		l.haltOnDrift(drift)
		l.haltOnDrift(drift)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("a second report blocked")
	}

	if got := <-l.failed; !errors.Is(got, drift) {
		t.Fatalf("reported %v", got)
	}
	if err := h.OnRow(ownedRowsEvent(canal.InsertAction, nil, []interface{}{1, "a", "b"})); !errors.Is(err, drift) {
		t.Fatalf("a row after the drift: %v", err)
	}
}

func TestDriftAfterStopIsNotReported(t *testing.T) {
	l := &Listener{handler: &eventHandler{}, failed: make(chan error, 1)}

	l.haltOnDrift(errors.New("late tick"))

	select {
	case err := <-l.failed:
		t.Fatalf("reported after stop: %v", err)
	default:
	}
}
