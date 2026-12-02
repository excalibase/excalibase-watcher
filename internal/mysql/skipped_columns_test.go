package mysql

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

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
