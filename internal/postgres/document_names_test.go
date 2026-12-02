package postgres

import (
	"errors"
	"sync"
	"testing"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/jackc/pglogrepl"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const catalogRelation = 20

func catalogParser(t *testing.T) *Parser {
	t.Helper()
	parser := documentParser(t)
	parser.Parse(buildKeyedRelationMsg(catalogRelation, "documentdb_api_catalog", "collections", []testCol{
		{"database_name", 25}, {"collection_name", 25}, {"collection_id", 20}, {"shard_key", bsonTypeOID}, {"collection_uuid", 2950},
	}, "database_name", "collection_name"), "0/1")
	return parser
}

func catalogRow(database, collection, id string) []testTupleVal {
	return []testTupleVal{{'t', database}, {'t', collection}, {'t', id}, {'n', ""}, {'n', ""}}
}

func insertDocument(t *testing.T, parser *Parser, relation uint32) *cdc.Event {
	return parser.Parse(buildInsertMsg(relation, documentTuple(t, bson.D{{Key: "_id", Value: "a1"}})), "0/9")
}

func TestACatalogInsertNamesTheCollectionAndPublishesNothing(t *testing.T) {
	parser := catalogParser(t)
	parser.Parse(buildRelationMsg(21, documentSchema, "documents_6", []testCol{{"shard_key_value", 20}, {"object_id", bsonTypeOID}, {"document", bsonTypeOID}}), "0/1")

	if event := parser.Parse(buildInsertMsg(catalogRelation, catalogRow("shop", "refunds", "6")), "0/2"); event != nil {
		t.Fatalf("the catalog row was published: %+v", event)
	}

	if event := insertDocument(t, parser, 21); event == nil || event.Schema != "shop" || event.Table != "refunds" {
		t.Fatalf("event = %+v", event)
	}
}

// A rename is an update of the catalog's primary key: the old image holds only
// the old names, the new image the id. Events before it keep the old name,
// events after it take the new one, because the map moves in stream order.
func TestARenameRenamesTheEventsThatFollowIt(t *testing.T) {
	parser := catalogParser(t)

	before := insertDocument(t, parser, relationID)
	renamed := buildKeyOnlyCatalogUpdate(catalogRelation, []testTupleVal{{'t', "shop"}, {'t', "orders"}, {'n', ""}, {'n', ""}, {'n', ""}},
		catalogRow("shop", "sales", "5"))
	if event := parser.Parse(renamed, "0/5"); event != nil {
		t.Fatalf("the rename was published: %+v", event)
	}
	after := insertDocument(t, parser, relationID)

	if before.Table != "orders" || after.Table != "sales" {
		t.Fatalf("before = %s, after = %s", before.Table, after.Table)
	}
}

func buildKeyOnlyCatalogUpdate(relID uint32, key, next []testTupleVal) []byte {
	buf := []byte{'U'}
	buf = appendUint32(buf, relID)
	buf = append(buf, 'K')
	buf = appendTupleData(buf, key)
	buf = append(buf, 'N')
	return appendTupleData(buf, next)
}

// A catalog delete carries only the database and collection name, no id: it is
// removed by name.
func TestADroppedCollectionNoLongerResolves(t *testing.T) {
	parser := catalogParser(t)

	parser.Parse(buildDeleteMsgWithTuple(catalogRelation, 'K', []testTupleVal{{'t', "shop"}, {'t', "orders"}, {'n', ""}, {'n', ""}, {'n', ""}}), "0/5")

	if event := insertDocument(t, parser, relationID); event != nil {
		t.Fatalf("a dropped collection still resolved: %+v", event)
	}
}

func TestTheMapAtAPositionHoldsOnlyWhatWasDecodedByThen(t *testing.T) {
	names := NewNameMap()
	names.Set(pglogrepl.LSN(10), 1, "shop", "orders")
	names.Set(pglogrepl.LSN(20), 2, "shop", "refunds")
	names.Rename(pglogrepl.LSN(30), "shop", "orders", "sales")

	at20 := names.MapAt(pglogrepl.LSN(20))
	at30 := names.MapAt(pglogrepl.LSN(30))

	if len(at20) != 2 || at20[1].Collection != "orders" {
		t.Fatalf("at 20: %v", at20)
	}
	if at30[1].Collection != "sales" {
		t.Fatalf("at 30: %v", at30)
	}
	if database, collection, _ := names.Name(1); database != "shop" || collection != "sales" {
		t.Fatalf("latest: %s.%s", database, collection)
	}
}

// memoryNameStore is read by tests while a listener writes it.
type memoryNameStore struct {
	mu        sync.Mutex
	state     *NamesState
	saves     int
	failSaves int // the next failSaves saves fail
}

func (m *memoryNameStore) Load() (*NamesState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state, nil
}

func (m *memoryNameStore) Save(state NamesState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failSaves > 0 {
		m.failSaves--
		return errors.New("kv down")
	}
	m.state = &state
	m.saves++
	return nil
}

// failNext makes the next count saves fail.
func (m *memoryNameStore) failNext(count int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failSaves = count
}

// snapshot is what was saved last and how many saves succeeded.
func (m *memoryNameStore) snapshot() (NamesState, int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state == nil {
		return NamesState{}, m.saves
	}
	return *m.state, m.saves
}

func neverFresh(t *testing.T) func() (map[int64]CollectionName, pglogrepl.LSN, error) {
	return func() (map[int64]CollectionName, pglogrepl.LSN, error) {
		t.Fatal("the catalog was read although the slot already existed")
		return nil, 0, nil
	}
}

// The slot exists but its map is gone: reading the catalog now would label the
// replayed events with today's names, so the watcher does not start.
func TestAnExistingSlotWithoutItsSavedMapRefusesToStart(t *testing.T) {
	_, err := StartNames(true, &memoryNameStore{}, confirmedAt(0x20), neverFresh(t))

	if !errors.Is(err, ErrNameMapLost) {
		t.Fatalf("err = %v, want ErrNameMapLost", err)
	}
}

func TestAnExistingSlotResumesFromItsSavedMap(t *testing.T) {
	store := &memoryNameStore{state: &NamesState{LSN: "0/16", Collections: map[string]CollectionName{"5": {Database: "shop", Collection: "orders"}}}}

	names, err := StartNames(true, store, confirmedAt(0x20), neverFresh(t))

	if err != nil {
		t.Fatal(err)
	}
	if database, collection, ok := names.Name(5); !ok || database != "shop" || collection != "orders" {
		t.Fatalf("name = %s.%s %v", database, collection, ok)
	}
}

// A new slot starts from the catalog as of the slot's own snapshot, and the
// map and its position are one saved value.
func TestANewSlotStartsFromTheSnapshotCatalogAndSavesItWithItsPosition(t *testing.T) {
	store := &memoryNameStore{}
	fresh := func() (map[int64]CollectionName, pglogrepl.LSN, error) {
		return map[int64]CollectionName{5: {Database: "shop", Collection: "orders"}}, pglogrepl.LSN(0x16), nil
	}

	names, err := StartNames(false, store, confirmedAt(0), fresh)

	if err != nil {
		t.Fatal(err)
	}
	if _, collection, _ := names.Name(5); collection != "orders" {
		t.Fatalf("collection = %q", collection)
	}
	if state, saves := store.snapshot(); saves != 1 || state.LSN != "0/16" || state.Collections["5"].Collection != "orders" {
		t.Fatalf("saved %d times: %+v", saves, state)
	}
}

func TestAnUnreadableSavedMapRefusesToStartToo(t *testing.T) {
	_, err := StartNames(true, failingNameStore{}, confirmedAt(0x20), neverFresh(t))

	if err == nil {
		t.Fatal("started without knowing the names")
	}
}

type failingNameStore struct{}

func (failingNameStore) Load() (*NamesState, error) { return nil, errors.New("kv down") }
func (failingNameStore) Save(NamesState) error      { return nil }

func TestOnlyChangesAtOrBeforeTheAckedPositionAreDueToBeSaved(t *testing.T) {
	names := NewNameMap()
	names.Set(pglogrepl.LSN(20), 1, "shop", "orders")

	if names.PendingAt(pglogrepl.LSN(19)) {
		t.Fatal("a change after the acked position was due")
	}
	if !names.PendingAt(pglogrepl.LSN(20)) {
		t.Fatal("a change at the acked position was not due")
	}
	state := names.StateAt(pglogrepl.LSN(20), 0)
	names.Saved(state, pglogrepl.LSN(20))
	if names.PendingAt(pglogrepl.LSN(99)) {
		t.Fatal("a saved change is still due")
	}
	if _, collection, _ := names.Name(1); collection != "orders" {
		t.Fatal("compacting lost the name")
	}
}

func confirmedAt(lsn pglogrepl.LSN) func() (pglogrepl.LSN, error) {
	return func() (pglogrepl.LSN, error) { return lsn, nil }
}

// What the slot sends again is named as it was: a catalog change the stream
// will deliver again is not yet in the map.
func TestResumingPutsTheMapBackToTheSlotsConfirmedPosition(t *testing.T) {
	names := NewNameMap()
	names.Reset(pglogrepl.LSN(0x10), map[int64]CollectionName{5: {"shop", "orders"}})
	names.Rename(pglogrepl.LSN(0x30), "shop", "orders", "sales")

	names.Rewind(pglogrepl.LSN(0x20))

	if _, collection, _ := names.Name(5); collection != "orders" {
		t.Fatalf("collection = %q, the rename at 0x30 is still ahead of the slot", collection)
	}
	names.Rename(pglogrepl.LSN(0x30), "shop", "orders", "sales") // the stream sends it again
	if _, collection, _ := names.Name(5); collection != "sales" {
		t.Fatalf("collection = %q after the replay", collection)
	}
}

// The saved map can be ahead of a slot that lost its last confirmation: it is
// put back from the changes it kept.
func TestASavedMapAheadOfTheSlotIsPutBackFromItsChanges(t *testing.T) {
	names := NewNameMap()
	names.Reset(pglogrepl.LSN(0x10), map[int64]CollectionName{5: {"shop", "orders"}})
	names.Rename(pglogrepl.LSN(0x30), "shop", "orders", "sales")
	saved := &memoryNameStore{}
	state := names.StateAt(pglogrepl.LSN(0x40), pglogrepl.LSN(0x10))
	_ = saved.Save(state)

	resumed, err := StartNames(true, saved, confirmedAt(0x20), neverFresh(t))

	if err != nil {
		t.Fatal(err)
	}
	if _, collection, _ := resumed.Name(5); collection != "orders" {
		t.Fatalf("collection = %q, want the name as of the slot's position", collection)
	}
}

func TestASavedMapThatStartsAfterTheSlotRefusesToStart(t *testing.T) {
	store := &memoryNameStore{state: &NamesState{LSN: "0/50", Collections: map[string]CollectionName{}}}

	_, err := StartNames(true, store, confirmedAt(0x20), neverFresh(t))

	if !errors.Is(err, ErrNameMapAheadOfSlot) {
		t.Fatalf("err = %v, want ErrNameMapAheadOfSlot", err)
	}
}

// The base of the saved map moves only to the position given (what Postgres
// holds on disk), never past it, so a restart can always be put back.
func TestTheSavedBaseNeverPassesTheKeptPosition(t *testing.T) {
	names := NewNameMap()
	names.Reset(pglogrepl.LSN(0x10), map[int64]CollectionName{5: {"shop", "orders"}})
	names.Rename(pglogrepl.LSN(0x30), "shop", "orders", "sales")

	state := names.StateAt(pglogrepl.LSN(0x40), pglogrepl.LSN(0x20))

	if state.LSN != "0/20" || len(state.Changes) != 1 || state.Collections["5"].Collection != "orders" {
		t.Fatalf("state = %+v", state)
	}
}

func TestACatalogInsertWithoutAReadableIdIsCounted(t *testing.T) {
	parser := catalogParser(t)
	before := withheld("catalog_row_unreadable")

	parser.Parse(buildInsertMsg(catalogRelation, []testTupleVal{{'t', "shop"}, {'t', "refunds"}, {'n', ""}, {'n', ""}, {'n', ""}}), "0/2")

	if got := withheld("catalog_row_unreadable") - before; got != 1 {
		t.Fatalf("moved by %v, want 1", got)
	}
}

// A rename whose new image carries no readable id is followed by the old
// names the key image holds.
func TestARenameWithoutAnIdInTheNewImageFollowsTheOldName(t *testing.T) {
	parser := catalogParser(t)

	parser.Parse(buildKeyOnlyCatalogUpdate(catalogRelation,
		[]testTupleVal{{'t', "shop"}, {'t', "orders"}, {'n', ""}, {'n', ""}, {'n', ""}},
		[]testTupleVal{{'t', "shop"}, {'t', "sales"}, {'u', ""}, {'n', ""}, {'n', ""}}), "0/5")

	if event := insertDocument(t, parser, relationID); event == nil || event.Table != "sales" {
		t.Fatalf("event = %+v, want it under the new name", event)
	}
}

// What is saved for a position holds no change decoded after it: that change
// is not confirmed and the slot sends it again.
func TestTheSavedChangesStopAtThePositionSaved(t *testing.T) {
	names := NewNameMap()
	names.Reset(pglogrepl.LSN(0x10), map[int64]CollectionName{5: {"shop", "orders"}})
	names.Rename(pglogrepl.LSN(0x30), "shop", "orders", "sales")
	names.Rename(pglogrepl.LSN(0x50), "shop", "sales", "refunds")

	state := names.StateAt(pglogrepl.LSN(0x40), pglogrepl.LSN(0x10))

	if len(state.Changes) != 1 || state.Changes[0].Collection != "sales" {
		t.Fatalf("changes = %+v, want only the rename at 0/30", state.Changes)
	}
}

func TestACatalogChangeTheMapCannotFollowIsCounted(t *testing.T) {
	parser := catalogParser(t)
	before := withheld("catalog_row_unreadable")

	parser.Parse(buildDeleteMsgWithTuple(catalogRelation, 'K', nil)[:5], "0/5")
	parser.Parse(buildDeleteMsgWithTuple(catalogRelation, 'K', []testTupleVal{{'n', ""}, {'n', ""}, {'n', ""}, {'n', ""}, {'n', ""}}), "0/6")
	parser.Parse(buildKeyOnlyCatalogUpdate(catalogRelation,
		[]testTupleVal{{'n', ""}, {'n', ""}, {'n', ""}, {'n', ""}, {'n', ""}},
		[]testTupleVal{{'t', "shop"}, {'t', "sales"}, {'u', ""}, {'n', ""}, {'n', ""}}), "0/7")

	if got := withheld("catalog_row_unreadable") - before; got != 3 {
		t.Fatalf("moved by %v, want 3", got)
	}
}

// A replaced slot is only used with its own map saved: when the save fails
// the new slot is dropped again, and the map in memory is the new slot's,
// still due to be saved.
func TestARecreatedSlotWhoseMapCannotBeSavedIsDroppedAgain(t *testing.T) {
	names := NewNameMap()
	names.Reset(pglogrepl.LSN(0x10), map[int64]CollectionName{5: {"shop", "orders"}})
	store := &memoryNameStore{}
	store.failNext(1)
	var steps []string
	drop := func() error { steps = append(steps, "drop"); return nil }
	create := func() (map[int64]CollectionName, pglogrepl.LSN, error) {
		steps = append(steps, "create")
		return map[int64]CollectionName{5: {"shop", "sales"}}, pglogrepl.LSN(0x90), nil
	}

	err := replaceDocumentSlot(names, store, drop, create)

	if err == nil {
		t.Fatal("a slot without a saved map was kept")
	}
	if len(steps) != 3 || steps[2] != "drop" {
		t.Fatalf("steps = %v, want drop, create, drop", steps)
	}
	if _, collection, _ := names.Name(5); collection != "sales" {
		t.Fatalf("collection = %q, the old slot's names survived", collection)
	}
	if !names.PendingAt(pglogrepl.LSN(0x90)) {
		t.Fatal("the unsaved map is not due to be saved")
	}
}

func TestARecreatedSlotSavesItsMapAndKeepsTheSlot(t *testing.T) {
	names := NewNameMap()
	store := &memoryNameStore{}
	drops := 0
	drop := func() error { drops++; return nil }
	create := func() (map[int64]CollectionName, pglogrepl.LSN, error) {
		return map[int64]CollectionName{5: {"shop", "sales"}}, pglogrepl.LSN(0x90), nil
	}

	if err := replaceDocumentSlot(names, store, drop, create); err != nil {
		t.Fatal(err)
	}

	if state, saves := store.snapshot(); drops != 1 || saves != 1 || state.LSN != "0/90" {
		t.Fatalf("drops = %d, saves = %d, state = %+v", drops, saves, state)
	}
	if names.PendingAt(pglogrepl.LSN(0x90)) {
		t.Fatal("a saved map is still due")
	}
}

func TestReplacingASlotStopsWhenTheOldOneCannotBeDropped(t *testing.T) {
	created := false
	err := replaceDocumentSlot(NewNameMap(), &memoryNameStore{},
		func() error { return errors.New("slot busy") },
		func() (map[int64]CollectionName, pglogrepl.LSN, error) { created = true; return nil, 0, nil })

	if err == nil || created {
		t.Fatalf("err = %v, created = %v", err, created)
	}
}

func TestReplacingASlotReportsAFailedCreate(t *testing.T) {
	err := replaceDocumentSlot(NewNameMap(), &memoryNameStore{},
		func() error { return nil },
		func() (map[int64]CollectionName, pglogrepl.LSN, error) { return nil, 0, errors.New("no slots left") })

	if err == nil {
		t.Fatal("a failed create was not reported")
	}
}

func TestAnUnsavedMapIsDueUntilItIsSaved(t *testing.T) {
	names := NewNameMap()
	names.Reset(pglogrepl.LSN(0x10), map[int64]CollectionName{5: {"shop", "orders"}})
	names.Unsaved()

	if !names.PendingAt(pglogrepl.LSN(0x10)) {
		t.Fatal("an unsaved map with no change is not due")
	}
	names.Saved(names.StateAt(pglogrepl.LSN(0x20), pglogrepl.LSN(0x10)), pglogrepl.LSN(0x20))
	if names.PendingAt(pglogrepl.LSN(0x20)) {
		t.Fatal("a saved map is still due")
	}
}
