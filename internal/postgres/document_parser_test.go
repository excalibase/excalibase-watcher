package postgres

import (
	"encoding/hex"
	"encoding/json"
	"testing"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/excalibase/watcher-go/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	bsonTypeOID = 90001
	relationID  = 7
)

func documentParser(t *testing.T) *Parser {
	t.Helper()
	parser := NewParser(nil, false, nil)
	names := NewNameMap()
	names.Set(0, 5, "shop", "orders")
	parser.EnableDocuments(names)
	parser.Parse(buildRelationMsg(relationID, documentSchema, "documents_5", []testCol{
		{"shard_key_value", 20}, {"object_id", bsonTypeOID}, {"document", bsonTypeOID},
	}), "0/1")
	return parser
}

func hexOf(t *testing.T, document bson.D) string {
	t.Helper()
	raw, err := bson.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	return "BSONHEX" + hex.EncodeToString(raw)
}

func documentTuple(t *testing.T, document bson.D) []testTupleVal {
	text := hexOf(t, document)
	return []testTupleVal{{'t', "1"}, {'t', text}, {'t', text}}
}

func decodedData(t *testing.T, event *cdc.Event) map[string]any {
	t.Helper()
	if event == nil {
		t.Fatal("no event was published")
	}
	var data map[string]any
	if err := json.Unmarshal([]byte(event.Data), &data); err != nil {
		t.Fatalf("data %q: %v", event.Data, err)
	}
	return data
}

func withheld(reason string) float64 {
	return testutil.ToFloat64(metrics.DocumentEventsWithheld.WithLabelValues(reason))
}

func TestAnInsertIsPublishedUnderItsDatabaseAndCollection(t *testing.T) {
	parser := documentParser(t)

	event := parser.Parse(buildInsertMsg(relationID, documentTuple(t, bson.D{{Key: "_id", Value: "a1"}, {Key: "owner", Value: "alice"}, {Key: "total", Value: int32(10)}})), "0/2")

	if event == nil || event.Type != cdc.Insert || event.Schema != "shop" || event.Table != "orders" {
		t.Fatalf("event = %+v", event)
	}
	data := decodedData(t, event)
	if data["owner"] != "alice" || data["_id"] != "a1" {
		t.Fatalf("data = %v", data)
	}
	if total, _ := data["total"].(map[string]any); total["$numberInt"] != "10" {
		t.Fatalf("the int must stay typed in canonical extended JSON: %v", data["total"])
	}
	if len(event.KeyColumns) != 1 || event.KeyColumns[0] != "_id" {
		t.Fatalf("key columns = %v, want _id", event.KeyColumns)
	}
}

func TestADocumentAlreadyInExtendedJsonIsPassedThrough(t *testing.T) {
	parser := documentParser(t)
	json := `{ "_id" : "a1", "owner" : "alice" }`

	event := parser.Parse(buildInsertMsg(relationID, []testTupleVal{{'t', "1"}, {'t', json}, {'t', json}}), "0/2")

	if data := decodedData(t, event); data["owner"] != "alice" {
		t.Fatalf("data = %v", data)
	}
}

func TestAnUpdateCarriesBothImages(t *testing.T) {
	parser := documentParser(t)
	before := documentTuple(t, bson.D{{Key: "_id", Value: "a1"}, {Key: "owner", Value: "alice"}})
	after := documentTuple(t, bson.D{{Key: "_id", Value: "a1"}, {Key: "owner", Value: "bob"}})

	event := parser.Parse(buildUpdateMsg(relationID, before, after), "0/2")

	data := decodedData(t, event)
	oldImage, newImage := data["old"].(map[string]any), data["new"].(map[string]any)
	if oldImage["owner"] != "alice" || newImage["owner"] != "bob" {
		t.Fatalf("data = %v", data)
	}
}

// With the default replica identity the old image holds only the key columns,
// never the document: judging it would mean judging nothing.
func TestAnUpdateWithoutAFullOldImageIsWithheld(t *testing.T) {
	parser := documentParser(t)
	after := documentTuple(t, bson.D{{Key: "_id", Value: "a1"}, {Key: "owner", Value: "bob"}})
	// the tag, not the content, decides: a K image that happens to hold a document is still a key image
	keyOnly := documentTuple(t, bson.D{{Key: "_id", Value: "a1"}, {Key: "owner", Value: "alice"}})
	before := withheld("partial_image")

	noOld := parser.Parse(buildUpdateMsg(relationID, nil, after), "0/2")
	keyed := parser.Parse(buildKeyOnlyUpdate(relationID, keyOnly, after), "0/3")

	if noOld != nil || keyed != nil {
		t.Fatalf("published a half-judged update: %+v %+v", noOld, keyed)
	}
	if got := withheld("partial_image") - before; got != 2 {
		t.Fatalf("withheld counter moved by %v, want 2", got)
	}
}

func buildKeyOnlyUpdate(relID uint32, oldValues, newValues []testTupleVal) []byte {
	buf := []byte{'U'}
	buf = appendUint32(buf, relID)
	buf = append(buf, 'K')
	buf = appendTupleData(buf, oldValues)
	buf = append(buf, 'N')
	return appendTupleData(buf, newValues)
}

func TestADeleteIsPublishedOnlyFromAFullOldImage(t *testing.T) {
	parser := documentParser(t)
	full := documentTuple(t, bson.D{{Key: "_id", Value: "a1"}, {Key: "owner", Value: "alice"}})
	before := withheld("partial_image")

	fromFull := parser.Parse(buildDeleteMsgWithTuple(relationID, 'O', full), "0/2")
	fromKey := parser.Parse(buildDeleteMsgWithTuple(relationID, 'K', full), "0/3")

	if data := decodedData(t, fromFull); data["owner"] != "alice" {
		t.Fatalf("data = %v", data)
	}
	if fromKey != nil {
		t.Fatalf("a key-only delete was published: %+v", fromKey)
	}
	if got := withheld("partial_image") - before; got != 1 {
		t.Fatalf("withheld counter moved by %v, want 1", got)
	}
}

func TestAnUnchangedDocumentIsNeverPublishedAsAValue(t *testing.T) {
	parser := documentParser(t)
	text := hexOf(t, bson.D{{Key: "_id", Value: "a1"}})

	event := parser.Parse(buildUpdateMsg(relationID,
		[]testTupleVal{{'t', "1"}, {'t', text}, {'t', text}},
		[]testTupleVal{{'t', "1"}, {'t', text}, {'u', ""}}), "0/2")

	if event != nil {
		t.Fatalf("published an update whose new document was not carried: %+v", event)
	}
}

func TestOnlyDocumentTablesBecomeEvents(t *testing.T) {
	parser := documentParser(t)
	columns := []testCol{{"shard_key_value", 20}, {"object_id", bsonTypeOID}, {"document", bsonTypeOID}}
	parser.Parse(buildRelationMsg(8, documentSchema, "retry_5", columns), "0/1")
	parser.Parse(buildRelationMsg(9, documentSchema, "documents_5_reshard", columns), "0/1")
	row := documentTuple(t, bson.D{{Key: "_id", Value: "a1"}})

	for _, relation := range []uint32{8, 9} {
		if event := parser.Parse(buildInsertMsg(relation, row), "0/2"); event != nil {
			t.Fatalf("relation %d published: %+v", relation, event)
		}
	}
}

// A collection the map cannot name is skipped and counted, never waited on.
func TestACollectionWithNoNameIsSkippedAndCounted(t *testing.T) {
	parser := documentParser(t)
	parser.Parse(buildRelationMsg(10, documentSchema, "documents_99", []testCol{
		{"shard_key_value", 20}, {"object_id", bsonTypeOID}, {"document", bsonTypeOID},
	}), "0/1")
	before := withheld("unknown_collection")

	event := parser.Parse(buildInsertMsg(10, documentTuple(t, bson.D{{Key: "_id", Value: "a1"}})), "0/2")

	if event != nil || withheld("unknown_collection")-before != 1 {
		t.Fatalf("event = %+v, counter moved by %v", event, withheld("unknown_collection")-before)
	}
}

func TestAnUndecodableDocumentIsRefusedNotPublishedAsText(t *testing.T) {
	parser := documentParser(t)
	before := withheld("undecodable")

	event := parser.Parse(buildInsertMsg(relationID, []testTupleVal{{'t', "1"}, {'t', "BSONHEXzz"}, {'t', "BSONHEXzz"}}), "0/2")

	if event != nil || withheld("undecodable")-before != 1 {
		t.Fatalf("event = %+v, counter moved by %v", event, withheld("undecodable")-before)
	}
}

// A table outside the document schema is never published as a row: its schema
// would be read by the engine as a MongoDB database.
func TestTablesOutsideTheDocumentSchemaAreDroppedAndCounted(t *testing.T) {
	parser := documentParser(t)
	parser.Parse(buildRelationMsg(11, "public", "notes", []testCol{{"id", 23}}), "0/1")
	before := withheld("outside_documents")

	insert := parser.Parse(buildInsertMsg(11, []testTupleVal{{'t', "5"}}), "0/2")
	update := parser.Parse(buildUpdateMsg(11, nil, []testTupleVal{{'t', "5"}}), "0/3")
	remove := parser.Parse(buildDeleteMsgWithTuple(11, 'O', []testTupleVal{{'t', "5"}}), "0/4")
	truncate := parser.Parse(buildTruncateMsg(0, 11), "0/5")

	if insert != nil || update != nil || remove != nil || truncate != nil {
		t.Fatalf("published: %+v %+v %+v %+v", insert, update, remove, truncate)
	}
	if got := withheld("outside_documents") - before; got != 3 {
		t.Fatalf("outside_documents moved by %v, want 3", got)
	}
}

func TestADocumentTableThatHoldsNoCollectionIsCounted(t *testing.T) {
	parser := documentParser(t)
	parser.Parse(buildRelationMsg(12, documentSchema, "retry_5", []testCol{{"shard_key_value", 20}, {"object_id", bsonTypeOID}, {"document", bsonTypeOID}}), "0/1")
	before := withheld("not_a_collection")

	parser.Parse(buildInsertMsg(12, documentTuple(t, bson.D{{Key: "_id", Value: "a1"}})), "0/2")

	if got := withheld("not_a_collection") - before; got != 1 {
		t.Fatalf("not_a_collection moved by %v, want 1", got)
	}
}

func TestAKeyOnlyImageWithNoDocumentColumnIsWithheldToo(t *testing.T) {
	parser := documentParser(t)
	before := withheld("partial_image")

	event := parser.Parse(buildDeleteMsgWithTuple(relationID, 'O', []testTupleVal{{'t', "1"}, {'t', "BSONHEX00"}, {'n', ""}}), "0/2")

	if event != nil || withheld("partial_image")-before != 1 {
		t.Fatalf("event = %+v, counter moved by %v", event, withheld("partial_image")-before)
	}
}

// Whatever shape the server prints a document in, it leaves as canonical
// extended JSON, so the engine reads one form; a bare value is no document.
func TestADocumentInRelaxedJsonLeavesAsCanonical(t *testing.T) {
	parser := documentParser(t)
	text := `{ "_id" : "a1", "total" : 10 }`

	event := parser.Parse(buildInsertMsg(relationID, []testTupleVal{{'t', "1"}, {'t', text}, {'t', text}}), "0/2")

	total, _ := decodedData(t, event)["total"].(map[string]any)
	if total["$numberInt"] != "10" {
		t.Fatalf("total = %v, want canonical", decodedData(t, event)["total"])
	}
}

func TestABareValueIsNotADocument(t *testing.T) {
	parser := documentParser(t)
	before := withheld("undecodable")

	event := parser.Parse(buildInsertMsg(relationID, []testTupleVal{{'t', "1"}, {'t', "123"}, {'t', "123"}}), "0/2")

	if event != nil || withheld("undecodable")-before != 1 {
		t.Fatalf("event = %+v", event)
	}
}

// Whole tells the publisher a document cut down to its key is useless.
func TestADocumentEventIsMarkedWhole(t *testing.T) {
	parser := documentParser(t)

	event := parser.Parse(buildInsertMsg(relationID, documentTuple(t, bson.D{{Key: "_id", Value: "a1"}})), "0/2")

	if event == nil || !event.Whole {
		t.Fatalf("event = %+v, want it marked whole", event)
	}
}

// A row of a table named like the database and collection shares the
// project's subject, so the kind on the wire is what keeps them apart.
func TestADocumentEventIsSentAsADocument(t *testing.T) {
	parser := documentParser(t)

	event := parser.Parse(buildInsertMsg(relationID, documentTuple(t, bson.D{{Key: "_id", Value: "a1"}})), "0/2")
	if event == nil {
		t.Fatal("no event")
	}
	wire, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}

	var sent map[string]any
	if err := json.Unmarshal(wire, &sent); err != nil {
		t.Fatal(err)
	}
	if sent["kind"] != "document" {
		t.Fatalf("kind = %v in %s, want document", sent["kind"], wire)
	}
}

func TestADocumentTableWhoseIdOverflowsIsCounted(t *testing.T) {
	parser := documentParser(t)
	parser.Parse(buildRelationMsg(31, documentSchema, "documents_99999999999999999999", []testCol{
		{"shard_key_value", 20}, {"object_id", bsonTypeOID}, {"document", bsonTypeOID},
	}), "0/1")
	before := withheld("not_a_collection")

	event := parser.Parse(buildInsertMsg(31, documentTuple(t, bson.D{{Key: "_id", Value: "a1"}})), "0/2")

	if event != nil || withheld("not_a_collection")-before != 1 {
		t.Fatalf("event = %+v, counter moved by %v", event, withheld("not_a_collection")-before)
	}
}
