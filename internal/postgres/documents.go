package postgres

import (
	"encoding/hex"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/excalibase/watcher-go/internal/cdc"
	"github.com/excalibase/watcher-go/internal/metrics"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// documentSchema holds DocumentDB's data tables: one documents_<collection id>
// per collection, with the document in a bson column.
const documentSchema = "documentdb_data"

const (
	documentColumn = "document"
	bsonHexPrefix  = "BSONHEX"
	// documentKey is what a document is identified by in an event: its _id.
	documentKey = "_id"
)

// Reasons a DocumentDB change is not published; each is a label of
// cdc_documentdb_events_withheld_total.
const (
	reasonPartialImage      = "partial_image"
	reasonUnknownCollection = "unknown_collection"
	reasonUndecodable       = "undecodable"
	reasonOutsideDocuments  = "outside_documents"
	reasonNotACollection    = "not_a_collection"
	reasonTruncate          = "truncate"
	reasonCatalogRow        = "catalog_row_unreadable"
)

var documentTableName = regexp.MustCompile(`^documents_(\d+)$`)

// catalogSchema and catalogTable name DocumentDB's collection catalog, which
// is part of the publication so renames and drops arrive in stream order.
const (
	catalogSchema = "documentdb_api_catalog"
	catalogTable  = "collections"
)

type documentMode struct {
	names  *NameMap
	warned map[string]struct{}
}

// EnableDocuments makes the parser read DocumentDB's data tables as MongoDB
// collections: schema is the database, table the collection, and the event
// carries the document. A change whose image is not whole is withheld.
func (p *Parser) EnableDocuments(names *NameMap) {
	p.documents = &documentMode{names: names, warned: make(map[string]struct{})}
}

// isDocumentRelation is true for the tables document mode reads: the document
// schema and the catalog. Every other table is dropped and counted, never
// published as a row: its schema would be read as a MongoDB database.
func (p *Parser) isDocumentRelation(rel *RelationInfo) bool {
	return rel.Namespace == documentSchema || isCatalog(rel)
}

// withholdOutsideDocuments counts a change to a table that is no collection.
func (p *Parser) withholdOutsideDocuments(rel *RelationInfo, reason string) {
	if rel.Name == slotOwnersRelation && rel.Namespace == slotOwnersSchema {
		return // the watcher's own bookkeeping
	}
	if reason != reasonTruncate && rel.Namespace != documentSchema {
		reason = reasonOutsideDocuments
	}
	p.withhold(reason, rel)
}

func isCatalog(rel *RelationInfo) bool {
	return rel.Namespace == catalogSchema && rel.Name == catalogTable
}

// column is the text of one named column of a tuple, and whether it was sent.
func (rel *RelationInfo) column(tuple []tupleColumn, name string) (string, bool) {
	index := slices.Index(rel.Columns, name)
	if index < 0 || index >= len(tuple) || tuple[index].kind != 't' {
		return "", false
	}
	return tuple[index].value, true
}

// catalogRow reads the names and id a catalog tuple carries; a column the
// message did not send is empty (a key-only image has no id).
func (rel *RelationInfo) catalogRow(tuple []tupleColumn) (database, collection string, id int64, hasID bool) {
	database, _ = rel.column(tuple, "database_name")
	collection, _ = rel.column(tuple, "collection_name")
	if text, sent := rel.column(tuple, "collection_id"); sent {
		if parsed, err := strconv.ParseInt(text, 10, 64); err == nil {
			id, hasID = parsed, true
		}
	}
	return database, collection, id, hasID
}

func (p *Parser) followCatalogInsert(buf *reader, rel *RelationInfo) {
	buf.readByte() // tuple type
	database, collection, id, hasID := rel.catalogRow(readTuple(buf))
	if !hasID || database == "" || collection == "" {
		p.withhold(reasonCatalogRow, rel)
		return
	}
	p.documents.names.Set(p.txnFinalLSN, id, database, collection)
}

// followCatalogUpdate handles a rename, which changes the catalog's key: the
// old image holds the old names, the new one the id.
func (p *Parser) followCatalogUpdate(buf *reader, rel *RelationInfo) {
	var oldTuple, newTuple []tupleColumn
	tupleType := buf.readByte()
	if tupleType == 'K' || tupleType == 'O' {
		oldTuple = readTuple(buf)
		tupleType = buf.readByte()
	}
	if tupleType == 'N' {
		newTuple = readTuple(buf)
	}
	oldDatabase, oldCollection, _, _ := rel.catalogRow(oldTuple)
	database, collection, id, hasID := rel.catalogRow(newTuple)
	switch {
	case hasID && database != "" && collection != "":
		p.documents.names.Set(p.txnFinalLSN, id, database, collection)
	case oldCollection != "" && collection != "":
		p.documents.names.Rename(p.txnFinalLSN, oldDatabase, oldCollection, collection)
	default:
		p.withhold(reasonCatalogRow, rel)
	}
}

func (p *Parser) followCatalogDelete(buf *reader, rel *RelationInfo) {
	if buf.remaining() == 0 {
		p.withhold(reasonCatalogRow, rel)
		return
	}
	buf.readByte() // tuple type
	database, collection, _, _ := rel.catalogRow(readTuple(buf))
	if database == "" || collection == "" {
		p.withhold(reasonCatalogRow, rel)
		return
	}
	p.documents.names.RemoveByName(p.txnFinalLSN, database, collection)
}

type tupleColumn struct {
	kind  byte
	value string
}

func readTuple(buf *reader) []tupleColumn {
	if buf.remaining() < 2 {
		return nil
	}
	columns := make([]tupleColumn, int(buf.readUint16()))
	for i := range columns {
		columns[i].kind = buf.readByte()
		if columns[i].kind == 't' {
			columns[i].value = string(buf.readBytes(int(buf.readUint32())))
		}
	}
	return columns
}

// documentOf renders the tuple's document column as canonical extended JSON.
func (p *Parser) documentOf(rel *RelationInfo, tuple []tupleColumn) (string, string) {
	index := slices.Index(rel.Columns, documentColumn)
	if index < 0 || index >= len(tuple) || tuple[index].kind != 't' {
		return "", reasonPartialImage
	}
	text, err := documentJSON(tuple[index].value)
	if err != nil {
		slog.Warn("documentdb: document could not be decoded", "table", rel.Name, "error", err)
		return "", reasonUndecodable
	}
	return text, ""
}

// documentJSON reads what bson's text output gives: canonical extended JSON,
// or the BSONHEX form the server falls back to.
func documentJSON(text string) (string, error) {
	var raw bson.Raw
	if strings.HasPrefix(text, bsonHexPrefix) {
		decoded, err := hex.DecodeString(strings.TrimPrefix(text, bsonHexPrefix))
		if err != nil {
			return "", fmt.Errorf("BSONHEX: %w", err)
		}
		raw = decoded
	} else if err := bson.UnmarshalExtJSON([]byte(text), false, &raw); err != nil {
		return "", fmt.Errorf("extended JSON: %w", err)
	}
	out, err := bson.MarshalExtJSON(raw, true, false)
	if err != nil {
		return "", fmt.Errorf("bson: %w", err)
	}
	return string(out), nil
}

var hints = map[string]string{
	reasonPartialImage:      "a collection must have REPLICA IDENTITY FULL for its updates and deletes to be judged",
	reasonUnknownCollection: "the collection is not in the name map; it was created or renamed while the map could not follow",
	reasonUndecodable:       "the document could not be decoded as BSON or extended JSON",
	reasonOutsideDocuments:  "only the document schema and the collection catalog belong in the publication",
	reasonNotACollection:    "a table of the document schema that holds no collection (retry or reshard copy)",
	reasonTruncate:          "a mass delete has no row images to judge",
	reasonCatalogRow:        "a catalog change carried no readable id or names; the map could not follow it",
}

// withhold counts a change that is not published, and says so once per table
// and reason.
func (p *Parser) withhold(reason string, rel *RelationInfo) {
	metrics.DocumentEventsWithheld.WithLabelValues(reason).Inc()
	key := reason + "/" + rel.Name
	if _, seen := p.documents.warned[key]; seen {
		return
	}
	p.documents.warned[key] = struct{}{}
	slog.Warn("documentdb: change not published", "reason", reason, "table", rel.Name, "hint", hints[reason])
}

// collectionOf names the collection a data table holds; false for every table
// of the schema that is not one (retry_<id>, a reshard copy, anything else).
func (p *Parser) collectionOf(rel *RelationInfo) (database, collection string, ok bool) {
	match := documentTableName.FindStringSubmatch(rel.Name)
	if match == nil {
		p.withhold(reasonNotACollection, rel)
		return "", "", false
	}
	id, err := strconv.ParseInt(match[1], 10, 64)
	if err != nil {
		p.withhold(reasonNotACollection, rel)
		return "", "", false
	}
	database, collection, ok = p.documents.names.Name(id)
	if !ok {
		p.withhold(reasonUnknownCollection, rel)
	}
	return database, collection, ok
}

func (p *Parser) documentEvent(kind cdc.EventType, op, database, collection, data, lsn string) *cdc.Event {
	event := cdc.NewEvent(kind, database, collection, data, op, lsn)
	event.KeyColumns = []string{documentKey}
	event.Whole = true
	event.Kind = cdc.KindDocument
	return &event
}

func (p *Parser) parseDocumentInsert(buf *reader, rel *RelationInfo, lsn string) *cdc.Event {
	if !p.isDocumentRelation(rel) {
		p.withholdOutsideDocuments(rel, reasonOutsideDocuments)
		return nil
	}
	if isCatalog(rel) {
		p.followCatalogInsert(buf, rel)
		return nil
	}
	database, collection, ok := p.collectionOf(rel)
	if !ok {
		return nil
	}
	buf.readByte() // tuple type
	data, reason := p.documentOf(rel, readTuple(buf))
	if reason != "" {
		p.withhold(reason, rel)
		return nil
	}
	return p.documentEvent(cdc.Insert, "INSERT", database, collection, data, lsn)
}

func (p *Parser) parseDocumentUpdate(buf *reader, rel *RelationInfo, lsn string) *cdc.Event {
	if !p.isDocumentRelation(rel) {
		p.withholdOutsideDocuments(rel, reasonOutsideDocuments)
		return nil
	}
	if isCatalog(rel) {
		p.followCatalogUpdate(buf, rel)
		return nil
	}
	database, collection, ok := p.collectionOf(rel)
	if !ok {
		return nil
	}
	var oldTuple, newTuple []tupleColumn
	oldType := byte(0)
	tupleType := buf.readByte()
	if tupleType == 'K' || tupleType == 'O' {
		oldType, oldTuple = tupleType, readTuple(buf)
		tupleType = buf.readByte()
	}
	if tupleType == 'N' {
		newTuple = readTuple(buf)
	}
	if oldType != 'O' {
		p.withhold(reasonPartialImage, rel)
		return nil
	}
	oldData, reason := p.documentOf(rel, oldTuple)
	if reason == "" {
		var newData string
		if newData, reason = p.documentOf(rel, newTuple); reason == "" {
			return p.documentEvent(cdc.Update, "UPDATE", database, collection,
				`{"old":`+oldData+`, "new":`+newData+`}`, lsn)
		}
	}
	p.withhold(reason, rel)
	return nil
}

func (p *Parser) parseDocumentDelete(buf *reader, rel *RelationInfo, lsn string) *cdc.Event {
	if !p.isDocumentRelation(rel) {
		p.withholdOutsideDocuments(rel, reasonOutsideDocuments)
		return nil
	}
	if isCatalog(rel) {
		p.followCatalogDelete(buf, rel)
		return nil
	}
	database, collection, ok := p.collectionOf(rel)
	if !ok {
		return nil
	}
	if buf.remaining() == 0 || buf.readByte() != 'O' {
		p.withhold(reasonPartialImage, rel)
		return nil
	}
	data, reason := p.documentOf(rel, readTuple(buf))
	if reason != "" {
		p.withhold(reason, rel)
		return nil
	}
	return p.documentEvent(cdc.Delete, "DELETE", database, collection, data, lsn)
}
