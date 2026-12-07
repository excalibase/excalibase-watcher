package cdc

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestARowEventCarriesNoKind(t *testing.T) {
	wire, err := json.Marshal(NewEvent(Insert, "app", "orders", `{"id":1}`, "", "0/1"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(wire), `"kind"`) {
		t.Fatalf("a row event must not name a kind: %s", wire)
	}
}

func TestTruncatingADocumentKeepsItsKind(t *testing.T) {
	event := NewEvent(Insert, "app", "orders", `{"_id":1}`, "", "0/1")
	event.Kind = KindDocument

	if event.Truncated().Kind != KindDocument || event.Stripped().Kind != KindDocument {
		t.Fatal("a cut-down document must still be a document")
	}
}
