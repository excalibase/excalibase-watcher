package cdc

import (
	"encoding/json"
	"testing"
)

func TestAGapEventIsPublishedAndKeepsItsName(t *testing.T) {
	if !IsPublishable(Gap) {
		t.Fatal("a gap event must reach the bus")
	}
	wire, err := json.Marshal(Gap)
	if err != nil || string(wire) != `"GAP"` {
		t.Fatalf("Gap marshals to %s (%v)", wire, err)
	}
	var back EventType
	if err := json.Unmarshal(wire, &back); err != nil || back != Gap {
		t.Fatalf("round trip gave %v (%v)", back, err)
	}
}
