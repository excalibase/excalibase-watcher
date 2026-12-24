package cdc

import (
	"encoding/json"
	"fmt"
	"time"
)

type EventType int

const (
	Begin EventType = iota
	Commit
	Insert
	Update
	Delete
	DDL
	Truncate
	Heartbeat
	// Gap says changes were missed: whoever follows the stream has to read again.
	Gap
)

func (t EventType) String() string {
	switch t {
	case Begin:
		return "BEGIN"
	case Commit:
		return "COMMIT"
	case Insert:
		return "INSERT"
	case Update:
		return "UPDATE"
	case Delete:
		return "DELETE"
	case DDL:
		return "DDL"
	case Truncate:
		return "TRUNCATE"
	case Heartbeat:
		return "HEARTBEAT"
	case Gap:
		return "GAP"
	default:
		return "UNKNOWN"
	}
}

func (t EventType) MarshalJSON() ([]byte, error) {
	return json.Marshal(t.String())
}

func (t *EventType) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err != nil {
		return err
	}
	switch s {
	case "BEGIN":
		*t = Begin
	case "COMMIT":
		*t = Commit
	case "INSERT":
		*t = Insert
	case "UPDATE":
		*t = Update
	case "DELETE":
		*t = Delete
	case "DDL":
		*t = DDL
	case "TRUNCATE":
		*t = Truncate
	case "HEARTBEAT":
		*t = Heartbeat
	case "GAP":
		*t = Gap
	default:
		return fmt.Errorf("unknown event type: %q", s)
	}
	return nil
}

// KindDocument marks a change of a DocumentDB document: Schema is its
// database and Table its collection.
const KindDocument = "document"

type Event struct {
	Type            EventType `json:"type"`
	Schema          string    `json:"schema"`
	Table           string    `json:"table,omitempty"`
	Data            string    `json:"data,omitempty"`
	RawMessage      string    `json:"rawMessage,omitempty"`
	LSN             string    `json:"lsn,omitempty"`
	Timestamp       int64     `json:"timestamp"`
	SourceTimestamp int64     `json:"sourceTimestamp"`
	// Kind is KindDocument for a DocumentDB document change and empty for a
	// row: both share the project's subjects, and a table may be named like
	// a database and collection.
	Kind string `json:"kind,omitempty"`
	// SourceID identifies the change at its source (same value on every
	// re-read), so the publisher can dedupe; empty when there is no position.
	SourceID string `json:"-"`
	// Sequence is the event's place in its listener's hand-off order, which
	// is the order the publisher acks in; 0 when the listener does not gate.
	Sequence uint64 `json:"-"`
	// GapNumber tells one listener's Gap events apart; 0 on every other event.
	GapNumber uint64 `json:"-"`
	// DataTruncated marks an event too large for the bus, published with only
	// its key columns (or no data) so consumers can refetch the row.
	DataTruncated bool `json:"dataTruncated,omitempty"`
	// KeyColumns names the row's replica identity columns, when known.
	KeyColumns []string `json:"-"`
	// Whole marks an event that is useless cut down to its key: a document
	// is judged by every field, so one too large for the bus is not published.
	Whole bool `json:"-"`
}

func NewEvent(typ EventType, schema, table, data, rawMessage, lsn string) Event {
	return Event{
		Type:       typ,
		Schema:     schema,
		Table:      table,
		Data:       data,
		RawMessage: rawMessage,
		LSN:        lsn,
		Timestamp:  time.Now().UnixMilli(),
	}
}

func NewEventWithSourceTS(typ EventType, schema, table, data, rawMessage, lsn string, sourceTimestamp int64) Event {
	e := NewEvent(typ, schema, table, data, rawMessage, lsn)
	e.SourceTimestamp = sourceTimestamp
	return e
}
