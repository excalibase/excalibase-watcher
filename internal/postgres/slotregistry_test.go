package postgres

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

type recordingExecer struct{ statements []string }

func (r *recordingExecer) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	r.statements = append(r.statements, sql)
	return pgconn.CommandTag{}, nil
}

// The registry lives in its own schema whatever the role's search_path, so a
// watcher reading a database it may not create in (DocumentDB's) still finds
// the table provisioning made for it.
func TestTheSlotOwnerRegistryIsSchemaQualified(t *testing.T) {
	if slotOwnersTable != slotOwnersSchema+"."+slotOwnersRelation {
		t.Fatalf("slotOwnersTable = %q", slotOwnersTable)
	}
	db := &recordingExecer{}
	registry := newSlotRegistry("cdc_documentdb", "pod-1")
	if err := registry.ensureTable(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if err := registry.register(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	for _, statement := range db.statements {
		if !strings.Contains(statement, "excalibase_cdc.excalibase_cdc_slot_owners") {
			t.Errorf("statement does not name the schema: %s", statement)
		}
	}
}

// An existing table is used as it is: no DDL runs, so a role with only
// USAGE on the schema and DML on the table keeps its registry.
func TestEnsuringTheRegistryCreatesNothingThatExists(t *testing.T) {
	ddl := slotOwnersDDL
	if !strings.Contains(ddl, "to_regclass('"+slotOwnersTable+"') IS NULL") {
		t.Fatalf("the DDL runs even when the table exists: %s", ddl)
	}
	if !strings.Contains(ddl, "to_regnamespace('"+slotOwnersSchema+"') IS NULL") {
		t.Fatalf("the schema is created even when it exists: %s", ddl)
	}
}
