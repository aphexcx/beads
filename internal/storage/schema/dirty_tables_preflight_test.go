package schema

import (
	"context"
	"slices"
	"testing"
)

// TestStagedOnlyTablesOnSQLServer runs the question that words a dirty-table
// refusal against a real sql-server, where its parameters go through a
// prepared statement. A question the server cannot answer reads as "not
// staged only", so a broken one would be silent and leave the wrong advice.
func TestStagedOnlyTablesOnSQLServer(t *testing.T) {
	ctx := context.Background()
	db := openScratchDatabase(t, ctx, startScratchDoltServer(t), "staged_only")
	db.SetMaxOpenConns(1)
	exec := func(statements ...string) {
		t.Helper()
		for _, statement := range statements {
			if err := DrainCall(ctx, db, statement); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
	}
	tables := []string{"taken_back", "kept", "changed_again", "schema_kept", "unstaged"}
	for _, table := range tables {
		exec("CREATE TABLE " + table + " (id INT PRIMARY KEY, v INT)")
	}
	exec("CALL DOLT_COMMIT('-Am', 'tables')",
		"INSERT INTO taken_back VALUES (1, 1)",
		"INSERT INTO kept VALUES (1, 1)",
		"INSERT INTO changed_again VALUES (1, 1)",
		"ALTER TABLE schema_kept ADD COLUMN w INT",
		"CALL DOLT_ADD('-A')",
		"DELETE FROM taken_back WHERE id = 1",
		"UPDATE changed_again SET v = 2 WHERE id = 1",
		"INSERT INTO unstaged VALUES (1, 1)")

	dirty, err := dirtyTables(ctx, db, false)
	if err != nil {
		t.Fatalf("dirtyTables: %v", err)
	}
	for _, table := range tables {
		state, ok := dirty[table]
		if want := table != "unstaged"; !ok || state.staged != want {
			t.Fatalf("precondition: dirty[%s] = %+v (present %v), want staged %v", table, state, ok, want)
		}
	}
	if got := stagedOnlyTables(ctx, db, dirty, tables); !slices.Equal(got, []string{"taken_back"}) {
		t.Errorf("stagedOnlyTables = %v, want [taken_back]", got)
	}
}
