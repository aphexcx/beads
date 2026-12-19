//go:build cgo

package embeddeddolt_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/steveyegge/beads/internal/storage/schema"
)

// A refused migration pass must leave the store exactly as it found it.
//
// The dirty-table guard (gastownhall/beads#4566) refuses a pass whose pending
// migrations would alter a committable table that already holds uncommitted
// changes. On the fork's v73 store that refusal used to come only after the
// pass had committed its dolt_ignore seed to HEAD and deleted the fork-numbered
// cursor rows (main 70-73, ignored 25-29): the pass refused, and the store was
// left between two schemas, its main cursor reading 66 and its ignored cursor
// 24. Neither cursor is what the pending set is computed from until the rows
// are gone, so the guard has to read the cursors as the planned rewrites will
// leave them, before the first write.

// v14StoreState renders everything a refused pass could have changed: the
// commit graph, the session's HEAD, staged and working roots, which tables
// differ and whether they are staged, the dolt_ignore rows, and both cursors
// row by row.
func v14StoreState(t *testing.T, ctx context.Context, conn *sql.Conn) string {
	t.Helper()
	var b strings.Builder
	for _, q := range []string{
		"SELECT commit_hash, message FROM dolt_log",
		"SELECT @@forkv73_head, @@forkv73_staged, @@forkv73_working",
		"SELECT table_name, staged, status FROM dolt_status ORDER BY table_name, staged",
		"SELECT pattern, ignored FROM dolt_ignore ORDER BY pattern",
		"SELECT version, content_hash FROM schema_migrations ORDER BY version",
		"SELECT version, content_hash FROM ignored_schema_migrations ORDER BY version",
	} {
		rows, err := conn.QueryContext(ctx, q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		cols, err := rows.Columns()
		if err != nil {
			rows.Close()
			t.Fatalf("%s: columns: %v", q, err)
		}
		fmt.Fprintf(&b, "%s\n", q)
		for rows.Next() {
			vals := make([]any, len(cols))
			for i := range vals {
				vals[i] = new(any)
			}
			if err := rows.Scan(vals...); err != nil {
				rows.Close()
				t.Fatalf("%s: scan: %v", q, err)
			}
			for _, v := range vals {
				fmt.Fprintf(&b, " %s", formatStateValue(*(v.(*any))))
			}
			b.WriteString("\n")
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("%s: close: %v", q, err)
		}
	}
	return b.String()
}

func formatStateValue(v any) string {
	if raw, ok := v.([]byte); ok {
		return string(raw)
	}
	return fmt.Sprint(v)
}

// openDirtyForkV73Fixture is the fork's committed v73 store (ignored 29) with
// one committed issue, then the uncommitted change dirty leaves behind.
func openDirtyForkV73Fixture(t *testing.T, ctx context.Context, dirty func(f v14Fixture)) v14Fixture {
	t.Helper()
	f := openForkV73Fixture(t, ctx, 29)
	f.exec(`INSERT INTO issues (id, title, description, design, acceptance_criteria, notes, status, priority, issue_type)
		VALUES ('fx-1', 'committed title', '', '', '', '', 'open', 2, 'task')`)
	commitV14Fixture(t, ctx, f, "an issue written by the fork's v73 build")
	requireLineage(t, ctx, f, schema.ForkLineagePreMerge, "v1.4.0 upmerge")
	dirty(f)
	return f
}

// requireRefusedAsFound runs MigrateUp and requires the dirty-table refusal,
// naming wantTable, with the store exactly as before the call.
func requireRefusedAsFound(t *testing.T, ctx context.Context, f v14Fixture, wantTable string) {
	t.Helper()
	before := v14StoreState(t, ctx, f.conn)
	_, err := schema.MigrateUp(ctx, f.conn)
	var dirtyErr *schema.DirtyTablesError
	if !errors.As(err, &dirtyErr) {
		t.Fatalf("MigrateUp on the dirty v73 store = %T (%v), want *schema.DirtyTablesError", err, err)
	}
	if !slices.Contains(dirtyErr.Tables, wantTable) {
		t.Fatalf("DirtyTablesError names %v, want %q among them", dirtyErr.Tables, wantTable)
	}
	if after := v14StoreState(t, ctx, f.conn); after != before {
		t.Fatalf("the refused pass changed the store.\nbefore:\n%s\nafter:\n%s", before, after)
	}
	// The cursors in plain numbers, for the reader of a failure above.
	assertScalar(t, ctx, f.conn, "SELECT COALESCE(MAX(version),0) FROM schema_migrations", 73)
	assertScalar(t, ctx, f.conn, "SELECT COALESCE(MAX(version),0) FROM ignored_schema_migrations", 29)
}

// TestV14UpmergeDirtyRefusalWritesNothing: an uncommitted change in issues,
// which upstream's main 0067 alters, on the fork's v73 store. The pass refuses
// before it writes anything, and its advice converges: commit the working set
// at the current schema, run the pass again.
func TestV14UpmergeDirtyRefusalWritesNothing(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt tests")
	}
	ctx := context.Background()
	f := openDirtyForkV73Fixture(t, ctx, func(f v14Fixture) {
		f.exec("UPDATE issues SET title = 'uncommitted title' WHERE id = 'fx-1'")
	})

	requireRefusedAsFound(t, ctx, f, "issues")
	// A second refused pass is the same no-op: nothing was half done.
	requireRefusedAsFound(t, ctx, f, "issues")

	// The advice: commit the working set at the current schema (what
	// `bd dolt commit` runs), then the pass again.
	commitV14Fixture(t, ctx, f, "commit the working set at the current schema")
	if _, err := schema.MigrateUp(ctx, f.conn); err != nil {
		t.Fatalf("MigrateUp after the working set was committed: %v", err)
	}
	assertV14Reconciled(t, ctx, f)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM issues WHERE id = 'fx-1' AND title = 'uncommitted title'", 1)
	assertSecondPassIsANoOp(t, ctx, f)
}

// TestV14UpmergeDirtyRefusalKeepsAStagedChangeStaged: the same refusal when
// the operator had staged the change. The pass unstages pre-existing staged
// tables before it runs, so that nothing of theirs rides into its commits; a
// pass that refuses must not have done that either.
func TestV14UpmergeDirtyRefusalKeepsAStagedChangeStaged(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt tests")
	}
	ctx := context.Background()
	f := openDirtyForkV73Fixture(t, ctx, func(f v14Fixture) {
		f.exec("UPDATE issues SET title = 'staged title' WHERE id = 'fx-1'")
		f.exec("CALL DOLT_ADD('issues')")
	})
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dolt_status WHERE table_name = 'issues' AND staged = true", 1)

	requireRefusedAsFound(t, ctx, f, "issues")
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dolt_status WHERE table_name = 'issues' AND staged = true", 1)
}

// TestV14UpmergeDirtyRowInAnUntouchedTableDoesNotRefuse: an uncommitted
// config row, the shape a server-mode store's ordinary commit leaves behind
// (it does not commit config, GH#2455). No pending migration alters config,
// so the guard has nothing to refuse: the pass converges and leaves the row
// uncommitted, out of its own commits. The earlier check must refuse no
// more than the late one did.
func TestV14UpmergeDirtyRowInAnUntouchedTableDoesNotRefuse(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt tests")
	}
	ctx := context.Background()
	f := openDirtyForkV73Fixture(t, ctx, func(f v14Fixture) {
		f.exec("INSERT INTO config (`key`, value) VALUES ('kv.memory.dirty-probe', 'uncommitted')")
	})

	if _, err := schema.MigrateUp(ctx, f.conn); err != nil {
		t.Fatalf("MigrateUp with only a config row dirty: %v", err)
	}
	assertV14Reconciled(t, ctx, f)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dolt_status WHERE table_name = 'config' AND staged = false", 1)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM config AS OF 'HEAD' WHERE `key` = 'kv.memory.dirty-probe'", 0)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM config WHERE `key` = 'kv.memory.dirty-probe' AND value = 'uncommitted'", 1)
}
