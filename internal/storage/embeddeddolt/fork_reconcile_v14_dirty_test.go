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

	"github.com/steveyegge/beads/internal/storage/depid"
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

// openDirtyDependencyV73Fixture is the v73 store with a second committed issue
// and one uncommitted edge between the two, keyed id. No pending migration of
// either series alters dependencies, so only the dependency re-key can have
// anything to refuse about it.
func openDirtyDependencyV73Fixture(t *testing.T, ctx context.Context, id string) v14Fixture {
	t.Helper()
	return openDirtyForkV73Fixture(t, ctx, func(f v14Fixture) {
		f.exec(`INSERT INTO issues (id, title, description, design, acceptance_criteria, notes, status, priority, issue_type)
			VALUES ('fx-2', 'the edge target', '', '', '', '', 'open', 2, 'task')`)
		commitV14Fixture(t, ctx, f, "a second issue")
		seedDependency(t, ctx, f.conn, id, "fx-1", strptr("fx-2"), nil, nil)
	})
}

// TestV14UpmergeDirtyRekeyRefusalWritesNothing: the dependency re-key refuses
// to rewrite an edge table that holds uncommitted changes. It runs after the
// main series, so its refusal used to come with migrations 0067-0078 and the
// custom status and type backfill already applied and committed: a refused
// pass moved the store. The same question is asked before the first write.
func TestV14UpmergeDirtyRekeyRefusalWritesNothing(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt tests")
	}
	ctx := context.Background()
	f := openDirtyDependencyV73Fixture(t, ctx, "not-the-derived-id")

	requireRefusedAsFound(t, ctx, f, "dependencies")
	// A second refused pass is the same no-op.
	requireRefusedAsFound(t, ctx, f, "dependencies")

	// The advice converges: commit the working set, run the pass again, and
	// the re-key has moved the edge to its derived id.
	commitV14Fixture(t, ctx, f, "commit the working set at the current schema")
	if _, err := schema.MigrateUp(ctx, f.conn); err != nil {
		t.Fatalf("MigrateUp after the working set was committed: %v", err)
	}
	assertV14Reconciled(t, ctx, f)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dependencies", 1)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dependencies WHERE id = '"+depid.New("fx-1", "fx-2")+"'", 1)
	assertSecondPassIsANoOp(t, ctx, f)
}

// TestV14UpmergeDirtyConvergedDependencyDoesNotRefuse: an uncommitted edge
// that already carries its derived id gives the re-key nothing to write, so
// neither the early question nor the re-key itself refuses: the pass
// converges and leaves the edge uncommitted, out of its own commits.
func TestV14UpmergeDirtyConvergedDependencyDoesNotRefuse(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt tests")
	}
	ctx := context.Background()
	f := openDirtyDependencyV73Fixture(t, ctx, depid.New("fx-1", "fx-2"))

	if _, err := schema.MigrateUp(ctx, f.conn); err != nil {
		t.Fatalf("MigrateUp with only a converged edge dirty: %v", err)
	}
	assertV14Reconciled(t, ctx, f)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dolt_status WHERE table_name = 'dependencies' AND staged = false", 1)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dependencies AS OF 'HEAD'", 0)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dependencies", 1)
}

// TestV14UpmergeDirtyRefusalAdviceForARevertedStagedChange: a staged change
// whose table is back at HEAD in the working tree is kept, and the pass
// refuses. `bd dolt commit` cannot clear that state: it commits the working
// set, which holds no change, so Dolt answers "nothing to commit" and the
// staged change stays. The refusal has to name a step that does clear it.
func TestV14UpmergeDirtyRefusalAdviceForARevertedStagedChange(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt tests")
	}
	ctx := context.Background()
	f := openDirtyForkV73Fixture(t, ctx, func(f v14Fixture) {
		f.exec(`INSERT INTO issues (id, title, description, design, acceptance_criteria, notes, status, priority, issue_type)
			VALUES ('fx-2', 'staged, then taken back', '', '', '', '', 'open', 2, 'task')`)
		f.exec("CALL DOLT_ADD('issues')")
		f.exec("DELETE FROM issues WHERE id = 'fx-2'")
	})
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dolt_diff('HEAD', 'WORKING', 'issues')", 0)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dolt_diff('HEAD', 'STAGED', 'issues')", 1)

	requireRefusedAsFound(t, ctx, f, "issues")

	// Why the usual advice is wrong here: the commit `bd dolt commit` runs.
	before := v14StoreState(t, ctx, f.conn)
	if _, err := f.conn.ExecContext(ctx, "CALL DOLT_COMMIT('-Am', 'commit the working set')"); err == nil ||
		!strings.Contains(strings.ToLower(err.Error()), "nothing to commit") {
		t.Fatalf("DOLT_COMMIT('-Am') = %v, want \"nothing to commit\"; if Dolt now clears this state, the refusal can name bd dolt commit alone again", err)
	}
	if after := v14StoreState(t, ctx, f.conn); after != before {
		t.Fatalf("the empty commit changed the store.\nbefore:\n%s\nafter:\n%s", before, after)
	}

	_, err := schema.MigrateUp(ctx, f.conn)
	if err == nil {
		t.Fatal("MigrateUp = nil, want the dirty-table refusal")
	}
	const step = "CALL DOLT_RESET('issues')"
	if !strings.Contains(err.Error(), step) {
		t.Fatalf("the refusal does not name %s, the step that clears a staged change bd dolt commit cannot commit:\n%v", step, err)
	}

	// The step it names, then the pass again.
	f.exec(step)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dolt_status", 0)
	if _, err := schema.MigrateUp(ctx, f.conn); err != nil {
		t.Fatalf("MigrateUp after %s: %v", step, err)
	}
	assertV14Reconciled(t, ctx, f)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM issues", 1)
}
