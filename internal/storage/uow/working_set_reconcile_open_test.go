package uow

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	mysql "github.com/go-sql-driver/mysql"
	"github.com/steveyegge/beads/internal/storage/dbproxy/proxy"
	"github.com/steveyegge/beads/internal/storage/schema"
	"github.com/steveyegge/beads/internal/testutil"
)

// The proxied-server leg of a refused migration on a dirty store (from
// the beads 15 upmerge reviews' row 33, the Neon read's probe 4b).
//
// The store is the fork's v73 store (main 73, ignored 29) on a shared
// sql-server, with an uncommitted change in issues, which upstream's main
// 0067 alters. `bd migrate schema --force` must refuse it before writing
// anything, and the refusal's advice must work on this front door too:
// `bd dolt commit` opens the provider for a working-set reconcile, with no
// consent of its own, so the open must get past both the shared-store gate's
// refusal and the dirty-table refusal (as server mode's LenientOpen and
// embedded mode's OpenForWorkingSetReconcile do) and commit the working set at
// the current schema. The forced migrate then converges.

var (
	// The files whose content the fork's v1.3.1 build recorded under main
	// 70-73 and ignored 25-29 (see embeddeddolt's fork_reconcile_v14 tests).
	dirtyV73MainFiles = map[int]string{
		70: "0075_create_linear_label_snapshots.up.sql",
		71: "0076_linear_snapshots_dolt_ignore.up.sql",
		72: "0077_add_comment_external_ref.up.sql",
		73: "0078_create_attachments.up.sql",
	}
	dirtyV73IgnoredFiles = map[int]string{
		25: "0032_create_linear_issue_snapshots.up.sql",
		26: "0033_create_linear_project_snapshots.up.sql",
		27: "0034_add_wisp_comment_external_ref.up.sql",
		28: "0025_add_events_journal_actor.up.sql",
		29: "0026_dep_rekey_dedup_marker.up.sql",
	}
)

// buildDirtyV73Database creates database on the server as the fork's v1.3.1
// build left it, with one committed issue, then leaves that issue's title
// changed and uncommitted.
func buildDirtyV73Database(t *testing.T, ctx context.Context, admin *sql.DB, database string) {
	t.Helper()
	conn, err := admin.Conn(ctx)
	if err != nil {
		t.Fatalf("pin admin connection: %v", err)
	}
	defer conn.Close()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("exec %.80q: %v", query, err)
		}
	}
	record := func(table string, version int, body string) {
		t.Helper()
		exec(body)
		sum := sha256.Sum256([]byte(body))
		exec("INSERT INTO "+table+" (version, content_hash) VALUES (?, ?)", version, hex.EncodeToString(sum[:]))
	}
	exec("CREATE DATABASE `" + database + "`")
	exec("USE `" + database + "`")
	if _, err := schema.MigrateUpTo(ctx, conn, 66); err != nil {
		t.Fatalf("MigrateUpTo(66): %v", err)
	}
	for version := 70; version <= 73; version++ {
		body, err := schema.MigrationSQL(dirtyV73MainFiles[version])
		if err != nil {
			t.Fatal(err)
		}
		record("schema_migrations", version, body)
	}
	if _, err := schema.MigrateIgnoredUpTo(ctx, conn, 24); err != nil {
		t.Fatalf("MigrateIgnoredUpTo(24): %v", err)
	}
	for version := 25; version <= 29; version++ {
		body, err := schema.IgnoredMigrationSQL(dirtyV73IgnoredFiles[version])
		if err != nil {
			t.Fatal(err)
		}
		record("ignored_schema_migrations", version, body)
	}
	exec(`INSERT INTO issues (id, title, description, design, acceptance_criteria, notes, status, priority, issue_type)
		VALUES ('fx-1', 'committed title', '', '', '', '', 'open', 2, 'task')`)
	exec("CALL DOLT_COMMIT('-Am', 'simulate the fork''s v73 store')")
	exec("UPDATE issues SET title = 'uncommitted title' WHERE id = 'fx-1'")
}

// dirtyV73State renders everything an open could have changed on database:
// the commit graph, the branch's HEAD, staged and working roots, which tables
// differ, the dolt_ignore rows, both cursors row by row, and the issue.
func dirtyV73State(t *testing.T, ctx context.Context, admin *sql.DB, database string) string {
	t.Helper()
	conn, err := admin.Conn(ctx)
	if err != nil {
		t.Fatalf("pin admin connection: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "USE `"+database+"`"); err != nil {
		t.Fatalf("use %s: %v", database, err)
	}
	var b strings.Builder
	for _, q := range []string{
		"SELECT commit_hash, message FROM dolt_log",
		fmt.Sprintf("SELECT @@%[1]s_head, @@%[1]s_staged, @@%[1]s_working", database),
		"SELECT table_name, staged, status FROM dolt_status ORDER BY table_name, staged",
		"SELECT pattern, ignored FROM dolt_ignore ORDER BY pattern",
		"SELECT version, content_hash FROM schema_migrations ORDER BY version",
		"SELECT version, content_hash FROM ignored_schema_migrations ORDER BY version",
		"SELECT id, title FROM issues ORDER BY id",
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
			vals := make([]sql.RawBytes, len(cols))
			dest := make([]any, len(cols))
			for i := range vals {
				dest[i] = &vals[i]
			}
			if err := rows.Scan(dest...); err != nil {
				rows.Close()
				t.Fatalf("%s: scan: %v", q, err)
			}
			for _, v := range vals {
				fmt.Fprintf(&b, " %s", v)
			}
			b.WriteString("\n")
		}
		if err := rows.Close(); err != nil {
			t.Fatalf("%s: close: %v", q, err)
		}
	}
	return b.String()
}

func dirtyV73Scalar(t *testing.T, ctx context.Context, admin *sql.DB, database, query string) int {
	t.Helper()
	conn, err := admin.Conn(ctx)
	if err != nil {
		t.Fatalf("pin admin connection: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "USE `"+database+"`"); err != nil {
		t.Fatalf("use %s: %v", database, err)
	}
	var n int
	if err := conn.QueryRowContext(ctx, query).Scan(&n); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return n
}

func TestWorkingSetReconcileOpenOfADirtyV73Store(t *testing.T) {
	server := testutil.StartIsolatedDoltContainerHandle(t)
	port, err := strconv.Atoi(server.Port)
	if err != nil {
		t.Fatal(err)
	}
	ep := proxy.Endpoint{Host: "127.0.0.1", Port: port}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	admin, err := sql.Open("mysql", buildDSN("tcp", ep, "", "root", "", ""))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()

	const database = "dirtyv73"
	buildDirtyV73Database(t, ctx, admin, database)

	t.Setenv(schema.AllowRemoteMigrateEnv, "")
	t.Cleanup(func() {
		schema.SetForceAllowRemoteMigrate(false)
		schema.SetSharedMigrateConsent(false)
	})
	open := func(opts providerOptions) (UnitOfWorkProvider, string, error) {
		t.Helper()
		var provider UnitOfWorkProvider
		var openErr error
		stderr := captureStderr(t, func() {
			provider, openErr = openAndInitSchema(ctx, "tcp", ep, "", database, "root", "", "", false, "", opts, nil)
		})
		return provider, stderr, openErr
	}
	closeProvider := func(provider UnitOfWorkProvider) {
		t.Helper()
		if provider != nil {
			if err := provider.Close(ctx); err != nil {
				t.Errorf("close provider: %v", err)
			}
		}
	}
	unchanged := func(step, before string) {
		t.Helper()
		if after := dirtyV73State(t, ctx, admin, database); after != before {
			t.Fatalf("%s changed the store.\nbefore:\n%s\nafter:\n%s", step, before, after)
		}
	}

	// 1. `bd migrate schema --force`: consent given, and the pass refuses the
	// dirty issues table before it writes anything.
	before := dirtyV73State(t, ctx, admin, database)
	schema.SetForceAllowRemoteMigrate(true)
	provider, _, err := open(providerOptions{})
	closeProvider(provider)
	var dirtyErr *schema.DirtyTablesError
	if !errors.As(err, &dirtyErr) {
		t.Fatalf("forced migrate open = %T (%v), want *schema.DirtyTablesError", err, err)
	}
	unchanged("the refused forced migrate", before)

	// 2. The refusal's advice, `bd dolt commit`, run with consent still in
	// force (an operator who exported the consent variable): its open meets
	// the same dirty refusal and must pass it, writing nothing.
	provider, stderr, err := open(providerOptions{workingSetReconcile: true})
	closeProvider(provider)
	if err != nil {
		t.Fatalf("working-set reconcile open with consent = %v, want it to warn and continue past the dirty-table refusal", err)
	}
	if !strings.Contains(stderr, "re-run 'bd migrate schema'") {
		t.Errorf("the reconcile open's warning does not say what to run next:\n%s", stderr)
	}
	unchanged("the consented working-set reconcile open", before)

	// 3. `bd dolt commit` as an operator runs it: no consent, so the
	// shared-store gate refuses the migration, and the open must pass that
	// refusal too. Then the commit itself, the statement the proxied
	// `bd dolt commit` runs.
	schema.SetForceAllowRemoteMigrate(false)
	provider, stderr, err = open(providerOptions{workingSetReconcile: true})
	if err != nil {
		closeProvider(provider)
		t.Fatalf("working-set reconcile open without consent = %v, want it to warn and continue past the shared-store refusal", err)
	}
	if !strings.Contains(stderr, "Working-set reconcile command: continuing on schema v73") {
		t.Errorf("the reconcile open's warning does not say it continues on v73:\n%s", stderr)
	}
	unchanged("the working-set reconcile open", before)
	maintenance, ok := provider.(MaintenanceProvider)
	if !ok {
		closeProvider(provider)
		t.Fatalf("provider %T has no RunNonTx", provider)
	}
	if err := maintenance.RunNonTx(ctx, func(ctx context.Context, conn *sql.Conn) error {
		_, err := conn.ExecContext(ctx, "CALL DOLT_COMMIT('-Am', 'commit the working set at the current schema')")
		return err
	}); err != nil {
		closeProvider(provider)
		t.Fatalf("commit through the reconcile provider: %v", err)
	}
	closeProvider(provider)
	if n := dirtyV73Scalar(t, ctx, admin, database, "SELECT COUNT(*) FROM dolt_status"); n != 0 {
		t.Fatalf("dolt_status after the commit has %d rows, want 0", n)
	}
	if n := dirtyV73Scalar(t, ctx, admin, database, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations"); n != 73 {
		t.Fatalf("main cursor after the commit = %d, want 73 (the commit migrates nothing)", n)
	}

	// 4. `bd migrate schema --force` again: the store converges.
	schema.SetForceAllowRemoteMigrate(true)
	provider, _, err = open(providerOptions{})
	closeProvider(provider)
	if err != nil {
		t.Fatalf("forced migrate after the commit = %v, want it to converge", err)
	}
	if n := dirtyV73Scalar(t, ctx, admin, database, "SELECT COALESCE(MAX(version), 0) FROM schema_migrations"); n != schema.LatestVersion() {
		t.Errorf("main cursor after the migrate = %d, want %d", n, schema.LatestVersion())
	}
	if n := dirtyV73Scalar(t, ctx, admin, database, "SELECT COALESCE(MAX(version), 0) FROM ignored_schema_migrations"); n != schema.LatestIgnoredVersion() {
		t.Errorf("ignored cursor after the migrate = %d, want %d", n, schema.LatestIgnoredVersion())
	}
	if n := dirtyV73Scalar(t, ctx, admin, database, "SELECT COUNT(*) FROM issues WHERE id = 'fx-1' AND title = 'uncommitted title'"); n != 1 {
		t.Errorf("the committed change is gone after the migrate: %d rows, want 1", n)
	}
}

// TestWorkingSetReconcileWarnsOnceItIsAttached: the reconcile open says it
// continues at the current schema only once its session is on the database.
// The warning used to come first, so an attach that failed had already
// promised to continue, and an attach that was retried said it twice.
func TestWorkingSetReconcileWarnsOnceItIsAttached(t *testing.T) {
	refusal := &schema.DirtyTablesError{Tables: []string{"issues"}}
	prev := migrateUpWithLock
	migrateUpWithLock = func(context.Context, *sql.Conn, string, ...schema.MigrateLockOption) (int, error) {
		return 0, refusal
	}
	t.Cleanup(func() { migrateUpWithLock = prev })

	use := regexp.QuoteMeta("USE `beads`")
	for _, tc := range []struct {
		name     string
		script   func(sqlmock.Sqlmock)
		warnings int
		refused  bool
	}{
		{name: "attached", warnings: 1, script: func(m sqlmock.Sqlmock) {
			m.ExpectExec(use).WillReturnResult(sqlmock.NewResult(0, 0))
		}},
		{name: "the attach fails", refused: true, script: func(m sqlmock.Sqlmock) {
			m.ExpectExec(use).WillReturnError(&mysql.MySQLError{Number: 1049, Message: "database not found"})
		}},
		{name: "the attach is retried", warnings: 1, script: func(m sqlmock.Sqlmock) {
			m.ExpectExec(use).WillReturnError(&mysql.MySQLError{Number: 1213, Message: "serialization failure"})
			m.ExpectExec(use).WillReturnResult(sqlmock.NewResult(0, 0))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockDB, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("create sql mock: %v", err)
			}
			defer mockDB.Close()
			tc.script(mock)

			p := &doltSQLProvider{db: mockDB, workingSetReconcile: true}
			var openErr error
			stderr := captureStderr(t, func() { openErr = p.initSchema(context.Background(), "beads") })

			if tc.refused != errors.Is(openErr, refusal) || !tc.refused && openErr != nil {
				t.Errorf("open = %v, want the refusal back: %v", openErr, tc.refused)
			}
			if got := strings.Count(stderr, "Committing the working set at the current schema"); got != tc.warnings {
				t.Errorf("the open said %d times that it continues, want %d:\n%s", got, tc.warnings, stderr)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Errorf("unmet SQL expectations: %v", err)
			}
		})
	}
}
