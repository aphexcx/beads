//go:build cgo

package embeddeddolt_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/steveyegge/beads/internal/storage/depid"
	"github.com/steveyegge/beads/internal/storage/embeddeddolt"
	"github.com/steveyegge/beads/internal/storage/schema"
)

// The v1.4.0 upmerge reconciliation, end to end on a real embedded database.
//
// Upstream v1.4.0 owns main 0067-0074 and ignored 0025-0031. A database this
// lineage's v1.3.1 build left records the fork's own migrations at main
// 70-73 and ignored 25-27, with upstream v1.3.1's ignored 0025/0026 behind
// them as 28/29: main MAX 73, ignored MAX 29. The fork's files now live at
// main 0075-0078 and ignored 0032-0034 (byte for byte), and upstream's
// ignored 0025/0026 are back at their own numbers. These tests rebuild that
// database from the migration files and run this build's MigrateUp over it.

// v14Fixture is one rebuilt database: the pinned connection MigrateUp runs
// on, and readers of the migration files.
type v14Fixture struct {
	conn     *sql.Conn
	exec     func(query string, args ...any)
	execFile func(rel string) []byte
	fileHash func(rel string) string
}

func openV14Fixture(t *testing.T, ctx context.Context, name string) v14Fixture {
	t.Helper()
	dataDir := filepath.Join(t.TempDir(), ".beads", "embeddeddolt")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	adminDB, adminCleanup, err := embeddeddolt.OpenSQL(ctx, dataDir, "", "")
	if err != nil {
		t.Fatalf("OpenSQL (admin): %v", err)
	}
	if _, err := adminDB.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS `"+name+"`"); err != nil {
		t.Fatalf("create database: %v", err)
	}
	if err := adminCleanup(); err != nil {
		t.Fatalf("close admin connection: %v", err)
	}
	db, cleanup, err := embeddeddolt.OpenSQL(ctx, dataDir, name, "main")
	if err != nil {
		t.Fatalf("OpenSQL: %v", err)
	}
	t.Cleanup(func() { _ = cleanup() })
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("pin connection: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	f := v14Fixture{conn: conn}
	f.exec = func(query string, args ...any) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("exec %.80q: %v", query, err)
		}
	}
	f.execFile = func(rel string) []byte {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(migrationsDir, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		if _, err := conn.ExecContext(ctx, string(data)); err != nil {
			t.Fatalf("apply %s: %v", rel, err)
		}
		return data
	}
	f.fileHash = func(rel string) string {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(migrationsDir, rel))
		if err != nil {
			t.Fatalf("read %s: %v", rel, err)
		}
		sum := sha256.Sum256(data)
		return hex.EncodeToString(sum[:])
	}
	return f
}

// The files that carry the content each fork-numbered cursor row recorded.
var (
	v14ForkMainRows = map[int]string{
		70: "0075_create_linear_label_snapshots.up.sql",
		71: "0076_linear_snapshots_dolt_ignore.up.sql",
		72: "0077_add_comment_external_ref.up.sql",
		73: "0078_create_attachments.up.sql",
	}
	v14ForkIgnoredRows = map[int]string{
		25: "ignored/0032_create_linear_issue_snapshots.up.sql",
		26: "ignored/0033_create_linear_project_snapshots.up.sql",
		27: "ignored/0034_add_wisp_comment_external_ref.up.sql",
		28: "ignored/0025_add_events_journal_actor.up.sql",
		29: "ignored/0026_dep_rekey_dedup_marker.up.sql",
	}
)

// applyForkIgnoredChain builds the clone-local chain the way the v1.3.1 fork
// build did: upstream 1-24, then the fork's three files recorded as 25-27 and
// upstream's old 25/26 recorded as 28/29 (through, the last row to record).
func applyForkIgnoredChain(t *testing.T, ctx context.Context, f v14Fixture, through int) {
	t.Helper()
	if _, err := schema.MigrateIgnoredUpTo(ctx, f.conn, 24); err != nil {
		t.Fatalf("MigrateIgnoredUpTo(24): %v", err)
	}
	for v := 25; v <= through; v++ {
		data := f.execFile(v14ForkIgnoredRows[v])
		sum := sha256.Sum256(data)
		f.exec("INSERT INTO ignored_schema_migrations (version, content_hash) VALUES (?, ?)", v, hex.EncodeToString(sum[:]))
	}
}

// openForkV73Fixture rebuilds a database exactly as the fork's v1.3.1 build
// left it: main 1-66 plus the fork's four files recorded as 70-73; the
// ignored chain through `ignoredThrough` (29 for a store that build opened,
// 27 for one an older fork build left); committed.
func openForkV73Fixture(t *testing.T, ctx context.Context, ignoredThrough int) v14Fixture {
	t.Helper()
	f := openV14Fixture(t, ctx, "forkv73")
	if _, err := schema.MigrateUpTo(ctx, f.conn, 66); err != nil {
		t.Fatalf("MigrateUpTo(66): %v", err)
	}
	for _, v := range []int{70, 71, 72, 73} {
		data := f.execFile(v14ForkMainRows[v])
		sum := sha256.Sum256(data)
		f.exec("INSERT INTO schema_migrations (version, content_hash) VALUES (?, ?)", v, hex.EncodeToString(sum[:]))
	}
	applyForkIgnoredChain(t, ctx, f, ignoredThrough)
	commitV14Fixture(t, ctx, f, "simulate the fork's v73 store")

	assertScalar(t, ctx, f.conn, "SELECT COALESCE(MAX(version),0) FROM schema_migrations", 73)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM schema_migrations WHERE version BETWEEN 67 AND 69", 0)
	assertScalar(t, ctx, f.conn, "SELECT COALESCE(MAX(version),0) FROM ignored_schema_migrations", ignoredThrough)
	return f
}

func commitV14Fixture(t *testing.T, ctx context.Context, f v14Fixture, msg string) {
	t.Helper()
	if _, err := f.conn.ExecContext(ctx, "CALL DOLT_COMMIT('-Am', ?)", msg); err != nil &&
		!strings.Contains(strings.ToLower(err.Error()), "nothing to commit") {
		t.Fatalf("commit simulated state: %v", err)
	}
}

func assertRecordedHash(t *testing.T, ctx context.Context, f v14Fixture, table string, version int, file string) {
	t.Helper()
	var recorded sql.NullString
	//nolint:gosec // test-only; table is one of the two cursor table names.
	err := f.conn.QueryRowContext(ctx,
		fmt.Sprintf("SELECT content_hash FROM %s WHERE version = %d", table, version)).Scan(&recorded)
	if err != nil {
		t.Errorf("%s row %d: reading recorded hash: %v", table, version, err)
		return
	}
	if !recorded.Valid || recorded.String != f.fileHash(file) {
		t.Errorf("%s row %d: recorded hash %v, want the hash of %s", table, version, recorded, file)
	}
}

func assertColumn(t *testing.T, ctx context.Context, f v14Fixture, table, column string, want int) {
	t.Helper()
	assertScalar(t, ctx, f.conn,
		"SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '"+table+"' AND COLUMN_NAME = '"+column+"'", want)
}

func assertTable(t *testing.T, ctx context.Context, f v14Fixture, table string, want int) {
	t.Helper()
	assertScalar(t, ctx, f.conn,
		"SELECT COUNT(*) FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = '"+table+"'", want)
}

// assertV14Reconciled is the state every reconciled database shows: both
// cursors at latest, every number carrying the content its owner ships under
// it, upstream's v1.4.0 schema actually present, the fork's schema intact,
// and the doctor's classifier in agreement.
func assertV14Reconciled(t *testing.T, ctx context.Context, f v14Fixture) {
	t.Helper()
	assertScalar(t, ctx, f.conn, "SELECT COALESCE(MAX(version),0) FROM schema_migrations", schema.LatestVersion())
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM schema_migrations", schema.LatestVersion())
	assertScalar(t, ctx, f.conn, "SELECT COALESCE(MAX(version),0) FROM ignored_schema_migrations", schema.LatestIgnoredVersion())
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM ignored_schema_migrations", schema.LatestIgnoredVersion())

	for version, file := range map[int]string{
		// Upstream's numbers carry upstream's content...
		67: "0067_add_versioned_beads_schema.up.sql",
		68: "0068_add_attribution_status.up.sql",
		69: "0069_widen_issue_versions_datetime_precision.up.sql",
		70: "0070_add_participation_generation.up.sql",
		71: "0071_add_removed_restriction.up.sql",
		72: "0072_add_epoch_minted_addresses.up.sql",
		73: "0073_add_arrival_seq.up.sql",
		74: "0074_create_id_tombstones.up.sql",
		// ...and the fork's content is recorded at its new numbers.
		75: "0075_create_linear_label_snapshots.up.sql",
		76: "0076_linear_snapshots_dolt_ignore.up.sql",
		77: "0077_add_comment_external_ref.up.sql",
		78: "0078_create_attachments.up.sql",
	} {
		assertRecordedHash(t, ctx, f, "schema_migrations", version, file)
	}
	for version, file := range map[int]string{
		25: "ignored/0025_add_events_journal_actor.up.sql",
		26: "ignored/0026_dep_rekey_dedup_marker.up.sql",
		27: "ignored/0027_add_wisps_current_revision.up.sql",
		28: "ignored/0028_add_wisps_participation_generation.up.sql",
		29: "ignored/0029_add_wisps_arrival_seq.up.sql",
		30: "ignored/0030_create_wisp_id_tombstones.up.sql",
		31: "ignored/0031_restore_preflip_events.up.sql",
		32: "ignored/0032_create_linear_issue_snapshots.up.sql",
		33: "ignored/0033_create_linear_project_snapshots.up.sql",
		34: "ignored/0034_add_wisp_comment_external_ref.up.sql",
	} {
		assertRecordedHash(t, ctx, f, "ignored_schema_migrations", version, file)
	}

	// Upstream's migrations APPLIED: without the reconciliation a MAX-based
	// cursor at 73 skips 0067-0073 and ignored 0027-0029 as already run.
	assertTable(t, ctx, f, "issue_versions", 1)                         // main 0067
	assertColumn(t, ctx, f, "issues", "participation_generation", 1)    // main 0070
	assertColumn(t, ctx, f, "issue_versions", "removed_restriction", 1) // main 0071
	assertTable(t, ctx, f, "epoch_minted_addresses", 1)                 // main 0072
	assertColumn(t, ctx, f, "issues", "arrival_seq", 1)                 // main 0073
	assertTable(t, ctx, f, "id_tombstones", 1)                          // main 0074
	assertColumn(t, ctx, f, "wisps", "current_revision", 1)             // ignored 0027
	assertColumn(t, ctx, f, "wisps", "participation_generation", 1)     // ignored 0028
	assertColumn(t, ctx, f, "wisps", "arrival_seq", 1)                  // ignored 0029
	assertTable(t, ctx, f, "wisp_id_tombstones", 1)                     // ignored 0030

	// The fork's schema survived the re-run of its guarded files.
	for _, table := range []string{"linear_label_snapshots", "attachments", "linear_issue_snapshots", "linear_project_snapshots"} {
		assertTable(t, ctx, f, table, 1)
	}
	for _, table := range []string{"comments", "wisp_comments"} {
		assertColumn(t, ctx, f, table, "external_ref", 1)
		assertColumn(t, ctx, f, table, "updated_at", 1)
	}

	report, err := schema.VerifyForkLineageState(ctx, f.conn)
	if err != nil {
		t.Fatalf("VerifyForkLineageState (post): %v", err)
	}
	if report.Status != schema.ForkLineageReconciled {
		t.Fatalf("post-migration lineage = %q (problems: %v), want %q", report.Status, report.Problems, schema.ForkLineageReconciled)
	}
}

// assertSecondPassIsANoOp runs MigrateUp again and requires that it applied
// nothing and minted no commit: a reconciled store is left alone.
func assertSecondPassIsANoOp(t *testing.T, ctx context.Context, f v14Fixture) {
	t.Helper()
	var before int
	if err := f.conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_log").Scan(&before); err != nil {
		t.Fatalf("counting commits: %v", err)
	}
	applied, err := schema.MigrateUp(ctx, f.conn)
	if err != nil {
		t.Fatalf("MigrateUp (second pass): %v", err)
	}
	if applied != 0 {
		t.Errorf("second MigrateUp applied %d migrations, want 0", applied)
	}
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dolt_log", before)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM dolt_status", 0)
}

func requireLineage(t *testing.T, ctx context.Context, f v14Fixture, want schema.ForkLineageStatus, scheme string) {
	t.Helper()
	report, err := schema.VerifyForkLineageState(ctx, f.conn)
	if err != nil {
		t.Fatalf("VerifyForkLineageState (pre): %v", err)
	}
	if report.Status != want {
		t.Fatalf("pre-migration lineage = %q (problems: %v), want %q", report.Status, report.Problems, want)
	}
	if scheme != "" && !strings.Contains(strings.Join(report.PreMergeSchemes, ","), scheme) {
		t.Fatalf("pre-migration schemes = %v, want %q among them", report.PreMergeSchemes, scheme)
	}
}

// TestV14UpmergeReconciliationEndToEnd: the fork's v73 store (ignored 29)
// reaches this build's latest in one pass, with upstream's 0067-0074 and
// ignored 0027-0031 applied for real and the fork's rows re-recorded at
// their new numbers; rows written before the pass are still there, and one
// logical dependency recorded twice converges on one row; a second pass does
// nothing.
func TestV14UpmergeReconciliationEndToEnd(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt tests")
	}
	runPopulatedV14Reconciliation(t, 29)
}

// TestV14UpmergeReconciliationOlderForkIgnoredCursor: a store an older fork
// build left with the ignored cursor at 27 (the fork's three files, before
// upstream v1.3.1's 0025/0026 were carried as 28/29) reconciles the same way,
// with the same rows in it. That store never ran the dependency re-key
// marker (the fork's old row 29), so this is the upgrade on which the
// duplicate-edge repair runs for the first time, over rows the fork's own
// tables hold beside it.
func TestV14UpmergeReconciliationOlderForkIgnoredCursor(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt tests")
	}
	runPopulatedV14Reconciliation(t, 27)
}

// runPopulatedV14Reconciliation is the populated upgrade both tests above
// run: the fork's v73 store with its clone-local cursor at ignoredThrough,
// holding the rows a working store holds, is brought to latest in one pass.
func runPopulatedV14Reconciliation(t *testing.T, ignoredThrough int) {
	t.Helper()
	ctx := context.Background()
	f := openForkV73Fixture(t, ctx, ignoredThrough)

	// Data the fork build wrote: an issue with a comment that carries the
	// fork's own columns, an attachment row, a wisp with a comment.
	f.exec(`INSERT INTO issues (id, title, description, design, acceptance_criteria, notes, status, priority, issue_type)
		VALUES ('fx-1', 'kept', '', '', '', '', 'open', 2, 'task')`)
	// One logical dependency recorded twice, once as an issue reference and
	// once as an external reference, both under ids the old random scheme
	// minted (legal: the unique keys are per typed column). The pass re-runs
	// upstream's dependency re-key marker, which must merge the pair onto the
	// one deterministic id instead of aborting on it.
	seedIssue(t, ctx, f.conn, "fx-2")
	seedDependency(t, ctx, f.conn, "fork-issue-edge", "fx-1", strptr("fx-2"), nil, nil)
	seedDependency(t, ctx, f.conn, "fork-external-edge", "fx-1", nil, nil, strptr("fx-2"))
	f.exec(`INSERT INTO comments (id, issue_id, author, text, external_ref, created_at, updated_at)
		VALUES ('c-1', 'fx-1', 'a', 'kept comment', 'ext-1', '2026-01-02 03:04:05', '2026-01-02 03:04:05')`)
	f.exec(`INSERT INTO wisps (id, title, description, design, acceptance_criteria, notes, status, priority, issue_type)
		VALUES ('fx-wisp-1', 'kept wisp', '', '', '', '', 'open', 2, 'task')`)
	f.exec(`INSERT INTO wisp_comments (id, issue_id, author, text, external_ref, created_at, updated_at)
		VALUES ('wc-1', 'fx-wisp-1', 'a', 'kept wisp comment', 'ext-w', '2026-01-02 03:04:05', '2026-01-02 03:04:05')`)
	// Rows in the fork's own tables: the pass re-runs the files that created
	// them, and must leave what they hold alone.
	f.exec(`INSERT INTO linear_label_snapshots (issue_id, label_id, label_name, synced_at) VALUES ('fx-1', 'label-keep', 'kept label', NOW())`)
	f.exec(`INSERT INTO linear_project_snapshots (issue_id, project_id, name, synced_at) VALUES ('fx-1', 'project-keep', 'kept project', NOW())`)
	f.exec(`INSERT INTO attachments (id, issue_id, external_ref, filename, url) VALUES ('att-1', 'fx-1', 'ext-att', 'kept.txt', 'https://example.invalid/kept.txt')`)
	commitV14Fixture(t, ctx, f, "data written by the fork's v73 build")

	requireLineage(t, ctx, f, schema.ForkLineagePreMerge, "v1.4.0 upmerge")

	if _, err := schema.MigrateUp(ctx, f.conn); err != nil {
		t.Fatalf("MigrateUp: %v", err)
	}
	assertV14Reconciled(t, ctx, f)

	// The rows are the rows: same text, same external_ref, and the comment's
	// updated_at was not restamped by the re-run of the fork's 0077.
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM issues WHERE id = 'fx-1' AND title = 'kept' AND status = 'open'", 1)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM comments WHERE id = 'c-1' AND text = 'kept comment' AND external_ref = 'ext-1' AND updated_at = '2026-01-02 03:04:05'", 1)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM wisps WHERE id = 'fx-wisp-1' AND title = 'kept wisp'", 1)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM wisp_comments WHERE id = 'wc-1' AND text = 'kept wisp comment' AND external_ref = 'ext-w'", 1)

	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM linear_label_snapshots WHERE issue_id = 'fx-1' AND label_id = 'label-keep' AND label_name = 'kept label'", 1)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM linear_project_snapshots WHERE issue_id = 'fx-1' AND project_id = 'project-keep' AND name = 'kept project'", 1)
	assertScalar(t, ctx, f.conn, "SELECT COUNT(*) FROM attachments WHERE id = 'att-1' AND issue_id = 'fx-1' AND filename = 'kept.txt'", 1)

	// The duplicate edge converged: one row, on the deterministic id, in the
	// typed column that wins (the issue reference), and the marker whose
	// pending state forced the repair is recorded.
	wantDeps := []depRow{{id: depid.New("fx-1", "fx-2"), issueID: "fx-1", dependsOnIssueID: "fx-2"}}
	if got := readDeps(t, ctx, f.conn); !slices.Equal(got, wantDeps) {
		t.Errorf("dependencies after the upgrade from ignored %d = %v, want %v", ignoredThrough, got, wantDeps)
	}
	if !ignoredVersionRecorded(t, ctx, f.conn, depRekeyMarkerVersion) {
		t.Errorf("dependency re-key marker (ignored %d) not recorded after the upgrade from ignored %d", depRekeyMarkerVersion, ignoredThrough)
	}

	assertSecondPassIsANoOp(t, ctx, f)
}

// TestV14UpmergeReconcilesTheIgnoredChainOfACloneThatPulledAMigratedMain: the
// main chain replicates, the ignored chain does not. A clone that pulls a
// main chain another clone already migrated arrives with main rows 1-78 (no
// main fingerprint, nothing pending on main) and its own clone-local chain
// still in the fork's numbering, its wisps table without upstream's columns.
// The ignored chain is fingerprinted on its own and reconciled alone.
func TestV14UpmergeReconcilesTheIgnoredChainOfACloneThatPulledAMigratedMain(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt tests")
	}
	ctx := context.Background()
	f := openV14Fixture(t, ctx, "pulledmain")
	// The main chain as the migrating clone pushed it, then this clone's own
	// ignored chain in the fork's numbering.
	if _, err := schema.MigrateUpTo(ctx, f.conn, schema.LatestVersion()); err != nil {
		t.Fatalf("MigrateUpTo(latest): %v", err)
	}
	applyForkIgnoredChain(t, ctx, f, 29)
	// A pull replicates rows and tracked schema, never DDL on a clone-local
	// table: what the migrating clone's main 0067/0070/0073 did to ITS wisps
	// table did not happen to this one. Running the main chain here did it
	// (the legacy wisps table exists by then), so take it back out.
	for _, index := range []string{"uk_wisps_arrival_seq"} {
		var n int
		if err := f.conn.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM INFORMATION_SCHEMA.STATISTICS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'wisps' AND INDEX_NAME = ?", index).Scan(&n); err != nil {
			t.Fatalf("probing index %s: %v", index, err)
		}
		if n > 0 {
			f.exec("ALTER TABLE wisps DROP INDEX " + index)
		}
	}
	for _, column := range []string{"current_revision", "participation_generation", "arrival_seq"} {
		var n int
		if err := f.conn.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'wisps' AND COLUMN_NAME = ?", column).Scan(&n); err != nil {
			t.Fatalf("probing column %s: %v", column, err)
		}
		if n > 0 {
			f.exec("ALTER TABLE wisps DROP COLUMN " + column)
		}
	}
	f.exec("DROP TABLE IF EXISTS wisp_id_tombstones")
	commitV14Fixture(t, ctx, f, "simulate a clone that pulled a migrated main chain")

	assertScalar(t, ctx, f.conn, "SELECT COALESCE(MAX(version),0) FROM schema_migrations", schema.LatestVersion())
	assertScalar(t, ctx, f.conn, "SELECT COALESCE(MAX(version),0) FROM ignored_schema_migrations", 29)
	assertColumn(t, ctx, f, "wisps", "current_revision", 0)
	requireLineage(t, ctx, f, schema.ForkLineagePreMerge, "v1.4.0 upmerge")

	if _, err := schema.MigrateUp(ctx, f.conn); err != nil {
		t.Fatalf("MigrateUp: %v", err)
	}
	assertV14Reconciled(t, ctx, f)
	assertSecondPassIsANoOp(t, ctx, f)
}

// TestV14UpmergeLeavesAnUpstreamLineageStoreAlone: a store upstream v1.4.0
// itself wrote (main 1-74, ignored 1-31) shows neither fingerprint; this
// build only adds the fork's files above upstream's range.
func TestV14UpmergeLeavesAnUpstreamLineageStoreAlone(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt tests")
	}
	ctx := context.Background()
	f := openV14Fixture(t, ctx, "upstream14")
	if _, err := schema.MigrateUpTo(ctx, f.conn, 74); err != nil {
		t.Fatalf("MigrateUpTo(74): %v", err)
	}
	if _, err := schema.MigrateIgnoredUpTo(ctx, f.conn, 31); err != nil {
		t.Fatalf("MigrateIgnoredUpTo(31): %v", err)
	}
	commitV14Fixture(t, ctx, f, "simulate a store upstream v1.4.0 wrote")
	requireLineage(t, ctx, f, schema.ForkLineageNotApplicable, "")

	before := map[int]string{}
	rows, err := f.conn.QueryContext(ctx, "SELECT version, COALESCE(content_hash, '') FROM schema_migrations")
	if err != nil {
		t.Fatalf("reading the cursor: %v", err)
	}
	for rows.Next() {
		var v int
		var h string
		if err := rows.Scan(&v, &h); err != nil {
			t.Fatal(err)
		}
		before[v] = h
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := schema.MigrateUp(ctx, f.conn); err != nil {
		t.Fatalf("MigrateUp: %v", err)
	}
	// No upstream row was rewritten: every one keeps the hash it had.
	for v, h := range before {
		var got string
		if err := f.conn.QueryRowContext(ctx, "SELECT COALESCE(content_hash, '') FROM schema_migrations WHERE version = ?", v).Scan(&got); err != nil {
			t.Fatalf("row %d: %v", v, err)
		}
		if got != h {
			t.Errorf("upstream row %d was rewritten: hash %s, was %s", v, got, h)
		}
	}
	assertV14Reconciled(t, ctx, f)
	assertSecondPassIsANoOp(t, ctx, f)
}
