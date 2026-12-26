package schema

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"testing"

	sqlmock "github.com/DATA-DOG/go-sqlmock"
)

// forkFileHash returns the SHA-256 hex of a renumbered fork migration file as
// embedded in this binary — the hash a pre-merge fork binary recorded, since
// the renumbering kept the content byte-identical.
func forkFileHash(t *testing.T, src migrationSource, name string) string {
	t.Helper()
	data, err := src.files.ReadFile(src.dir + "/" + name)
	if err != nil {
		t.Fatalf("reading embedded %s: %v", name, err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func expectCursorRowProbe(mock sqlmock.Sqlmock, table string, version, count int) {
	mock.ExpectQuery(`SELECT COUNT\(\*\) FROM ` + table + ` WHERE version = \?`).
		WithArgs(version).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(count))
}

func expectMaxVersion(mock sqlmock.Sqlmock, table string, version int) {
	mock.ExpectQuery(`SELECT COALESCE\(MAX\(version\), 0\) FROM ` + table).
		WillReturnRows(sqlmock.NewRows([]string{"version"}).AddRow(version))
}

func expectTableProbe(mock sqlmock.Sqlmock, table string, exists bool) {
	count := 0
	if exists {
		count = 1
	}
	mock.ExpectQuery(`SELECT COUNT\(\*\) FROM INFORMATION_SCHEMA\.TABLES`).
		WithArgs(table).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(count))
}

// expectColumnProbe mocks one columnExists call on a table that is present:
// the current-database read, the SHOW TABLES listing (holding table), and
// SHOW COLUMNS of that one table, which lists column only when exists.
func expectColumnProbe(mock sqlmock.Sqlmock, table, column string, exists bool) {
	expectColumnProbeDatabase(mock)
	expectShowTable(mock, table, true)
	fields := []string{"zz_other_column"}
	if exists {
		fields = append(fields, column)
	}
	mock.ExpectQuery("^SHOW COLUMNS FROM `" + table + "`$").WillReturnRows(showColumnsRows(fields...))
}

// expectColumnProbeNoTable mocks one columnExists call on a table that is
// absent: the listing lacks it, so no SHOW COLUMNS follows.
func expectColumnProbeNoTable(mock sqlmock.Sqlmock, table string) {
	expectColumnProbeDatabase(mock)
	// The listing carries a lookalike that only starts with table's name, so a
	// probe that took any row, or a prefix, as presence fails.
	mock.ExpectQuery("^SHOW TABLES$").
		WillReturnRows(sqlmock.NewRows([]string{"Tables_in_testdb"}).AddRow(table + "_other"))
}

// expectColumnProbeDatabase mocks columnExists's first read, the session's
// current database.
func expectColumnProbeDatabase(mock sqlmock.Sqlmock) {
	mock.ExpectQuery(`^SELECT DATABASE\(\)$`).
		WillReturnRows(sqlmock.NewRows([]string{"DATABASE()"}).AddRow("testdb"))
}

func expectHasContentHashColumn(mock sqlmock.Sqlmock, table string, has bool) {
	// hasContentHashColumn probes with SHOW COLUMNS ... LIKE (upstream perf
	// change: Dolt does not push the INFORMATION_SCHEMA.COLUMNS predicate
	// down) and reads the Field column of the result.
	rows := sqlmock.NewRows([]string{"Field", "Type", "Null", "Key", "Default", "Extra"})
	if has {
		rows.AddRow("content_hash", "char(64)", "YES", "", nil, "")
	}
	mock.ExpectQuery(`SHOW COLUMNS FROM ` + table + ` LIKE 'content_hash'`).
		WillReturnRows(rows)
}

func expectRecordedHash(mock sqlmock.Sqlmock, table string, version int, hash any) {
	mock.ExpectQuery(`SELECT content_hash FROM ` + table + ` WHERE version = \?`).
		WithArgs(version).
		WillReturnRows(sqlmock.NewRows([]string{"content_hash"}).AddRow(hash))
}

// applyPlanned composes one chain's plan and apply halves, so the chain-level
// tests below keep exercising verify+DELETE as one unit. Production never
// applies a single chain: MigrateUp runs planForkLineageRewrites over every
// chain first and applies only when all of them verified.
func applyPlanned(ctx context.Context, db DBConn, plan func(context.Context, DBConn) (*cursorRewrite, error)) (bool, error) {
	rewrite, err := plan(ctx, db)
	if err != nil || rewrite == nil {
		return false, err
	}
	return applyForkLineageRewrites(ctx, db, []cursorRewrite{*rewrite})
}

func reconcileForkMainCursor(ctx context.Context, db DBConn) (bool, error) {
	return applyPlanned(ctx, db, planForkMainCursor)
}

func reconcileForkIgnoredCursor(ctx context.Context, db DBConn) (bool, error) {
	return applyPlanned(ctx, db, planForkIgnoredCursor)
}

// expectCursorRewrite queues one chain's rewrite as applyForkLineageRewrites
// issues it on its own: the DELETE inside the one transaction (gf-c7n 2h).
func expectCursorRewrite(mock sqlmock.Sqlmock, table string, lo, hi int) {
	expectCursorRewrites(mock, cursorRewrite{table: table, lo: lo, hi: hi})
}

// expectCursorRewrites queues the rewrites of every planned chain as one
// transaction: START TRANSACTION, each chain's DELETE in apply order, COMMIT.
func expectCursorRewrites(mock sqlmock.Sqlmock, rewrites ...cursorRewrite) {
	mock.ExpectExec(`^START TRANSACTION$`).WillReturnResult(sqlmock.NewResult(0, 0))
	for _, r := range rewrites {
		expectCursorDelete(mock, r.table, r.lo, r.hi)
	}
	mock.ExpectExec(`^COMMIT$`).WillReturnResult(sqlmock.NewResult(0, 0))
}

// expectForkMainVerification queues the happy-path probe sequence for
// reconcileForkMainCursor up to (not including) the DELETE.
func expectForkMainVerification(t *testing.T, mock sqlmock.Sqlmock) {
	t.Helper()
	expectCursorRowProbe(mock, "schema_migrations", 54, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", false)
	expectCursorRowProbe(mock, "schema_migrations", 55, 0)
	expectMaxVersion(mock, "schema_migrations", 54)
	expectTableProbe(mock, "linear_label_snapshots", true)
	expectColumnProbe(mock, "comments", "external_ref", true)
	expectColumnProbe(mock, "comments", "updated_at", true)
	expectTableProbe(mock, "attachments", true)
	expectHasContentHashColumn(mock, "schema_migrations", true)
	for _, v := range []int{51, 52, 53, 54} {
		expectRecordedHash(mock, "schema_migrations", v, forkFileHash(t, mainSource, forkRenumberedMainFiles[v]))
	}
	// Pre-squash drift repair probes: all six gt-role columns present, so no
	// ALTER and no repair commit.
	for _, col := range forkIssueDriftColumns {
		expectColumnProbe(mock, "issues", col.name, true)
	}
}

func TestReconcileForkMainCursor_HappyPath_DeletesForkRows(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectForkMainVerification(t, mock)
	expectCursorRewrite(mock, "schema_migrations", 51, 54)

	changed, err := reconcileForkMainCursor(context.Background(), db)
	if err != nil {
		t.Fatalf("reconcileForkMainCursor: %v", err)
	}
	if !changed {
		t.Fatal("changed = false, want true for a pre-merge fork cursor")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestReconcileForkMainCursor_NoRow54_NoOp(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "schema_migrations", 54, 0)
	// No further queries: absence of the fingerprint ends the check.

	changed, err := reconcileForkMainCursor(context.Background(), db)
	if err != nil {
		t.Fatalf("reconcileForkMainCursor: %v", err)
	}
	if changed {
		t.Fatal("changed = true, want false without the row-54 fingerprint")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestReconcileForkMainCursor_MissingCursorTable_NoOp(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	mock.ExpectQuery(`SELECT COUNT\(\*\) FROM schema_migrations WHERE version = \?`).
		WithArgs(54).
		WillReturnError(&mockMySQLTableNotExistErr{})

	changed, err := reconcileForkMainCursor(context.Background(), db)
	if err != nil {
		t.Fatalf("reconcileForkMainCursor: %v", err)
	}
	if changed {
		t.Fatal("changed = true, want false on a fresh database without cursor tables")
	}
}

func TestReconcileForkMainCursor_MaxBeyond54_Errors(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "schema_migrations", 54, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", false)
	expectCursorRowProbe(mock, "schema_migrations", 55, 0)
	expectMaxVersion(mock, "schema_migrations", 73)

	_, err = reconcileForkMainCursor(context.Background(), db)
	if err == nil || !strings.Contains(err.Error(), "refusing to rewrite") {
		t.Fatalf("err = %v, want refusal when row 54 coexists with MAX(version)=73", err)
	}
}

// TestReconcileForkMainCursor_UpstreamLeaseRow54_Skips: since the
// upstream-20260710 merge, upstream also owns migration 0054
// (add_lease_columns). A database whose row 54 came from upstream's chain
// (issues.lease_expires_at present) is NOT pre-merge fork lineage and the
// reconciler must no-op instead of tripping its refuse-to-rewrite guard.
func TestReconcileForkMainCursor_UpstreamLeaseRow54_Skips(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "schema_migrations", 54, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", true)

	changed, err := reconcileForkMainCursor(context.Background(), db)
	if err != nil {
		t.Fatalf("reconcileForkMainCursor: %v", err)
	}
	if changed {
		t.Fatal("changed = true, want false (upstream lease lineage, nothing to rewrite)")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestReconcileForkMainCursor_MissingForkArtifact_Errors(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "schema_migrations", 54, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", false)
	expectCursorRowProbe(mock, "schema_migrations", 55, 0)
	expectMaxVersion(mock, "schema_migrations", 54)
	expectTableProbe(mock, "linear_label_snapshots", false) // fork DDL missing

	_, err = reconcileForkMainCursor(context.Background(), db)
	if err == nil || !strings.Contains(err.Error(), "linear_label_snapshots") {
		t.Fatalf("err = %v, want refusal naming the missing fork artifact", err)
	}
}

func TestReconcileForkMainCursor_HashMismatch_Errors(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "schema_migrations", 54, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", false)
	expectCursorRowProbe(mock, "schema_migrations", 55, 0)
	expectMaxVersion(mock, "schema_migrations", 54)
	expectTableProbe(mock, "linear_label_snapshots", true)
	expectColumnProbe(mock, "comments", "external_ref", true)
	expectColumnProbe(mock, "comments", "updated_at", true)
	expectTableProbe(mock, "attachments", true)
	expectHasContentHashColumn(mock, "schema_migrations", true)
	expectRecordedHash(mock, "schema_migrations", 51, strings.Repeat("ab", 32))

	_, err = reconcileForkMainCursor(context.Background(), db)
	if err == nil || !strings.Contains(err.Error(), "does not match fork migration") {
		t.Fatalf("err = %v, want refusal on a content hash this binary has never seen", err)
	}
}

func TestReconcileForkMainCursor_NullHashes_FallBackToProbes(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "schema_migrations", 54, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", false)
	expectCursorRowProbe(mock, "schema_migrations", 55, 0)
	expectMaxVersion(mock, "schema_migrations", 54)
	expectTableProbe(mock, "linear_label_snapshots", true)
	expectColumnProbe(mock, "comments", "external_ref", true)
	expectColumnProbe(mock, "comments", "updated_at", true)
	expectTableProbe(mock, "attachments", true)
	expectHasContentHashColumn(mock, "schema_migrations", true)
	for _, v := range []int{51, 52, 53, 54} {
		expectRecordedHash(mock, "schema_migrations", v, nil) // pre-hash-column rows
	}
	for _, col := range forkIssueDriftColumns {
		expectColumnProbe(mock, "issues", col.name, true)
	}
	expectCursorRewrite(mock, "schema_migrations", 51, 54)

	changed, err := reconcileForkMainCursor(context.Background(), db)
	if err != nil {
		t.Fatalf("reconcileForkMainCursor: %v", err)
	}
	if !changed {
		t.Fatal("changed = false, want true when NULL hashes fall back to schema probes")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// TestReconcileForkMainCursor_PreSquashDrift_RepairsAndCommits covers the
// ace/beads_witness shape: issues lacks the six gt-role columns (pre-squash
// lineage), so the reconciliation adds them and commits the repair before
// rewriting the cursor.
func TestReconcileForkMainCursor_PreSquashDrift_RepairsAndCommits(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "schema_migrations", 54, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", false)
	expectCursorRowProbe(mock, "schema_migrations", 55, 0)
	expectMaxVersion(mock, "schema_migrations", 54)
	expectTableProbe(mock, "linear_label_snapshots", true)
	expectColumnProbe(mock, "comments", "external_ref", true)
	expectColumnProbe(mock, "comments", "updated_at", true)
	expectTableProbe(mock, "attachments", true)
	expectHasContentHashColumn(mock, "schema_migrations", true)
	for _, v := range []int{51, 52, 53, 54} {
		expectRecordedHash(mock, "schema_migrations", v, forkFileHash(t, mainSource, forkRenumberedMainFiles[v]))
	}
	for i, col := range forkIssueDriftColumns {
		expectColumnProbe(mock, "issues", col.name, false)
		if i == 0 {
			// Clean working set (no dirty issues, nothing staged), so the
			// repair may proceed.
			mock.ExpectQuery(`SELECT COUNT\(\*\) FROM dolt_status WHERE table_name = 'issues' OR staged = true`).
				WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(0))
		}
		mock.ExpectExec(`ALTER TABLE issues ADD COLUMN ` + col.name).
			WillReturnResult(sqlmock.NewResult(0, 0))
	}
	mock.ExpectExec(`CALL DOLT_ADD\('issues'\)`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`CALL DOLT_COMMIT\('-m', 'schema: repair pre-squash issues column drift \(bd-dn6\)'\)`).
		WillReturnResult(sqlmock.NewResult(0, 0))
	expectCursorRewrite(mock, "schema_migrations", 51, 54)

	changed, err := reconcileForkMainCursor(context.Background(), db)
	if err != nil {
		t.Fatalf("reconcileForkMainCursor: %v", err)
	}
	if !changed {
		t.Fatal("changed = false, want true")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// TestReconcileForkMainCursor_DriftWithDirtyIssues_Errors: a drifted issues
// table with uncommitted changes must refuse the repair rather than sweep
// user writes into the repair commit.
func TestReconcileForkMainCursor_DriftWithDirtyIssues_Errors(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "schema_migrations", 54, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", false)
	expectCursorRowProbe(mock, "schema_migrations", 55, 0)
	expectMaxVersion(mock, "schema_migrations", 54)
	expectTableProbe(mock, "linear_label_snapshots", true)
	expectColumnProbe(mock, "comments", "external_ref", true)
	expectColumnProbe(mock, "comments", "updated_at", true)
	expectTableProbe(mock, "attachments", true)
	expectHasContentHashColumn(mock, "schema_migrations", true)
	for _, v := range []int{51, 52, 53, 54} {
		expectRecordedHash(mock, "schema_migrations", v, forkFileHash(t, mainSource, forkRenumberedMainFiles[v]))
	}
	expectColumnProbe(mock, "issues", forkIssueDriftColumns[0].name, false)
	mock.ExpectQuery(`SELECT COUNT\(\*\) FROM dolt_status WHERE table_name = 'issues' OR staged = true`).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))

	_, err = reconcileForkMainCursor(context.Background(), db)
	if err == nil || !strings.Contains(err.Error(), "uncommitted or staged changes") {
		t.Fatalf("err = %v, want refusal on dirty/staged working set", err)
	}
}

// TestVerifyForkLineageState_MixedCursor_Inconsistent: a fingerprint row
// coexisting with an unexpected MAX is a state the reconciler refuses, so the
// doctor must report it as inconsistent, not "will reconcile on next write".
func TestVerifyForkLineageState_MixedCursor_Inconsistent(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	// currentVersion for both chains (be-bv7x existence probe, then MAX; gh
	// 5033 corroborates a non-zero ignored cursor against its sentinels), then
	// the recorded ignored MAX the reconciler itself compares against.
	expectCursorProbe(mock, "schema_migrations", true)
	expectMaxVersion(mock, "schema_migrations", 73)
	expectCursorProbe(mock, "ignored_schema_migrations", true)
	expectMaxVersion(mock, "ignored_schema_migrations", 11)
	expectIgnoredSentinelProbes(mock, true)
	expectMaxVersion(mock, "ignored_schema_migrations", 11)
	expectCursorRowProbe(mock, "schema_migrations", 54, 1) // row 54 despite MAX=73
	expectCursorRowProbe(mock, "ignored_schema_migrations", 11, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", false)
	expectCursorRowProbe(mock, "schema_migrations", 55, 0)

	expectCursorRowProbe(mock, "schema_migrations", 73, 0)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 0)
	expectNoV14UpmergeFingerprints(mock)

	report, err := VerifyForkLineageState(context.Background(), db)
	if err != nil {
		t.Fatalf("VerifyForkLineageState: %v", err)
	}
	if report.Status != ForkLineageInconsistent {
		t.Fatalf("Status = %q, want %q (row 54 with MAX=73 is unreconcilable)", report.Status, ForkLineageInconsistent)
	}
	if len(report.Problems) == 0 {
		t.Fatal("Problems is empty, want the mixed-cursor description")
	}
}

func TestReconcileForkIgnoredCursor_HappyPath_DeletesForkRows(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "ignored_schema_migrations", 11, 1)
	// The recorded MAX, read raw (cursorMaxVersion): a pre-merge ignored
	// chain predates every gh 5033 sentinel column, so the reality check's
	// healed reading would be 0 here and must not be what the fingerprint
	// precondition compares against (gp-w0nu).
	expectMaxVersion(mock, "ignored_schema_migrations", 11)
	expectTableProbe(mock, "linear_issue_snapshots", true)
	expectTableProbe(mock, "linear_project_snapshots", true)
	expectHasContentHashColumn(mock, "ignored_schema_migrations", true)
	for _, v := range []int{10, 11} {
		expectRecordedHash(mock, "ignored_schema_migrations", v, forkFileHash(t, ignoredSource, forkRenumberedIgnoredFiles[v]))
	}
	expectCursorRewrite(mock, "ignored_schema_migrations", 10, 11)

	changed, err := reconcileForkIgnoredCursor(context.Background(), db)
	if err != nil {
		t.Fatalf("reconcileForkIgnoredCursor: %v", err)
	}
	if !changed {
		t.Fatal("changed = false, want true for a pre-merge fork ignored cursor")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestReconcileForkIgnoredCursor_NoRow11_NoOp(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "ignored_schema_migrations", 11, 0)

	changed, err := reconcileForkIgnoredCursor(context.Background(), db)
	if err != nil {
		t.Fatalf("reconcileForkIgnoredCursor: %v", err)
	}
	if changed {
		t.Fatal("changed = true, want false without the row-11 fingerprint")
	}
}

// TestForkRenumberedFilesExist pins the renumbered filenames against the
// embedded FS: if someone renumbers again without updating the reconciliation
// maps, this fails at test time instead of at reconcile time on a prod DB.
func TestForkRenumberedFilesExist(t *testing.T) {
	for _, tc := range []struct {
		name  string
		src   migrationSource
		files map[int]string
	}{
		{"forkRenumberedMainFiles", mainSource, forkRenumberedMainFiles},
		{"forkRenumberedIgnoredFiles", ignoredSource, forkRenumberedIgnoredFiles},
		{"upmergeMainFiles", mainSource, upmergeMainFiles},
		{"upmergeRenumberedIgnoredFiles", ignoredSource, upmergeRenumberedIgnoredFiles},
		{"v14UpmergeIgnoredFiles", ignoredSource, v14UpmergeIgnoredFiles},
	} {
		if len(tc.files) == 0 {
			t.Errorf("%s is empty", tc.name)
		}
		for v, name := range tc.files {
			if _, err := tc.src.files.ReadFile(tc.src.dir + "/" + name); err != nil {
				t.Errorf("%s: fork cursor row %d maps to %s, which is not embedded: %v", tc.name, v, name, err)
			}
		}
	}
}

// TestForkRenumberedFilesSitAboveUpstreamsRange pins what the v1.4.0 upmerge
// renumbering is for: every file a fork cursor row maps to carries a number
// above upstream's own range in its chain, except the two ignored files that
// ARE upstream's (rows 28/29 of a fork-numbered cursor recorded upstream
// v1.3.1's ignored 0025/0026, which are back at those numbers).
func TestForkRenumberedFilesSitAboveUpstreamsRange(t *testing.T) {
	for _, tc := range []struct {
		name     string
		files    map[int]string
		min, max int
		upstream map[int]int // cursor row -> upstream's own number for the file
	}{
		{"forkRenumberedMainFiles", forkRenumberedMainFiles, 75, 78, nil},
		{"upmergeMainFiles", upmergeMainFiles, 75, 78, nil},
		{"forkRenumberedIgnoredFiles", forkRenumberedIgnoredFiles, 32, 34, nil},
		{"upmergeRenumberedIgnoredFiles", upmergeRenumberedIgnoredFiles, 32, 34, nil},
		{"v14UpmergeIgnoredFiles", v14UpmergeIgnoredFiles, 32, 34, map[int]int{28: 25, 29: 26}},
	} {
		for row, name := range tc.files {
			version, err := parseVersion(name)
			if err != nil {
				t.Errorf("%s[%d] = %q: %v", tc.name, row, name, err)
				continue
			}
			if want, ok := tc.upstream[row]; ok {
				if version != want {
					t.Errorf("%s[%d] = %q, want upstream's own number %04d", tc.name, row, name, want)
				}
				continue
			}
			if version < tc.min || version > tc.max {
				t.Errorf("%s[%d] = %q, want a fork file numbered %04d-%04d", tc.name, row, name, tc.min, tc.max)
			}
		}
	}
}

// forkIgnoredRenumberedMin is the first ignored-chain number the fork's own
// files occupy since the v1.4.0 upmerge (0032-0034); the main chain's twin,
// forkMainRenumberedMin, lives beside the classifier.
const forkIgnoredRenumberedMin = 32

// latestVersionBelow returns the highest version in src below limit: the top
// of upstream's series when limit is the first number the fork's own files
// occupy. Upstream's tests that pin "the slot this migration claims is the
// latest" use it on this lineage, where the fork's files sit above that slot.
func latestVersionBelow(src migrationSource, limit int) int {
	latest := 0
	for _, mf := range src.list() {
		if mf.version < limit && mf.version > latest {
			latest = mf.version
		}
	}
	return latest
}

// TestForkFilesAreTheOnlyOnesAboveUpstreamsSeries pins the boundary
// latestVersionBelow relies on: every main file from forkMainRenumberedMin up
// and every ignored file from forkIgnoredRenumberedMin up is one of the
// fork's own (named by the reconciler's maps), and none of the fork's files
// sits below it.
func TestForkFilesAreTheOnlyOnesAboveUpstreamsSeries(t *testing.T) {
	for _, tc := range []struct {
		name  string
		src   migrationSource
		min   int
		files map[int]string
	}{
		{"main", mainSource, forkMainRenumberedMin, upmergeMainFiles},
		{"ignored", ignoredSource, forkIgnoredRenumberedMin, upmergeRenumberedIgnoredFiles},
	} {
		own := map[string]bool{}
		for _, name := range tc.files {
			own[name] = true
		}
		above := 0
		for _, mf := range tc.src.list() {
			if mf.version >= tc.min {
				above++
				if !own[mf.name] {
					t.Errorf("%s: %s sits in the fork's range (from %04d) but is not one of the fork's files", tc.name, mf.name, tc.min)
				}
			} else if own[mf.name] {
				t.Errorf("%s: the fork's %s sits below %04d, inside upstream's range", tc.name, mf.name, tc.min)
			}
		}
		if above != len(own) {
			t.Errorf("%s: %d files from %04d up, want the fork's %d", tc.name, above, tc.min, len(own))
		}
	}
}

// TestNoDuplicateMigrationVersions asserts the merged migration set has no
// version collisions in either chain — the panic this merge's renumbering
// exists to avoid. list() panics on duplicates, so surviving these calls IS
// the assertion.
func TestNoDuplicateMigrationVersions(t *testing.T) {
	if got := len(mainSource.list()); got == 0 {
		t.Fatal("main migration list is empty")
	}
	if got := len(ignoredSource.list()); got == 0 {
		t.Fatal("ignored migration list is empty")
	}
	if want, got := 78, LatestVersion(); got != want {
		t.Errorf("LatestVersion() = %d, want %d (upstream's tail 0074 + the fork's 0075-0078)", got, want)
	}
	if want, got := 34, LatestIgnoredVersion(); got != want {
		t.Errorf("LatestIgnoredVersion() = %d, want %d (upstream's ignored tail 0031 + the fork's 0032-0034)", got, want)
	}
}

// mockMySQLTableNotExistErr mimics the driver error dberrors.IsTableNotExist
// recognizes for a missing table.
type mockMySQLTableNotExistErr struct{}

func (e *mockMySQLTableNotExistErr) Error() string {
	return "Error 1146 (42S02): table not found: schema_migrations"
}

// TestReconcileForkMainCursor_PostUpmergeLeaselessShape_NoOp pins the hw-augjs
// regression: after the 2026-08 upmerge applies upstream 0055, every fork
// store shows row 54 with NO issues.lease_expires_at (0055 dropped it) and
// MAX(version)=73. The lease-column disambiguation alone misread that as a
// pre-merge fork fingerprint and refused — permanently, on every open with any
// pending work (hw's ignored chain was wedged at 11 by exactly this). Row 55
// is the surviving upstream-lineage evidence and must end the check quietly.
func TestReconcileForkMainCursor_PostUpmergeLeaselessShape_NoOp(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "schema_migrations", 54, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", false)
	expectCursorRowProbe(mock, "schema_migrations", 55, 1)
	// No further expectations: row 55 proves upstream lineage; nothing may be
	// verified, rewritten, or refused.

	changed, err := reconcileForkMainCursor(context.Background(), db)
	if err != nil {
		t.Fatalf("reconcileForkMainCursor: %v (must not refuse the post-upmerge shape)", err)
	}
	if changed {
		t.Fatal("changed = true, want false for a post-upmerge upstream-lineage cursor")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// expectUpmergeMainVerification queues the pre-upmerge main chain's read-only
// verification (row 73 without 56, recorded MAX 73, the fork DDL, the hashes).
func expectUpmergeMainVerification(t *testing.T, mock sqlmock.Sqlmock) {
	t.Helper()
	expectCursorRowProbe(mock, "schema_migrations", 73, 1)
	expectCursorRowProbe(mock, "schema_migrations", 56, 0)
	expectMaxVersion(mock, "schema_migrations", 73)
	expectTableProbe(mock, "linear_label_snapshots", true)
	expectColumnProbe(mock, "comments", "external_ref", true)
	expectColumnProbe(mock, "comments", "updated_at", true)
	expectTableProbe(mock, "attachments", true)
	expectHasContentHashColumn(mock, "schema_migrations", true)
	for _, v := range []int{70, 71, 72, 73} {
		expectRecordedHash(mock, "schema_migrations", v, forkFileHash(t, mainSource, upmergeMainFiles[v]))
	}
}

// TestPlanUpmergeMainCursor_AcceptsPriorContentHashOf0072 pins the gf-4c9
// row-1 lineage event: every store that migrated through the fork lineage
// before 2026-10-12 recorded row 72 against the pre-guard bytes of the fork's
// add_comment_external_ref file (numbered 0072 until the v1.4.0 upmerge moved
// it to 0077). The in-place guard edit changed the embedded file's hash; the
// reconciler must still read such a row as this binary's own lineage
// (migrationPriorContentHashes) rather than refuse the rewrite as "content
// unknown to this binary".
func TestPlanUpmergeMainCursor_AcceptsPriorContentHashOf0072(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	prior := migrationPriorContentHashes[upmergeMainFiles[72]]
	if len(prior) == 0 {
		t.Fatal("no prior content hash registered for the fork's add_comment_external_ref file; the lineage event is unrecorded")
	}
	if prior[0] == forkFileHash(t, mainSource, upmergeMainFiles[72]) {
		t.Fatal("the registered prior hash equals the current file hash; the entry records nothing")
	}

	expectCursorRowProbe(mock, "schema_migrations", 73, 1)
	expectCursorRowProbe(mock, "schema_migrations", 56, 0)
	expectMaxVersion(mock, "schema_migrations", 73)
	expectTableProbe(mock, "linear_label_snapshots", true)
	expectColumnProbe(mock, "comments", "external_ref", true)
	expectColumnProbe(mock, "comments", "updated_at", true)
	expectTableProbe(mock, "attachments", true)
	expectHasContentHashColumn(mock, "schema_migrations", true)
	for _, v := range []int{70, 71, 72, 73} {
		hash := forkFileHash(t, mainSource, upmergeMainFiles[v])
		if v == 72 {
			hash = prior[0]
		}
		expectRecordedHash(mock, "schema_migrations", v, hash)
	}

	rewrite, err := planUpmergeMainCursor(context.Background(), db)
	if err != nil {
		t.Fatalf("planUpmergeMainCursor refused a row recorded against 0072's prior bytes: %v", err)
	}
	if rewrite == nil || rewrite.lo != 70 || rewrite.hi != 73 {
		t.Fatalf("rewrite = %+v, want schema_migrations rows 70-73", rewrite)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// TestPlanUpmergeMainCursor_StillRefusesUnknownContentHash is the control:
// the prior-hash acceptance is per registered (file, hash) pair, not a
// loosening of the refusal.
func TestPlanUpmergeMainCursor_StillRefusesUnknownContentHash(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "schema_migrations", 73, 1)
	expectCursorRowProbe(mock, "schema_migrations", 56, 0)
	expectMaxVersion(mock, "schema_migrations", 73)
	expectTableProbe(mock, "linear_label_snapshots", true)
	expectColumnProbe(mock, "comments", "external_ref", true)
	expectColumnProbe(mock, "comments", "updated_at", true)
	expectTableProbe(mock, "attachments", true)
	expectHasContentHashColumn(mock, "schema_migrations", true)
	expectRecordedHash(mock, "schema_migrations", 70, forkFileHash(t, mainSource, upmergeMainFiles[70]))
	expectRecordedHash(mock, "schema_migrations", 71, forkFileHash(t, mainSource, upmergeMainFiles[71]))
	expectRecordedHash(mock, "schema_migrations", 72, strings.Repeat("ab", 32))

	_, err = planUpmergeMainCursor(context.Background(), db)
	if err == nil || !strings.Contains(err.Error(), "does not match fork migration") {
		t.Fatalf("err = %v, want refusal on a content hash this binary has never seen", err)
	}
}

// TestFrozenEditAllowlistMatchesPriorContentHashes keeps the two records of
// a sanctioned in-place migration edit in step: the hygiene check's
// migrations/frozen-edit-allowlist.txt (file, prior sha256, justification) and
// the reconciler's migrationPriorContentHashes. Every allowlist entry must be
// registered, every registered hash must be allowlisted, and no prior hash may
// equal the file's current bytes (an entry that records nothing).
func TestFrozenEditAllowlistMatchesPriorContentHashes(t *testing.T) {
	data, err := os.ReadFile("migrations/frozen-edit-allowlist.txt")
	if err != nil {
		t.Fatalf("read frozen-edit-allowlist.txt: %v", err)
	}
	listed := map[string]map[string]bool{}
	for lineNo, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 3 {
			t.Fatalf("frozen-edit-allowlist.txt:%d: want <file> <prior sha256> <justification>, got %q", lineNo+1, line)
		}
		file, hash := fields[0], fields[1]
		if len(hash) != 64 || strings.Trim(hash, "0123456789abcdef") != "" {
			t.Fatalf("frozen-edit-allowlist.txt:%d: %q is not a lowercase hex sha256", lineNo+1, hash)
		}
		if listed[file] == nil {
			listed[file] = map[string]bool{}
		}
		listed[file][hash] = true
	}
	for file, hashes := range migrationPriorContentHashes {
		src := mainSource
		name := file
		if rest, ok := strings.CutPrefix(file, "ignored/"); ok {
			src, name = ignoredSource, rest
		}
		current := forkFileHash(t, src, name)
		for _, hash := range hashes {
			if hash == current {
				t.Errorf("migrationPriorContentHashes[%q] lists the file's CURRENT hash %s; a prior hash records an earlier content", file, hash)
			}
			if !listed[file][hash] {
				t.Errorf("migrationPriorContentHashes[%q] hash %s is not in migrations/frozen-edit-allowlist.txt", file, hash)
			}
		}
	}
	for file, hashes := range listed {
		registered := map[string]bool{}
		for _, h := range migrationPriorContentHashes[file] {
			registered[h] = true
		}
		for hash := range hashes {
			if !registered[hash] {
				t.Errorf("frozen-edit-allowlist.txt lists %s %s, which migrationPriorContentHashes does not register", file, hash)
			}
		}
	}
}

// expectNoV14UpmergeFingerprints answers the two v1.4.0 upmerge fingerprint
// probes planForkLineageRewrites issues last, on a store that shows neither:
// no main row 73 and no ignored row 27, so each planner stops at its first
// read.
func expectNoV14UpmergeFingerprints(mock sqlmock.Sqlmock) {
	expectCursorRowProbe(mock, "schema_migrations", 73, 0)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 27, 0)
}

// expectNoForkLineagePlan scripts planForkLineageRewrites on a store that
// shows no fork fingerprint at all, in the planner's own order: no main row
// 54 (so the bd-dn6 ignored chain is not asked), the live ignored cursor,
// no main row 73 and no ignored row 22 (the 2026-08 pair), then the v1.4.0
// pair.
func expectNoForkLineagePlan(mock sqlmock.Sqlmock) {
	expectCursorRowProbe(mock, "schema_migrations", 54, 0)
	expectSchemaTableExists(mock, ignoredSource.cursorTable, true)
	expectCursorRowProbe(mock, "schema_migrations", 73, 0)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 0)
	expectNoV14UpmergeFingerprints(mock)
}

// expectPreV14MainFingerprint scripts hasPreV14MainCursor's reads in order:
// row 73, then row 56 only when 73 is there, then row 67 only when 56 is.
func expectPreV14MainFingerprint(mock sqlmock.Sqlmock, has73, has56, has67 bool) {
	expectCursorRowProbe(mock, "schema_migrations", 73, boolCount(has73))
	if !has73 {
		return
	}
	expectCursorRowProbe(mock, "schema_migrations", 56, boolCount(has56))
	if !has56 {
		return
	}
	expectCursorRowProbe(mock, "schema_migrations", 67, boolCount(has67))
}

// expectPreV14IgnoredFingerprint scripts hasPreV14IgnoredCursorFrom's reads in
// order: row 27, then the wisps table only when the row is there, then
// wisps.current_revision only when the table is.
func expectPreV14IgnoredFingerprint(mock sqlmock.Sqlmock, table string, has27, hasWisps, hasRevision bool) {
	expectCursorRowProbe(mock, table, 27, boolCount(has27))
	if !has27 {
		return
	}
	expectTableProbe(mock, "wisps", hasWisps)
	if !hasWisps {
		return
	}
	expectColumnProbe(mock, "wisps", "current_revision", hasRevision)
}

func boolCount(present bool) int {
	if present {
		return 1
	}
	return 0
}

// expectNoRecordedHash answers a content-hash read for a version the cursor
// has no row for: an empty result set, which the reader skips.
func expectNoRecordedHash(mock sqlmock.Sqlmock, table string, version int) {
	mock.ExpectQuery(`SELECT content_hash FROM ` + table + ` WHERE version = \?`).
		WithArgs(version).
		WillReturnRows(sqlmock.NewRows([]string{"content_hash"}))
}

// expectV14MainVerification queues the pre-v1.4.0 main chain's read-only
// verification: row 73 beside 56 and without 67, recorded MAX 73, the fork
// DDL, the hashes of rows 70-73 against the files now numbered 0075-0078.
func expectV14MainVerification(t *testing.T, mock sqlmock.Sqlmock) {
	t.Helper()
	expectPreV14MainFingerprint(mock, true, true, false)
	expectMaxVersion(mock, "schema_migrations", 73)
	expectTableProbe(mock, "linear_label_snapshots", true)
	expectColumnProbe(mock, "comments", "external_ref", true)
	expectColumnProbe(mock, "comments", "updated_at", true)
	expectTableProbe(mock, "attachments", true)
	expectHasContentHashColumn(mock, "schema_migrations", true)
	for _, v := range []int{70, 71, 72, 73} {
		expectRecordedHash(mock, "schema_migrations", v, forkFileHash(t, mainSource, upmergeMainFiles[v]))
	}
}

// expectV14IgnoredVerification queues the pre-v1.4.0 ignored chain's
// read-only verification on a cursor whose recorded MAX is max (27-29): the
// fingerprint, the MAX, and the hashes of the rows the cursor has against the
// files that carry their content now.
func expectV14IgnoredVerification(t *testing.T, mock sqlmock.Sqlmock, max int) {
	t.Helper()
	expectPreV14IgnoredFingerprint(mock, "ignored_schema_migrations", true, true, false)
	expectMaxVersion(mock, "ignored_schema_migrations", max)
	expectHasContentHashColumn(mock, "ignored_schema_migrations", true)
	for _, v := range []int{25, 26, 27, 28, 29} {
		if v > max {
			expectNoRecordedHash(mock, "ignored_schema_migrations", v)
			continue
		}
		expectRecordedHash(mock, "ignored_schema_migrations", v, forkFileHash(t, ignoredSource, v14UpmergeIgnoredFiles[v]))
	}
}

// TestV14UpmergeIgnoredFilesTellTheTwoLineagesApart pins the premise of the
// ignored hash cross-check: the content a fork-numbered cursor recorded under
// 25-29 is never the content upstream's series ships under the same number,
// so a row's recorded hash says which lineage wrote it.
func TestV14UpmergeIgnoredFilesTellTheTwoLineagesApart(t *testing.T) {
	byVersion := map[int]string{}
	for _, mf := range ignoredSource.list() {
		byVersion[mf.version] = mf.name
	}
	for row, forkFile := range v14UpmergeIgnoredFiles {
		upstreamFile, ok := byVersion[row]
		if !ok {
			t.Fatalf("no ignored migration is numbered %04d; upstream's series should own it", row)
		}
		if upstreamFile == forkFile {
			t.Fatalf("row %d maps to %s, the file already at that number; nothing was renumbered", row, forkFile)
		}
		if forkFileHash(t, ignoredSource, forkFile) == forkFileHash(t, ignoredSource, upstreamFile) {
			t.Fatalf("row %d: %s and %s hash the same; the cross-check could not tell the fork's row from upstream's", row, forkFile, upstreamFile)
		}
	}
}

// TestPlanV14UpmergeMainCursor_HappyPath_DeletesForkRows: a fork store at
// main 73 (the 2026-08 upmerge has run, upstream's 0067 has not) verifies and
// rows 70-73 are deleted, so the pass applies upstream 0067-0074 and re-runs
// the fork's files at 0075-0078.
func TestPlanV14UpmergeMainCursor_HappyPath_DeletesForkRows(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectV14MainVerification(t, mock)
	expectCursorRewrite(mock, "schema_migrations", 70, 73)

	changed, err := applyPlanned(context.Background(), db, planV14UpmergeMainCursor)
	if err != nil {
		t.Fatalf("planV14UpmergeMainCursor: %v", err)
	}
	if !changed {
		t.Fatal("changed = false, want true for a fork cursor at main 73 without upstream row 67")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// The three shapes the main fingerprint must pass by, each ending at the read
// that decides it: no row 73 at all, row 73 without 56 (the 2026-08 planner's
// own shape), and rows 73, 56 and 67 together (merged lineage, or upstream's).
func TestPlanV14UpmergeMainCursor_NotThisShape_NoOp(t *testing.T) {
	for _, tc := range []struct {
		name                string
		has73, has56, has67 bool
	}{
		{"no row 73", false, false, false},
		{"row 73 without row 56 is the 2026-08 shape", true, false, false},
		{"row 67 present is merged lineage", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New: %v", err)
			}
			defer db.Close()

			expectPreV14MainFingerprint(mock, tc.has73, tc.has56, tc.has67)

			rewrite, err := planV14UpmergeMainCursor(context.Background(), db)
			if err != nil {
				t.Fatalf("planV14UpmergeMainCursor: %v", err)
			}
			if rewrite != nil {
				t.Fatalf("rewrite = %+v, want nil", rewrite)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}

func TestPlanV14UpmergeMainCursor_MaxNot73_Refuses(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectPreV14MainFingerprint(mock, true, true, false)
	expectMaxVersion(mock, "schema_migrations", 74)

	_, err = planV14UpmergeMainCursor(context.Background(), db)
	if err == nil || !errors.Is(err, errRefusedRewrite) || !strings.Contains(err.Error(), "MAX(version)=74") {
		t.Fatalf("err = %v, want the refusal naming MAX(version)=74", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestPlanV14UpmergeMainCursor_MissingForkEffect_Refuses(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectPreV14MainFingerprint(mock, true, true, false)
	expectMaxVersion(mock, "schema_migrations", 73)
	expectTableProbe(mock, "linear_label_snapshots", true)
	expectColumnProbe(mock, "comments", "external_ref", false) // recorded but absent

	_, err = planV14UpmergeMainCursor(context.Background(), db)
	if err == nil || !errors.Is(err, errRefusedRewrite) || !strings.Contains(err.Error(), "comments.external_ref") {
		t.Fatalf("err = %v, want the refusal naming the missing fork effect", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// A row 72 recorded against an earlier text of the fork's
// add_comment_external_ref file (0077 now) is this lineage's own; a hash this
// binary has never seen is not.
func TestPlanV14UpmergeMainCursor_ContentHashes(t *testing.T) {
	prior := migrationPriorContentHashes[upmergeMainFiles[72]]
	if len(prior) == 0 {
		t.Fatal("no prior content hash registered for the fork's add_comment_external_ref file")
	}
	for _, tc := range []struct {
		name    string
		row72   string
		refused bool
	}{
		{"prior content of the file is accepted", prior[len(prior)-1], false},
		{"unknown content is refused", strings.Repeat("ab", 32), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New: %v", err)
			}
			defer db.Close()

			expectPreV14MainFingerprint(mock, true, true, false)
			expectMaxVersion(mock, "schema_migrations", 73)
			expectTableProbe(mock, "linear_label_snapshots", true)
			expectColumnProbe(mock, "comments", "external_ref", true)
			expectColumnProbe(mock, "comments", "updated_at", true)
			expectTableProbe(mock, "attachments", true)
			expectHasContentHashColumn(mock, "schema_migrations", true)
			expectRecordedHash(mock, "schema_migrations", 70, forkFileHash(t, mainSource, upmergeMainFiles[70]))
			expectRecordedHash(mock, "schema_migrations", 71, forkFileHash(t, mainSource, upmergeMainFiles[71]))
			expectRecordedHash(mock, "schema_migrations", 72, tc.row72)
			if !tc.refused {
				expectRecordedHash(mock, "schema_migrations", 73, forkFileHash(t, mainSource, upmergeMainFiles[73]))
			}

			rewrite, err := planV14UpmergeMainCursor(context.Background(), db)
			if tc.refused {
				if err == nil || !errors.Is(err, errRefusedRewrite) || !strings.Contains(err.Error(), "does not match fork migration") {
					t.Fatalf("err = %v, want the refusal on content this binary has never seen", err)
				}
			} else {
				if err != nil {
					t.Fatalf("planV14UpmergeMainCursor refused a row recorded against the file's prior bytes: %v", err)
				}
				if rewrite == nil || rewrite.table != "schema_migrations" || rewrite.lo != 70 || rewrite.hi != 73 {
					t.Fatalf("rewrite = %+v, want schema_migrations rows 70-73", rewrite)
				}
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}

// TestPlanV14UpmergeIgnoredCursor_DeletesFrom25ToTheRecordedMax: a
// fork-numbered ignored cursor ends at 29 on a store the v1.3.1 build opened
// and at 27 on one an older fork build left; either way rows 25..MAX go, so
// the pass runs upstream's 0025-0031 and the fork's 0032-0034.
func TestPlanV14UpmergeIgnoredCursor_DeletesFrom25ToTheRecordedMax(t *testing.T) {
	for _, max := range []int{27, 28, 29} {
		t.Run(fmt.Sprintf("recorded MAX %d", max), func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New: %v", err)
			}
			defer db.Close()

			expectV14IgnoredVerification(t, mock, max)
			expectCursorRewrite(mock, "ignored_schema_migrations", 25, max)

			changed, err := applyPlanned(context.Background(), db, planV14UpmergeIgnoredCursor)
			if err != nil {
				t.Fatalf("planV14UpmergeIgnoredCursor: %v", err)
			}
			if !changed {
				t.Fatalf("changed = false, want rows 25-%d deleted", max)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}

// The three shapes the ignored fingerprint must pass by: no row 27 (upstream's
// numbering below 27, or a fresh clone), wisps.current_revision present
// (upstream's ignored 0027 ran, so row 27 is upstream's), and no wisps table
// at all (the cursor-reality check replays the whole series by itself).
func TestPlanV14UpmergeIgnoredCursor_NotThisShape_NoOp(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		has27, hasWisps, hasRevision bool
	}{
		{"no row 27", false, false, false},
		{"wisps.current_revision present", true, true, true},
		{"wisps table absent", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New: %v", err)
			}
			defer db.Close()

			expectPreV14IgnoredFingerprint(mock, "ignored_schema_migrations", tc.has27, tc.hasWisps, tc.hasRevision)

			rewrite, err := planV14UpmergeIgnoredCursor(context.Background(), db)
			if err != nil {
				t.Fatalf("planV14UpmergeIgnoredCursor: %v", err)
			}
			if rewrite != nil {
				t.Fatalf("rewrite = %+v, want nil", rewrite)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}

// A recorded MAX outside 27-29 beside the fingerprint is neither the fork's
// numbering nor the merged lineage: refused before any hash is read.
func TestPlanV14UpmergeIgnoredCursor_MaxOutsideForkRange_Refuses(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectPreV14IgnoredFingerprint(mock, "ignored_schema_migrations", true, true, false)
	expectMaxVersion(mock, "ignored_schema_migrations", 30)

	_, err = planV14UpmergeIgnoredCursor(context.Background(), db)
	if err == nil || !errors.Is(err, errRefusedRewrite) || !strings.Contains(err.Error(), "MAX(version)=30") {
		t.Fatalf("err = %v, want the refusal naming MAX(version)=30", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

func TestPlanV14UpmergeIgnoredCursor_UnknownContentHash_Refuses(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectPreV14IgnoredFingerprint(mock, "ignored_schema_migrations", true, true, false)
	expectMaxVersion(mock, "ignored_schema_migrations", 29)
	expectHasContentHashColumn(mock, "ignored_schema_migrations", true)
	expectRecordedHash(mock, "ignored_schema_migrations", 25, strings.Repeat("ab", 32))

	_, err = planV14UpmergeIgnoredCursor(context.Background(), db)
	if err == nil || !errors.Is(err, errRefusedRewrite) || !strings.Contains(err.Error(), "does not match fork migration") {
		t.Fatalf("err = %v, want the refusal on content this binary has never seen", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// Rows recorded before the content_hash column shipped carry NULL (or the
// cursor has no such column at all); neither can be cross-checked and neither
// stops the rewrite, whose re-run is guarded file by file.
func TestPlanV14UpmergeIgnoredCursor_NullHashes_Pass(t *testing.T) {
	for _, tc := range []struct {
		name      string
		hasColumn bool
	}{
		{"NULL hashes", true},
		{"no content_hash column", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatalf("sqlmock.New: %v", err)
			}
			defer db.Close()

			expectPreV14IgnoredFingerprint(mock, "ignored_schema_migrations", true, true, false)
			expectMaxVersion(mock, "ignored_schema_migrations", 29)
			expectHasContentHashColumn(mock, "ignored_schema_migrations", tc.hasColumn)
			if tc.hasColumn {
				for _, v := range []int{25, 26, 27, 28, 29} {
					expectRecordedHash(mock, "ignored_schema_migrations", v, nil)
				}
			}

			rewrite, err := planV14UpmergeIgnoredCursor(context.Background(), db)
			if err != nil {
				t.Fatalf("planV14UpmergeIgnoredCursor: %v", err)
			}
			if rewrite == nil || rewrite.table != "ignored_schema_migrations" || rewrite.lo != 25 || rewrite.hi != 29 {
				t.Fatalf("rewrite = %+v, want ignored_schema_migrations rows 25-29", rewrite)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("unmet expectations: %v", err)
			}
		})
	}
}

// expectNoOlderForkFingerprints scripts the planner's reads ahead of the
// v1.4.0 pair on a store that went through the 2026-08 upmerge: row 54 is
// upstream's own (row 55 says so), the ignored cursor is live, and both
// pre-upmerge fingerprints are answered by the upstream rows beside them
// (73 with 56, 22 with 14).
func expectNoOlderForkFingerprints(mock sqlmock.Sqlmock) {
	expectCursorRowProbe(mock, "schema_migrations", 54, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", false)
	expectCursorRowProbe(mock, "schema_migrations", 55, 1)
	expectSchemaTableExists(mock, ignoredSource.cursorTable, true)
	expectCursorRowProbe(mock, "schema_migrations", 73, 1)
	expectCursorRowProbe(mock, "schema_migrations", 56, 1)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 1)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 14, 1)
}

// TestPlanForkLineageRewrites_V14Upmerge_MainThenIgnored drives the whole
// planner on a fork store at main 73 / ignored 29: both v1.4.0 chains verify,
// and only then are both DELETEs issued in one transaction, main first.
func TestPlanForkLineageRewrites_V14Upmerge_MainThenIgnored(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectNoOlderForkFingerprints(mock)
	expectV14MainVerification(t, mock)
	expectV14IgnoredVerification(t, mock, 29)
	expectCursorRewrites(mock,
		cursorRewrite{table: "schema_migrations", lo: 70, hi: 73},
		cursorRewrite{table: "ignored_schema_migrations", lo: 25, hi: 29})

	rewrites, err := planForkLineageCursors(context.Background(), db)
	if err != nil {
		t.Fatalf("planForkLineageCursors: %v", err)
	}
	if len(rewrites) != 2 || rewrites[0].desc != "pre-v1.4.0 main cursor" || rewrites[1].desc != "pre-v1.4.0 ignored cursor" {
		t.Fatalf("rewrites = %+v, want the pre-v1.4.0 main rewrite, then the ignored one", rewrites)
	}
	changed, err := applyForkLineageRewrites(context.Background(), db, rewrites)
	if err != nil || !changed {
		t.Fatalf("applyForkLineageRewrites = %v, %v; want both DELETEs", changed, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// TestPlanForkLineageRewrites_V14Upmerge_IgnoredAloneAfterAPulledMain is the
// clone that pulled a main chain another clone already migrated: main shows
// rows 1-78 (67 present, so no main fingerprint) while its own clone-local
// ignored cursor is still in the fork's numbering. The ignored chain is
// planned alone; without it the cursor at 29 would skip upstream's ignored
// 0027-0029.
func TestPlanForkLineageRewrites_V14Upmerge_IgnoredAloneAfterAPulledMain(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectNoOlderForkFingerprints(mock)
	expectPreV14MainFingerprint(mock, true, true, true)
	expectV14IgnoredVerification(t, mock, 29)
	expectCursorRewrite(mock, "ignored_schema_migrations", 25, 29)

	rewrites, err := planForkLineageCursors(context.Background(), db)
	if err != nil {
		t.Fatalf("planForkLineageCursors: %v", err)
	}
	if len(rewrites) != 1 || rewrites[0].desc != "pre-v1.4.0 ignored cursor" {
		t.Fatalf("rewrites = %+v, want exactly the pre-v1.4.0 ignored rewrite", rewrites)
	}
	changed, err := applyForkLineageRewrites(context.Background(), db, rewrites)
	if err != nil || !changed {
		t.Fatalf("applyForkLineageRewrites = %v, %v; want the DELETE of rows 25-29", changed, err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// TestPlanForkLineageRewrites_V14Upmerge_IgnoredRefusalIssuesNoWrite: the main
// chain verifies clean, the ignored chain refuses (a row recorded against
// unknown content), and nothing is deleted — sqlmock fails any Exec that was
// not expected, and no DELETE is expected.
func TestPlanForkLineageRewrites_V14Upmerge_IgnoredRefusalIssuesNoWrite(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectNoOlderForkFingerprints(mock)
	expectV14MainVerification(t, mock)
	expectPreV14IgnoredFingerprint(mock, "ignored_schema_migrations", true, true, false)
	expectMaxVersion(mock, "ignored_schema_migrations", 29)
	expectHasContentHashColumn(mock, "ignored_schema_migrations", true)
	expectRecordedHash(mock, "ignored_schema_migrations", 25, strings.Repeat("cd", 32))

	_, err = planForkLineageCursors(context.Background(), db)
	if err == nil || !errors.Is(err, errRefusedRewrite) {
		t.Fatalf("err = %v, want the ignored-chain refusal", err)
	}
	if !strings.Contains(err.Error(), "working set was left as found") {
		t.Fatalf("err = %q, want the working-set guarantee", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// expectLineageCursorReads scripts VerifyForkLineageState's opening reads:
// both chains' current versions (the ignored one through its sentinels) and
// the recorded ignored MAX.
func expectLineageCursorReads(mock sqlmock.Sqlmock, mainMax, ignoredMax int, tombstones, grantedNode bool) {
	expectCursorProbe(mock, "schema_migrations", true)
	expectMaxVersion(mock, "schema_migrations", mainMax)
	expectCursorProbe(mock, "ignored_schema_migrations", true)
	expectMaxVersion(mock, "ignored_schema_migrations", ignoredMax)
	if ignoredMax > 0 {
		expectIgnoredSentinels(mock, tombstones, grantedNode)
	}
	expectMaxVersion(mock, "ignored_schema_migrations", ignoredMax)
}

// expectIgnoredSentinels scripts the cursor-reality probes a non-zero ignored
// cursor is corroborated against, in the real order: the two sentinel tables,
// every floored table, then the leases.granted_node column. tombstones says
// whether wisp_id_tombstones (upstream ignored 0030, floor 29) is there, and
// grantedNode whether the column (floor 11) is; everything else is present.
func expectIgnoredSentinels(mock sqlmock.Sqlmock, tombstones, grantedNode bool) {
	for _, table := range ignoredSource.sentinelTables {
		expectShowTable(mock, table, true)
	}
	for _, st := range ignoredSource.sentinelFlooredTables {
		expectShowTable(mock, st.table, st.table != "wisp_id_tombstones" || tombstones)
	}
	for _, sc := range ignoredSource.sentinelColumns {
		expectSentinelColumnProbe(mock, sc, true, grantedNode)
	}
}

// expectMergedThrough2026Rows scripts the classifier's fingerprint reads up to
// the v1.4.0 pair on a store that went through the 2026-08 upmerge: upstream's
// own row 54 and ignored row 11 (cleared by row 55), and both pre-upmerge
// fingerprints answered by the upstream rows beside them.
func expectMergedThrough2026Rows(mock sqlmock.Sqlmock) {
	expectCursorRowProbe(mock, "schema_migrations", 54, 1)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 11, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", false)
	expectCursorRowProbe(mock, "schema_migrations", 55, 1)
	expectCursorRowProbe(mock, "schema_migrations", 73, 1)
	expectCursorRowProbe(mock, "schema_migrations", 56, 1)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 1)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 14, 1)
}

// TestVerifyForkLineageState_V14Upmerge pins the doctor's reading of the
// v1.4.0 renumbering: a fork store at main 73 / ignored 29 is pre-merge under
// the "v1.4.0 upmerge" scheme; so is a clone that pulled a migrated main and
// still owes its own ignored chain; a store at main 78 / ignored 34 is
// reconciled; an upstream-lineage store at main 74 has nothing to reconcile;
// and a fingerprint beside a recorded MAX the planner refuses is inconsistent.
func TestVerifyForkLineageState_V14Upmerge(t *testing.T) {
	for _, tc := range []struct {
		name                string
		mainMax, ignoredMax int
		row67, revision     bool
		want                ForkLineageStatus
		schemes, problems   []string
	}{
		{name: "fork store at main 73 ignored 29", mainMax: 73, ignoredMax: 29,
			want: ForkLineagePreMerge, schemes: []string{v14UpmergeScheme}},
		{name: "fork store whose ignored chain an older build left at 27", mainMax: 73, ignoredMax: 27,
			want: ForkLineagePreMerge, schemes: []string{v14UpmergeScheme}},
		{name: "pulled a migrated main, own ignored chain still fork-numbered", mainMax: 78, ignoredMax: 29, row67: true,
			want: ForkLineagePreMerge, schemes: []string{v14UpmergeScheme}},
		{name: "reconciled at main 78 ignored 34", mainMax: 78, ignoredMax: 34, row67: true, revision: true,
			want: ForkLineageReconciled},
		{name: "upstream lineage at main 74 ignored 31", mainMax: 74, ignoredMax: 31, row67: true, revision: true,
			want: ForkLineageNotApplicable},
		{name: "main fingerprint beside an unexpected MAX", mainMax: 74, ignoredMax: 29,
			want: ForkLineageInconsistent, schemes: []string{v14UpmergeScheme},
			problems: []string{"schema_migrations row 73 coexists with MAX(version)=74; reconciliation will refuse this cursor"}},
		{name: "ignored fingerprint beside an unexpected recorded MAX", mainMax: 78, ignoredMax: 30, row67: true,
			want: ForkLineageInconsistent, schemes: []string{v14UpmergeScheme},
			problems: []string{"ignored_schema_migrations row 27 coexists with MAX(version)=30; reconciliation will refuse this cursor"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			// wisp_id_tombstones arrives with upstream's ignored 0030, which a
			// fork-numbered chain has not run; its absence floors the healed
			// reading at 29 and leaves the recorded MAX as it is.
			tombstones := tc.revision
			expectLineageCursorReads(mock, tc.mainMax, tc.ignoredMax, tombstones, true)
			expectMergedThrough2026Rows(mock)
			expectPreV14MainFingerprint(mock, true, true, tc.row67)
			expectPreV14IgnoredFingerprint(mock, "ignored_schema_migrations", true, true, tc.revision)

			preMain, preIgnored := !tc.row67, !tc.revision
			if tc.want != ForkLineageInconsistent {
				if preMain {
					// The planner's four fork effects, the four fork rows and
					// the lineage tail: the 2026-08 chain's own expected set.
					expectTableProbe(mock, "linear_label_snapshots", true)
					expectColumnProbe(mock, "comments", "external_ref", true)
					expectColumnProbe(mock, "comments", "updated_at", true)
					expectTableProbe(mock, "attachments", true)
					expectPreUpmergeMainTailProbes(mock, "")
				}
				if tc.want == ForkLineagePreMerge && !preMain {
					expectMainReconciledLineageProbes(mock, true)
				}
				if tc.want == ForkLineageReconciled {
					expectMainReconciledLineageProbes(mock, true)
					expectIgnoredReconciledLineageProbes(mock, tc.ignoredMax, true)
				}
			}

			report, err := VerifyForkLineageState(context.Background(), db)
			if err != nil {
				t.Fatal(err)
			}
			if report.Status != tc.want {
				t.Fatalf("Status = %q, want %q; report: %+v", report.Status, tc.want, report)
			}
			if !reflect.DeepEqual(report.PreMergeSchemes, tc.schemes) {
				t.Fatalf("PreMergeSchemes = %v, want %v", report.PreMergeSchemes, tc.schemes)
			}
			if !reflect.DeepEqual(report.Problems, tc.problems) {
				t.Fatalf("Problems = %v, want %v", report.Problems, tc.problems)
			}
			if preIgnored && report.IgnoredCursorMax != tc.ignoredMax {
				t.Fatalf("IgnoredCursorMax = %d, want the recorded %d", report.IgnoredCursorMax, tc.ignoredMax)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestContentHashSkewAcceptsSanctionedPriorHash: a clone that recorded the
// original bytes of the fork's add_comment_external_ref file as row 72 and a
// fresh init that applied the guarded file under the same row are the same
// lineage, not a schema fork (gf-4c9 row 1, codex round 1); an unknown hash on
// either side is still skew. The file is 0077 since the v1.4.0 upmerge; row
// 72 is what a store not yet migrated by this binary still carries.
func TestContentHashSkewAcceptsSanctionedPriorHash(t *testing.T) {
	current := forkFileHash(t, mainSource, "0077_add_comment_external_ref.up.sql")
	prior := migrationPriorContentHashes["0077_add_comment_external_ref.up.sql"][0]
	if got := ContentHashSkew(map[int]string{72: prior}, map[int]string{72: current}); len(got) != 0 {
		t.Fatalf("ContentHashSkew(prior, current) = %v, want no skew for the sanctioned pair", got)
	}
	if got := ContentHashSkew(map[int]string{72: current}, map[int]string{72: prior}); len(got) != 0 {
		t.Fatalf("ContentHashSkew(current, prior) = %v, want no skew for the sanctioned pair", got)
	}
	if got := ContentHashSkew(map[int]string{72: prior}, map[int]string{72: strings.Repeat("ab", 32)}); !reflect.DeepEqual(got, []int{72}) {
		t.Fatalf("ContentHashSkew(prior, unknown) = %v, want [72]", got)
	}
	if got := ContentHashSkew(map[int]string{71: prior}, map[int]string{71: current}); !reflect.DeepEqual(got, []int{71}) {
		t.Fatalf("ContentHashSkew on another version = %v, want [71]: the pair is sanctioned for 0072 only", got)
	}
}

// TestPlanUpmergeIgnoredCursor_PreUpmergeShape_ComparesRecordedMax is
// the 2026-09-11 refusal at the unit level. The pre-upmerge ignored
// chain (1-13, 20-22) has row 22 without row 14 and a recorded MAX of 22, but
// never ran upstream ignored 0016, so currentVersion's reality check would
// read it as 0 (sentinel leases.granted_node absent) and the precondition
// refused with "MAX(version)=0". The plan must read the recorded MAX — one
// statement, no INFORMATION_SCHEMA existence probe and no sentinel probes —
// and verify the fork DDL.
func TestPlanUpmergeIgnoredCursor_PreUpmergeShape_ComparesRecordedMax(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 1)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 14, 0)
	expectMaxVersion(mock, "ignored_schema_migrations", 22)
	expectTableProbe(mock, "linear_issue_snapshots", true)
	expectTableProbe(mock, "linear_project_snapshots", true)
	expectColumnProbe(mock, "wisp_comments", "external_ref", true)
	expectHasContentHashColumn(mock, "ignored_schema_migrations", true)
	for _, v := range []int{20, 21, 22} {
		expectRecordedHash(mock, "ignored_schema_migrations", v, forkFileHash(t, ignoredSource, upmergeRenumberedIgnoredFiles[v]))
	}

	rewrite, err := planUpmergeIgnoredCursor(context.Background(), db)
	if err != nil {
		t.Fatalf("planUpmergeIgnoredCursor: %v", err)
	}
	if rewrite == nil || rewrite.table != "ignored_schema_migrations" || rewrite.lo != 20 || rewrite.hi != 22 {
		t.Fatalf("rewrite = %+v, want ignored_schema_migrations rows 20-22", rewrite)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// TestPlanForkLineageRewrites_RefusalIssuesNoWrite pins the refusal-hygiene
// rule: the upmerge main chain verifies clean, the upmerge ignored chain
// refuses (a recorded fork table is missing), and NOTHING is deleted —
// sqlmock fails any Exec that was not expected, and no DELETE is expected.
// On the base the main DELETE (70-73) had already run by the time the
// ignored chain was probed.
func TestPlanForkLineageRewrites_RefusalIssuesNoWrite(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "schema_migrations", 54, 0) // no bd-dn6 fingerprint
	expectSchemaTableExists(mock, ignoredSource.cursorTable, true)
	expectUpmergeMainVerification(t, mock)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 1)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 14, 0)
	expectMaxVersion(mock, "ignored_schema_migrations", 22)
	expectTableProbe(mock, "linear_issue_snapshots", false) // recorded but absent

	_, err = planForkLineageCursors(context.Background(), db)
	if err == nil {
		t.Fatal("planForkLineageCursors succeeded, want the ignored-chain refusal")
	}
	for _, want := range []string{"linear_issue_snapshots", "refusing to rewrite", "working set was left as found"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("err = %q, want it to contain %q", err, want)
		}
	}
	if !errors.Is(err, errRefusedRewrite) {
		t.Fatalf("err = %q does not wrap errRefusedRewrite", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// A store can need only ignored migrations: its main chain is at latest and
// its clone-local ignored chain is still pre-upmerge. Refusal must precede
// the ignore seed and upstream tracked-cursor repair, including DDL, commits,
// and unstaging any operator changes.
func TestMigrateUpForkLineageRefusalPrecedesOpenTimeRepairs(t *testing.T) {
	db, mock := newMockDB(t)
	// Work detection: main at latest, the ignored reading healed below latest
	// (neither leases.granted_node nor wisp_id_tombstones exists yet).
	expectCursorProbe(mock, "schema_migrations", true)
	expectMaxVersion(mock, "schema_migrations", LatestVersion())
	expectCursorProbe(mock, "ignored_schema_migrations", true)
	expectMaxVersion(mock, "ignored_schema_migrations", 22)
	expectIgnoredSentinels(mock, false, false)

	// The read-only plan: row 54 is upstream's own (row 55 says so), the
	// ignored cursor is live, main shows 73 beside 56 (not pre-upmerge), and
	// the pre-upmerge ignored chain refuses on a recorded table that is
	// missing. The v1.4.0 planners are never reached.
	expectCursorRowProbe(mock, "schema_migrations", 54, 1)
	expectColumnProbe(mock, "issues", "lease_expires_at", false)
	expectCursorRowProbe(mock, "schema_migrations", 55, 1)
	expectSchemaTableExists(mock, ignoredSource.cursorTable, true)
	expectCursorRowProbe(mock, "schema_migrations", 73, 1)
	expectCursorRowProbe(mock, "schema_migrations", 56, 1)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 1)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 14, 0)
	expectMaxVersion(mock, "ignored_schema_migrations", 22)
	expectTableProbe(mock, "linear_issue_snapshots", false)

	applied, err := MigrateUp(context.Background(), db)
	if applied != 0 || !errors.Is(err, errRefusedRewrite) {
		t.Fatalf("MigrateUp = %d, %v; want no work and the lineage refusal", applied, err)
	}
	if !strings.Contains(err.Error(), "working set was left as found") {
		t.Fatalf("refusal lost working-set guarantee: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

// TestPlanForkLineageCursors_TransientErrorIsNotWordedAsRefusal: a SQL error
// on a plan probe is not a refusal. The plan issues no write, so the working
// set IS as found, but the caller must not dress a transient failure in the
// refusal's wording (an operator reads "refused ... repair manually" as a
// verdict on the store); it says only that no cursor row was rewritten
// (Fable read r1 on gp-w0nu).
func TestPlanForkLineageCursors_TransientErrorIsNotWordedAsRefusal(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	mock.ExpectQuery(`SELECT COUNT\(\*\) FROM schema_migrations WHERE version = \?`).
		WithArgs(54).
		WillReturnError(errors.New("connection reset"))

	_, err = planForkLineageCursors(context.Background(), db)
	if err == nil {
		t.Fatal("planForkLineageCursors succeeded, want the injected probe failure")
	}
	for _, want := range []string{"connection reset", "no cursor row was rewritten"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("err = %q, want it to contain %q", err, want)
		}
	}
	for _, forbidden := range []string{"refusing to rewrite", "working set was left as found"} {
		if strings.Contains(err.Error(), forbidden) {
			t.Fatalf("err = %q wears the refusal's wording %q on a transient error", err, forbidden)
		}
	}
	if errors.Is(err, errRefusedRewrite) {
		t.Fatalf("err = %q wraps errRefusedRewrite, want a plain probe error", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// TestPlanForkLineageRewrites_AppliesAfterEveryChainVerified: both upmerge
// chains verify, and only then are both DELETEs issued, main first.
func TestPlanForkLineageRewrites_AppliesAfterEveryChainVerified(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	defer db.Close()

	expectCursorRowProbe(mock, "schema_migrations", 54, 0)
	expectSchemaTableExists(mock, ignoredSource.cursorTable, true)
	expectUpmergeMainVerification(t, mock)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 1)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 14, 0)
	expectMaxVersion(mock, "ignored_schema_migrations", 22)
	expectTableProbe(mock, "linear_issue_snapshots", true)
	expectTableProbe(mock, "linear_project_snapshots", true)
	expectColumnProbe(mock, "wisp_comments", "external_ref", true)
	expectHasContentHashColumn(mock, "ignored_schema_migrations", true)
	for _, v := range []int{20, 21, 22} {
		expectRecordedHash(mock, "ignored_schema_migrations", v, forkFileHash(t, ignoredSource, upmergeRenumberedIgnoredFiles[v]))
	}
	// The v1.4.0 main planner reads row 73 and stops at the absent row 56
	// (the shape is the 2026-08 planner's, already planned); its ignored
	// planner is not consulted beside an older ignored rewrite.
	expectPreV14MainFingerprint(mock, true, false, false)
	expectCursorRewrites(mock,
		cursorRewrite{table: "schema_migrations", lo: 70, hi: 73},
		cursorRewrite{table: "ignored_schema_migrations", lo: 20, hi: 22})

	rewrites, err := planForkLineageCursors(context.Background(), db)
	if err != nil {
		t.Fatalf("planForkLineageCursors: %v", err)
	}
	changed, err := applyForkLineageRewrites(context.Background(), db, rewrites)
	if err != nil {
		t.Fatalf("applyForkLineageRewrites: %v", err)
	}
	if !changed {
		t.Fatal("changed = false, want true after both upmerge rewrites")
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet expectations: %v", err)
	}
}

// These cases pin the classification consumed by doctor for the 2026-08
// upmerge shapes, including a healed ignored reading of 11 that must never
// replace the recorded MAX in the check. A chain that is NOT pre-upmerge in a
// case sits at this lineage's reconciled numbers (main 78 with upstream's row
// 67, ignored 34 with wisps.current_revision), so the v1.4.0 fingerprints stay
// out of it; TestVerifyForkLineageState_V14Upmerge covers those.
func TestVerifyForkLineageState_Upmerge(t *testing.T) {
	cases := []struct {
		name                                               string
		mainMax, ignoredMax                                int
		mainFingerprint, ignoredFingerprint, healedIgnored bool
		oldMain                                            bool
		want                                               ForkLineageStatus
		problems                                           []string
	}{
		{name: "both pre-upmerge", mainMax: 73, ignoredMax: 22, mainFingerprint: true, ignoredFingerprint: true, healedIgnored: true, want: ForkLineagePreMerge},
		{name: "main only", mainMax: 73, ignoredMax: 34, mainFingerprint: true, want: ForkLineagePreMerge},
		{name: "ignored only", mainMax: 78, ignoredMax: 22, ignoredFingerprint: true, healedIgnored: true, want: ForkLineagePreMerge},
		{name: "main unexpected MAX", mainMax: 74, ignoredMax: 22, mainFingerprint: true, ignoredFingerprint: true, want: ForkLineageInconsistent, problems: []string{"schema_migrations row 73 coexists with MAX(version)=74; reconciliation will refuse this cursor"}},
		{name: "ignored unexpected recorded MAX despite replay floor", mainMax: 73, ignoredMax: 26, mainFingerprint: true, ignoredFingerprint: true, healedIgnored: true, want: ForkLineageInconsistent, problems: []string{"ignored_schema_migrations row 22 coexists with MAX(version)=26; reconciliation will refuse this cursor"}},
		{name: "both unexpected MAX", mainMax: 74, ignoredMax: 23, mainFingerprint: true, ignoredFingerprint: true, want: ForkLineageInconsistent, problems: []string{"schema_migrations row 73 coexists with MAX(version)=74; reconciliation will refuse this cursor", "ignored_schema_migrations row 22 coexists with MAX(version)=23; reconciliation will refuse this cursor"}},
		{name: "bd-dn6 main with inconsistent upmerge ignored", mainMax: 54, ignoredMax: 26, oldMain: true, ignoredFingerprint: true, healedIgnored: true, want: ForkLineageInconsistent, problems: []string{"ignored_schema_migrations row 22 coexists with MAX(version)=26; reconciliation will refuse this cursor"}},
		{name: "reconciled main 78 ignored 1-34", mainMax: 78, ignoredMax: 34, want: ForkLineageReconciled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			// Only a chain at this lineage's reconciled numbers has run
			// upstream's ignored 0030 (wisp_id_tombstones) and 0027
			// (wisps.current_revision), or upstream's main 0067.
			ignoredReconciled := tc.ignoredMax >= forkIgnoredRenumberedMax
			mainReconciled := tc.mainMax >= forkMainRenumberedMin
			expectLineageCursorReads(mock, tc.mainMax, tc.ignoredMax, ignoredReconciled, !tc.healedIgnored)
			expectCursorRowProbe(mock, "schema_migrations", 54, 1)
			expectCursorRowProbe(mock, "ignored_schema_migrations", 11, boolCount(!tc.oldMain))
			expectColumnProbe(mock, "issues", "lease_expires_at", false)
			expectCursorRowProbe(mock, "schema_migrations", 55, boolCount(!tc.oldMain))
			// The 2026-08 fingerprints, then the v1.4.0 ones; each stops at
			// the first read that decides it.
			expectCursorRowProbe(mock, "schema_migrations", 73, boolCount(!tc.oldMain))
			if !tc.oldMain {
				expectCursorRowProbe(mock, "schema_migrations", 56, boolCount(!tc.mainFingerprint))
			}
			expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 1)
			expectCursorRowProbe(mock, "ignored_schema_migrations", 14, boolCount(!tc.ignoredFingerprint))
			expectPreV14MainFingerprint(mock, !tc.oldMain, !tc.mainFingerprint, mainReconciled)
			expectPreV14IgnoredFingerprint(mock, "ignored_schema_migrations", ignoredReconciled, true, true)
			if tc.want == ForkLineagePreMerge {
				if tc.mainFingerprint {
					expectTableProbe(mock, "linear_label_snapshots", true)
					expectColumnProbe(mock, "comments", "external_ref", true)
					expectColumnProbe(mock, "comments", "updated_at", true)
					expectTableProbe(mock, "attachments", true)
					expectPreUpmergeMainTailProbes(mock, "")
				}
				if tc.ignoredFingerprint {
					expectTableProbe(mock, "linear_issue_snapshots", true)
					expectTableProbe(mock, "linear_project_snapshots", true)
					expectColumnProbe(mock, "wisp_comments", "external_ref", true)
					expectPreUpmergeIgnoredTailProbes(mock, "")
				}
				// The chain that is not pre-upmerge is verified at its
				// reconciled numbers before the next-write promise is made.
				if !tc.mainFingerprint {
					expectMainReconciledLineageProbes(mock, true)
				}
				if !tc.ignoredFingerprint {
					expectIgnoredReconciledLineageProbes(mock, tc.ignoredMax, true)
				}
			}
			if tc.want == ForkLineageReconciled {
				expectReconciledLineageProbes(mock)
			}

			report, err := VerifyForkLineageState(context.Background(), db)
			if err != nil {
				t.Fatal(err)
			}
			if report.Status != tc.want {
				t.Fatalf("Status = %q, want %q; report: %+v", report.Status, tc.want, report)
			}
			var wantSchemes []string
			if tc.oldMain {
				wantSchemes = []string{"bd-dn6", "2026-08 upmerge"}
			} else if tc.want != ForkLineageReconciled {
				wantSchemes = []string{"2026-08 upmerge"}
			}
			if !reflect.DeepEqual(report.PreMergeSchemes, wantSchemes) {
				t.Fatalf("PreMergeSchemes = %v, want %v", report.PreMergeSchemes, wantSchemes)
			}
			if !reflect.DeepEqual(report.Problems, tc.problems) {
				t.Fatalf("Problems = %v, want %v", report.Problems, tc.problems)
			}
			if tc.healedIgnored && (report.IgnoredVersion != 11 || report.IgnoredCursorMax != tc.ignoredMax || report.IgnoredCursorNote == "") {
				t.Fatalf("lost recorded/healed ignored distinction: %+v", report)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// expectReconciledLineageProbes scripts both chains' reconciled-range probes
// on a healthy store at this lineage's latest numbers (main 78, ignored 34).
func expectReconciledLineageProbes(mock sqlmock.Sqlmock) {
	expectMainReconciledLineageProbes(mock, true)
	expectIgnoredReconciledLineageProbes(mock, forkIgnoredRenumberedMax, true)
}

// expectMainReconciledLineageProbes scripts mainReconciledProbes in order: the
// fork's four rows at 75-78, upstream's row 67, the fork's four effects, then
// the lineage tail. externalRef is whether comments.external_ref is there.
func expectMainReconciledLineageProbes(mock sqlmock.Sqlmock, externalRef bool) {
	for _, v := range []int{75, 76, 77, 78, 67} {
		expectCursorRowProbe(mock, "schema_migrations", v, 1)
	}
	expectTableProbe(mock, "linear_label_snapshots", true)
	expectColumnProbe(mock, "comments", "external_ref", externalRef)
	expectColumnProbe(mock, "comments", "updated_at", true)
	expectTableProbe(mock, "attachments", true)
	expectLineageIndexProbe(mock, "comments", "idx_comments_external_ref")
	expectLineageIndexProbe(mock, "issues", "idx_issues_status_updated_at")
	expectLineageIndexProbe(mock, "issues", "idx_issues_defer_until")
	expectLineageDefaultProbe(mock, "events")
	expectLineageDefaultProbe(mock, "comments")
}

// expectIgnoredReconciledLineageProbes scripts ignoredReconciledProbes for a
// healed ignored reading of version: nothing below 20, the upstream rows 20
// and 21 and the wisp_events default from 20 on, and from 34 on the fork's
// rows 32-34, its two snapshot tables and upstream's wisps.current_revision.
// issueSnapshots is whether linear_issue_snapshots is there.
func expectIgnoredReconciledLineageProbes(mock sqlmock.Sqlmock, version int, issueSnapshots bool) {
	if version < 20 {
		return
	}
	for _, v := range []int{20, 21} {
		expectCursorRowProbe(mock, "ignored_schema_migrations", v, 1)
	}
	expectLineageDefaultProbe(mock, "wisp_events")
	if version < forkIgnoredRenumberedMax {
		return
	}
	for _, v := range []int{32, 33, 34} {
		expectCursorRowProbe(mock, "ignored_schema_migrations", v, 1)
	}
	expectTableProbe(mock, "linear_issue_snapshots", issueSnapshots)
	expectTableProbe(mock, "linear_project_snapshots", true)
	expectColumnProbe(mock, "wisps", "current_revision", true)
}

func expectLineageIndexProbe(mock sqlmock.Sqlmock, table, index string) {
	mock.ExpectQuery(`SELECT COUNT\(\*\) FROM INFORMATION_SCHEMA\.STATISTICS`).WithArgs(table, index).WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
}

func expectLineageDefaultProbe(mock sqlmock.Sqlmock, table string) {
	mock.ExpectQuery(`SELECT COLUMN_DEFAULT FROM INFORMATION_SCHEMA\.COLUMNS`).WithArgs(table, "id").WillReturnRows(sqlmock.NewRows([]string{"COLUMN_DEFAULT"}).AddRow(nil))
}

// Each missing planner-probed effect must prevent the next-write promise,
// including on the older bd-dn6 scheme and on the v1.4.0 main chain.
// Expectations use the recorded DDL independently of the production probe
// lists.
func TestVerifyForkLineageState_PreMergeEffects(t *testing.T) {
	type effect struct {
		table, column, desc string
	}
	upmergeMainEffects := []effect{
		{"linear_label_snapshots", "", "table linear_label_snapshots (fork 0070)"},
		{"comments", "external_ref", "column comments.external_ref (fork 0072)"},
		{"comments", "updated_at", "column comments.updated_at (fork 0072)"},
		{"attachments", "", "table attachments (fork 0073)"},
	}
	for _, tc := range []struct {
		name, cursor, migrations                        string
		mainMax, ignoredMax                             int
		oldMain, oldIgnored, upMain, upIgnored, v14Main bool
		effects                                         []effect
	}{
		{"upmerge main after row 55 clears bd-dn6", "schema_migrations", "70-73", 73, 0, false, false, true, false, false, upmergeMainEffects},
		{"upmerge ignored", "ignored_schema_migrations", "20-22", 50, 22, false, false, false, true, false, []effect{
			{"linear_issue_snapshots", "", "table linear_issue_snapshots (fork ignored 0020)"},
			{"linear_project_snapshots", "", "table linear_project_snapshots (fork ignored 0021)"},
			{"wisp_comments", "external_ref", "column wisp_comments.external_ref (fork ignored 0022)"},
		}},
		{"bd-dn6 main", "schema_migrations", "51-54", 54, 0, true, false, false, false, false, []effect{
			{"linear_label_snapshots", "", "table linear_label_snapshots (fork 0051)"},
			{"comments", "external_ref", "column comments.external_ref (fork 0053)"},
			{"comments", "updated_at", "column comments.updated_at (fork 0053)"},
			{"attachments", "", "table attachments (fork 0054)"},
		}},
		{"bd-dn6 ignored", "ignored_schema_migrations", "10-11", 50, 11, false, true, false, false, false, []effect{
			{"linear_issue_snapshots", "", "table linear_issue_snapshots (fork ignored 0010)"},
			{"linear_project_snapshots", "", "table linear_project_snapshots (fork ignored 0011)"},
		}},
		// The fork's v73 store before the v1.4.0 reconcile: the same four
		// fork effects under the same four rows, beside upstream's row 56.
		{"v1.4.0 main", "schema_migrations", "70-73", 73, 0, false, false, false, false, true, upmergeMainEffects},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for missing := -1; missing < len(tc.effects); missing++ {
				name := "all effects present"
				if missing >= 0 {
					name = "missing " + tc.effects[missing].desc
				}
				t.Run(name, func(t *testing.T) {
					db, mock, err := sqlmock.New()
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					expectCursorProbe(mock, "schema_migrations", true)
					expectMaxVersion(mock, "schema_migrations", tc.mainMax)
					expectCursorProbe(mock, "ignored_schema_migrations", true)
					expectMaxVersion(mock, "ignored_schema_migrations", tc.ignoredMax)
					if tc.ignoredMax > 0 {
						// No wisps table: the reading is healed to 0 and the
						// other sentinels are not asked.
						expectShowTable(mock, "wisps", false)
					}
					expectMaxVersion(mock, "ignored_schema_migrations", tc.ignoredMax)
					row73 := tc.upMain || tc.v14Main
					expectCursorRowProbe(mock, "schema_migrations", 54, boolCount(tc.oldMain || row73))
					expectCursorRowProbe(mock, "ignored_schema_migrations", 11, boolCount(tc.oldIgnored))
					if tc.oldMain || tc.oldIgnored || row73 {
						expectColumnProbe(mock, "issues", "lease_expires_at", false)
						// Later stores retain row 54 after upstream row 55 drops the lease columns.
						expectCursorRowProbe(mock, "schema_migrations", 55, boolCount(row73))
					}
					// The 2026-08 fingerprints, then the v1.4.0 ones.
					expectCursorRowProbe(mock, "schema_migrations", 73, boolCount(row73))
					if row73 {
						expectCursorRowProbe(mock, "schema_migrations", 56, boolCount(tc.v14Main))
					}
					expectCursorRowProbe(mock, "ignored_schema_migrations", 22, boolCount(tc.upIgnored))
					if tc.upIgnored {
						expectCursorRowProbe(mock, "ignored_schema_migrations", 14, 0)
					}
					expectPreV14MainFingerprint(mock, row73, tc.v14Main, false)
					expectCursorRowProbe(mock, "ignored_schema_migrations", 27, 0)
					for i, effect := range tc.effects {
						if effect.column == "" {
							expectTableProbe(mock, effect.table, i != missing)
						} else {
							expectColumnProbe(mock, effect.table, effect.column, i != missing)
						}
					}
					if row73 {
						expectPreUpmergeMainTailProbes(mock, "")
					}
					if tc.upIgnored {
						expectPreUpmergeIgnoredTailProbes(mock, "")
					}
					report, err := VerifyForkLineageState(context.Background(), db)
					if err != nil {
						t.Fatal(err)
					}
					want := ForkLineagePreMerge
					var problems []string
					if missing >= 0 {
						want = ForkLineageInconsistent
						problems = []string{fmt.Sprintf("%s records fork migrations %s but %s is missing; schema does not match the recorded cursor", tc.cursor, tc.migrations, tc.effects[missing].desc)}
					}
					if report.Status != want || !reflect.DeepEqual(report.Problems, problems) {
						t.Fatalf("report = %+v; want %s with Problems %v", report, want, problems)
					}
					if err := mock.ExpectationsWereMet(); err != nil {
						t.Fatal(err)
					}
				})
			}
		})
	}
}

func TestVerifyForkLineageState_NotApplicable(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	expectCursorProbe(mock, "schema_migrations", true)
	expectMaxVersion(mock, "schema_migrations", 50)
	expectCursorProbe(mock, "ignored_schema_migrations", true)
	expectMaxVersion(mock, "ignored_schema_migrations", 0)
	expectMaxVersion(mock, "ignored_schema_migrations", 0)
	expectCursorRowProbe(mock, "schema_migrations", 54, 0)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 11, 0)
	// Absent fingerprint rows short-circuit their complementary row probes.
	expectCursorRowProbe(mock, "schema_migrations", 73, 0)
	expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 0)
	expectNoV14UpmergeFingerprints(mock)
	report, err := VerifyForkLineageState(context.Background(), db)
	if err != nil {
		t.Fatal(err)
	}
	if report.Status != ForkLineageNotApplicable || len(report.PreMergeSchemes) != 0 || len(report.Problems) != 0 {
		t.Fatalf("report = %+v; want not applicable without schemes or problems", report)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

// A pre-merge chain cannot hide drift in the other, already-reconciled chain.
// "Reconciled" is this lineage's latest numbering: main 78 beside upstream's
// row 67, ignored 34 beside wisps.current_revision.
func TestVerifyForkLineageState_MixedChains(t *testing.T) {
	for _, tc := range []struct {
		name           string
		preMain        bool
		ignoredVersion int
		missing        string
	}{
		{"reconciled main missing column beside pre-upmerge ignored", false, 22, "column comments.external_ref (fork 0077)"},
		{"pre-upmerge main beside reconciled ignored missing table", true, 34, "table linear_issue_snapshots (fork ignored 0032)"},
		{"healthy reconciled main beside pre-upmerge ignored", false, 22, ""},
		{"healthy pre-upmerge main beside reconciled ignored", true, 34, ""},
		{"pre-upmerge main beside empty ignored cursor", true, 0, ""},
		{"pre-upmerge main beside ignored at first reconciled threshold", true, 20, ""},
		{"pre-upmerge main beside ignored inside upstream's range", true, 25, ""},
		{"pre-upmerge main beside ignored one below the fork's renumbered rows", true, 31, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mainMax := 78
			if tc.preMain {
				mainMax = 73
			}
			// Upstream's ignored 0027 (wisps.current_revision) and 0030
			// (wisp_id_tombstones) have run wherever the cursor is past them.
			expectLineageCursorReads(mock, mainMax, tc.ignoredVersion, tc.ignoredVersion >= 30, true)
			expectCursorRowProbe(mock, "schema_migrations", 54, 1)
			expectCursorRowProbe(mock, "ignored_schema_migrations", 11, 0)
			expectColumnProbe(mock, "issues", "lease_expires_at", false)
			expectCursorRowProbe(mock, "schema_migrations", 55, 1)
			expectCursorRowProbe(mock, "schema_migrations", 73, 1)
			expectCursorRowProbe(mock, "schema_migrations", 56, boolCount(!tc.preMain))
			if tc.ignoredVersion >= 22 {
				expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 1)
				expectCursorRowProbe(mock, "ignored_schema_migrations", 14, boolCount(tc.preMain))
			} else {
				expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 0)
			}
			expectPreV14MainFingerprint(mock, true, !tc.preMain, true)
			expectPreV14IgnoredFingerprint(mock, "ignored_schema_migrations", tc.ignoredVersion >= 27, true, true)
			if tc.preMain {
				expectTableProbe(mock, "linear_label_snapshots", true)
				expectColumnProbe(mock, "comments", "external_ref", true)
				expectColumnProbe(mock, "comments", "updated_at", true)
				expectTableProbe(mock, "attachments", true)
				expectPreUpmergeMainTailProbes(mock, "")
				expectIgnoredReconciledLineageProbes(mock, tc.ignoredVersion, tc.missing == "")
			} else {
				expectTableProbe(mock, "linear_issue_snapshots", true)
				expectTableProbe(mock, "linear_project_snapshots", true)
				expectColumnProbe(mock, "wisp_comments", "external_ref", true)
				expectPreUpmergeIgnoredTailProbes(mock, "")
				expectMainReconciledLineageProbes(mock, tc.missing == "")
			}
			report, err := VerifyForkLineageState(context.Background(), db)
			if err != nil {
				t.Fatal(err)
			}
			want := ForkLineagePreMerge
			var problems []string
			if tc.missing != "" {
				want = ForkLineageInconsistent
				problems = []string{tc.missing}
			}
			if report.Status != want || !reflect.DeepEqual(report.Problems, problems) {
				t.Fatalf("report = %+v; want %s with Problems %v", report, want, problems)
			}
			if !reflect.DeepEqual(report.PreMergeSchemes, []string{"2026-08 upmerge"}) {
				t.Fatalf("PreMergeSchemes = %v; want only 2026-08 upmerge", report.PreMergeSchemes)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// These expectations describe the tail additions independently of the
// production lists: the four fork rows a store recorded at 70-73, then the
// lineage tail. Planner probes with identical descriptions run only once.
func expectPreUpmergeMainTailProbes(mock sqlmock.Sqlmock, missing string) {
	for _, v := range []int{70, 71, 72, 73} {
		expectCursorRowProbe(mock, "schema_migrations", v, 1)
	}
	for _, index := range []struct{ table, name string }{
		{"comments", "idx_comments_external_ref"},
		{"issues", "idx_issues_status_updated_at"},
		{"issues", "idx_issues_defer_until"},
	} {
		count := 1
		if index.name == missing {
			count = 0
		}
		mock.ExpectQuery(`SELECT COUNT\(\*\) FROM INFORMATION_SCHEMA\.STATISTICS`).WithArgs(index.table, index.name).
			WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(count))
	}
	expectLineageDefaultProbe(mock, "events")
	expectLineageDefaultProbe(mock, "comments")
}

// expectPreUpmergeIgnoredTailProbes scripts the tail of a pre-upmerge ignored
// chain (recorded MAX 22): upstream's rows 20 and 21 and the wisp_events
// default. The fork's snapshot tables are the planner's own probes; the
// reconciled range no longer repeats them below 34.
func expectPreUpmergeIgnoredTailProbes(mock sqlmock.Sqlmock, missing string) {
	for _, v := range []int{20, 21} {
		expectCursorRowProbe(mock, "ignored_schema_migrations", v, 1)
	}
	var value any
	if missing == "wisp_events" {
		value = "uuid()"
	}
	mock.ExpectQuery(`SELECT COLUMN_DEFAULT FROM INFORMATION_SCHEMA\.COLUMNS`).WithArgs("wisp_events", "id").
		WillReturnRows(sqlmock.NewRows([]string{"COLUMN_DEFAULT"}).AddRow(value))
}

func TestVerifyForkLineageState_PreUpmergeTailEffects(t *testing.T) {
	for _, tc := range []struct {
		name, missing, problem string
		main                   bool
	}{
		{"missing upstream defer index", "idx_issues_defer_until", "index issues.idx_issues_defer_until (upstream 0052)", true},
		{"missing fork comment index", "idx_comments_external_ref", "index comments.idx_comments_external_ref (fork add_comment_external_ref)", true},
		{"healed ignored missing upstream default drop", "wisp_events", "wisp_events.id DEFAULT dropped (upstream ignored 0010)", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mainMax, ignoredMax := 50, 22
			if tc.main {
				mainMax, ignoredMax = 73, 0
			}
			// The pre-upmerge ignored chain has neither leases.granted_node
			// nor wisp_id_tombstones: its reading is healed to 11.
			expectLineageCursorReads(mock, mainMax, ignoredMax, false, false)
			if tc.main {
				expectCursorRowProbe(mock, "schema_migrations", 54, 1)
				expectCursorRowProbe(mock, "ignored_schema_migrations", 11, 0)
				expectColumnProbe(mock, "issues", "lease_expires_at", false)
				expectCursorRowProbe(mock, "schema_migrations", 55, 1)
				expectCursorRowProbe(mock, "schema_migrations", 73, 1)
				expectCursorRowProbe(mock, "schema_migrations", 56, 0)
				expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 0)
				expectPreV14MainFingerprint(mock, true, false, false)
				expectCursorRowProbe(mock, "ignored_schema_migrations", 27, 0)
				expectTableProbe(mock, "linear_label_snapshots", true)
				expectColumnProbe(mock, "comments", "external_ref", true)
				expectColumnProbe(mock, "comments", "updated_at", true)
				expectTableProbe(mock, "attachments", true)
				expectPreUpmergeMainTailProbes(mock, tc.missing)
			} else {
				expectCursorRowProbe(mock, "schema_migrations", 54, 0)
				expectCursorRowProbe(mock, "ignored_schema_migrations", 11, 0)
				expectCursorRowProbe(mock, "schema_migrations", 73, 0)
				expectCursorRowProbe(mock, "ignored_schema_migrations", 22, 1)
				expectCursorRowProbe(mock, "ignored_schema_migrations", 14, 0)
				expectNoV14UpmergeFingerprints(mock)
				expectTableProbe(mock, "linear_issue_snapshots", true)
				expectTableProbe(mock, "linear_project_snapshots", true)
				expectColumnProbe(mock, "wisp_comments", "external_ref", true)
				expectPreUpmergeIgnoredTailProbes(mock, tc.missing)
			}
			report, err := VerifyForkLineageState(context.Background(), db)
			if err != nil {
				t.Fatal(err)
			}
			if report.Status != ForkLineageInconsistent || !reflect.DeepEqual(report.Problems, []string{tc.problem}) {
				t.Fatalf("report = %+v; want inconsistent with %q", report, tc.problem)
			}
			if !tc.main && (report.IgnoredCursorMax != 22 || report.IgnoredVersion != 11) {
				t.Fatalf("lost recorded/healed cursor distinction: %+v", report)
			}
			if !reflect.DeepEqual(report.PreMergeSchemes, []string{"2026-08 upmerge"}) {
				t.Fatalf("lost upmerge scheme: %+v", report)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Every reconciled probe must be checked before PreMerge or explicitly
// classified here. Keep descriptions literal so new tail probes cannot hide
// behind migration-number ranges or a list generated from production code.
func TestPreMergeExpectedProbes_EnumerateReconciledTail(t *testing.T) {
	ctx := context.Background()
	// Main's fingerprints require MAX 73; they have no version-gated tail.
	mainUpmerge := preMergeMainExpectedProbes(ctx, nil, true)
	mainV14 := preV14MainExpectedProbes(ctx, nil)
	ignoredUpmerge := preMergeIgnoredExpectedProbes(ctx, nil, true, 22)
	mainLegacy := preMergeMainExpectedProbes(ctx, nil, false)
	ignoredLegacy := preMergeIgnoredExpectedProbes(ctx, nil, false, 11)

	// A store that recorded the fork's main files at 70-73 (the 2026-08 and
	// the pre-v1.4.0 shapes alike): the rows the next pass records, and the
	// same four effects under the numbers the store recorded them at.
	rows70to73Absent := map[string]string{
		"cursor row 0075 (fork create_linear_label_snapshots)":  "This store records it at 70; the next pass records 75.",
		"cursor row 0076 (fork linear_snapshots_dolt_ignore)":   "This store records it at 71; the next pass records 76.",
		"cursor row 0077 (fork add_comment_external_ref)":       "This store records it at 72; the next pass records 77.",
		"cursor row 0078 (fork create_attachments)":             "This store records it at 73; the next pass records 78.",
		"cursor row 0067 (upstream add_versioned_beads_schema)": "Upstream 0067 first runs after the fork's 70-73 rows are removed.",
	}
	rows70to73Renamed := map[string]string{
		"table linear_label_snapshots (fork 0075)": "table linear_label_snapshots (fork 0070)", // Same table, the number this store recorded.
		"column comments.external_ref (fork 0077)": "column comments.external_ref (fork 0072)", // Same column, the number this store recorded.
		"column comments.updated_at (fork 0077)":   "column comments.updated_at (fork 0072)",   // Same column, the number this store recorded.
		"table attachments (fork 0078)":            "table attachments (fork 0073)",            // Same table, the number this store recorded.
	}
	lateIgnored := map[string]string{
		"cursor row 0032 (fork ignored create_linear_issue_snapshots)":   "The pre-upmerge fork records this at 20; the next pass records 32.",
		"cursor row 0033 (fork ignored create_linear_project_snapshots)": "The pre-upmerge fork records this at 21; the next pass records 33.",
		"cursor row 0034 (fork ignored add_wisp_comment_external_ref)":   "The pre-upmerge fork records this at 22; the next pass records 34.",
		"column wisps.current_revision (upstream ignored 0027)":          "Upstream ignored 0027 first runs after the fork's 20-22 rows are removed.",
	}
	legacyMainAbsent := map[string]string{
		"cursor row 0075 (fork create_linear_label_snapshots)":                     "bd-dn6 records this at 51; the next pass records 75.",
		"cursor row 0076 (fork linear_snapshots_dolt_ignore)":                      "bd-dn6 records this at 52; the next pass records 76.",
		"cursor row 0077 (fork add_comment_external_ref)":                          "bd-dn6 records this at 53; the next pass records 77.",
		"cursor row 0078 (fork create_attachments)":                                "bd-dn6 records this at 54; the next pass records 78.",
		"cursor row 0067 (upstream add_versioned_beads_schema)":                    "Upstream 0067 first runs after the fork's 51-54 rows are removed.",
		"index comments.idx_comments_external_ref (fork add_comment_external_ref)": "The legacy planner does not require it; the fork's guarded file creates it on the next pass.",
		"index issues.idx_issues_status_updated_at (upstream 0052)":                "Upstream 0052 first runs after the fork's 51-54 rows are removed.",
		"index issues.idx_issues_defer_until (upstream 0052)":                      "Upstream 0052 first runs after the fork's 51-54 rows are removed.",
		"events.id DEFAULT dropped (upstream 0051)":                                "Upstream 0051 first runs after the fork's 51-54 rows are removed.",
		"comments.id DEFAULT dropped (upstream 0051)":                              "Upstream 0051 first runs after the fork's 51-54 rows are removed.",
	}
	legacyIgnoredAbsent := map[string]string{
		"cursor row 0020 (ignored chain)":                                "bd-dn6 has only reached ignored 11; upstream 20 is applied after the rewrite.",
		"cursor row 0021 (ignored chain)":                                "bd-dn6 has only reached ignored 11; upstream 21 is applied after the rewrite.",
		"wisp_events.id DEFAULT dropped (upstream ignored 0010)":         "Upstream ignored 0010 first runs after the fork's 10-11 rows are removed.",
		"cursor row 0032 (fork ignored create_linear_issue_snapshots)":   "bd-dn6 records this at 10; the next pass records 32.",
		"cursor row 0033 (fork ignored create_linear_project_snapshots)": "bd-dn6 records this at 11; the next pass records 33.",
		"cursor row 0034 (fork ignored add_wisp_comment_external_ref)":   "The legacy fork has no ignored comment-ref migration; 34 runs on the next pass.",
		"column wisps.current_revision (upstream ignored 0027)":          "Upstream ignored 0027 first runs after the fork's 10-11 rows are removed.",
	}
	snapshotTablesRenamed := func(issue, project string) map[string]string {
		return map[string]string{
			"table linear_issue_snapshots (fork ignored 0032)":   issue,   // Same table, the number this store recorded.
			"table linear_project_snapshots (fork ignored 0033)": project, // Same table, the number this store recorded.
		}
	}
	for _, tc := range []struct {
		name            string
		expected        []preMergeExpectedProbe
		tail, planner   []lineageEffectProbe
		absent, renamed map[string]string
	}{
		{"upmerge main 73", mainUpmerge, mainReconciledProbes(ctx, nil), nil, rows70to73Absent, rows70to73Renamed},
		{"v1.4.0 main 73", mainV14, mainReconciledProbes(ctx, nil), nil, rows70to73Absent, rows70to73Renamed},
		{"upmerge ignored recorded 22", ignoredUpmerge, ignoredReconciledProbes(ctx, nil, forkIgnoredRenumberedMax), nil, lateIgnored,
			snapshotTablesRenamed("table linear_issue_snapshots (fork ignored 0020)", "table linear_project_snapshots (fork ignored 0021)")},
		{"bd-dn6 main 54", mainLegacy, mainReconciledProbes(ctx, nil), forkMainEffectProbes(ctx, nil), legacyMainAbsent, map[string]string{
			"table linear_label_snapshots (fork 0075)": "table linear_label_snapshots (fork 0051)", // Same table, original fork number.
			"column comments.external_ref (fork 0077)": "column comments.external_ref (fork 0053)", // Same column, original fork number.
			"column comments.updated_at (fork 0077)":   "column comments.updated_at (fork 0053)",   // Same column, original fork number.
			"table attachments (fork 0078)":            "table attachments (fork 0054)",            // Same table, original fork number.
		}},
		{"bd-dn6 ignored 11", ignoredLegacy, ignoredReconciledProbes(ctx, nil, forkIgnoredRenumberedMax), forkIgnoredEffectProbes(ctx, nil), legacyIgnoredAbsent,
			snapshotTablesRenamed("table linear_issue_snapshots (fork ignored 0010)", "table linear_project_snapshots (fork ignored 0011)")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expected := make(map[string]bool)
			var gotDescs, plannerDescs []string
			for _, probe := range tc.expected {
				if expected[probe.desc] {
					t.Errorf("duplicate expected probe %q", probe.desc)
				}
				expected[probe.desc] = true
				gotDescs = append(gotDescs, probe.desc)
			}
			if tc.planner != nil {
				for _, probe := range tc.planner {
					plannerDescs = append(plannerDescs, probe.desc)
				}
				if !reflect.DeepEqual(gotDescs, plannerDescs) {
					t.Fatalf("bd-dn6 expected set = %v; want exactly planner order %v", gotDescs, plannerDescs)
				}
			}
			tail := make(map[string]bool)
			for _, probe := range tc.tail {
				tail[probe.desc] = true
				classes := 0
				if expected[probe.desc] {
					classes++
				}
				if reason, ok := tc.absent[probe.desc]; ok {
					classes++
					if reason == "" {
						t.Errorf("missing reason for %q", probe.desc)
					}
				}
				if old, ok := tc.renamed[probe.desc]; ok {
					classes++
					if !expected[old] {
						t.Errorf("renamed probe %q has no legacy probe %q", probe.desc, old)
					}
				}
				if classes != 1 {
					t.Errorf("tail probe %q has %d classifications; want exactly one", probe.desc, classes)
				}
			}
			for desc := range tc.absent {
				if !tail[desc] {
					t.Errorf("stale absent-probe allowlist entry %q", desc)
				}
			}
			for desc := range tc.renamed {
				if !tail[desc] {
					t.Errorf("stale renamed-probe entry %q", desc)
				}
			}
		})
	}
}
