package schema

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"
)

// TestColumnExistsProbesTheOneTable pins what a columnExists call sends: the
// session's current database, the SHOW TABLES listing, and SHOW COLUMNS of the
// one table, never a count over INFORMATION_SCHEMA.COLUMNS (which Dolt answers
// by walking the column catalog of every database on the server). The matcher
// is exact, so any other statement, or any statement out of order, fails the
// case.
func TestColumnExistsProbesTheOneTable(t *testing.T) {
	type step struct {
		query string
		rows  *sqlmock.Rows
		err   error
	}
	database := func(name any) step {
		return step{"SELECT DATABASE()", sqlmock.NewRows([]string{"DATABASE()"}).AddRow(name), nil}
	}
	tables := func(names ...string) step {
		rows := sqlmock.NewRows([]string{"Tables_in_beads"})
		for _, n := range names {
			rows.AddRow(n)
		}
		return step{"SHOW TABLES", rows, nil}
	}
	// quoted is the table exactly as the statement must name it: in backticks,
	// with any backtick inside doubled.
	columns := func(quoted string, fields ...string) step {
		return step{"SHOW COLUMNS FROM " + quoted, showColumnsRows(fields...), nil}
	}
	columnsFail := func(quoted string, err error) step {
		return step{query: "SHOW COLUMNS FROM " + quoted, err: err}
	}

	for _, tc := range []struct {
		name          string
		table, column string
		inTx          bool
		steps         []step
		want          bool
		wantErr       bool
	}{
		{
			name: "present column", table: "issues", column: "lease_expires_at",
			steps: []step{database("beads"), tables("events", "issues"), columns("`issues`", "id", "lease_expires_at")},
			want:  true,
		},
		{
			name: "absent column", table: "issues", column: "lease_expires_at",
			steps: []step{database("beads"), tables("events", "issues"), columns("`issues`", "id", "title")},
			want:  false,
		},
		{
			// The retired count matched COLUMN_NAME case-insensitively.
			name: "column stored in another letter case", table: "issues", column: "lease_expires_at",
			steps: []step{database("beads"), tables("issues"), columns("`issues`", "id", "Lease_Expires_At")},
			want:  true,
		},
		{
			// '_' is a single-character wildcard under LIKE; the count compared
			// with '=', so a lookalike is not the column.
			name: "lookalike that only LIKE would match", table: "issues", column: "lease_expires_at",
			steps: []step{database("beads"), tables("issues"), columns("`issues`", "id", "leaseXexpires_at")},
			want:  false,
		},
		{
			// SHOW COLUMNS on a missing table is a failing statement; it is
			// never sent.
			name: "absent table sends no SHOW COLUMNS", table: "wisp_comments", column: "external_ref",
			steps: []step{database("beads"), tables("comments", "issues")},
			want:  false,
		},
		{
			// The listing is read with '=' too: a table only a '_' wildcard
			// would match is absent, so SHOW COLUMNS is never sent.
			name: "table lookalike that only LIKE would match", table: "t_a_b", column: "c",
			steps: []step{database("beads"), tables("txaxb")},
			want:  false,
		},
		{
			name: "table listed in another letter case", table: "issues", column: "id",
			steps: []step{database("beads"), tables("ISSUES"), columns("`issues`", "id")},
			want:  true,
		},
		{
			// The count read DATABASE() as NULL and answered 0; SHOW TABLES
			// would fail here, so nothing else is sent.
			name: "no database selected sends nothing else", table: "issues", column: "id",
			steps: []step{database(nil)},
			want:  false,
		},
		{
			name: "inside a transaction", table: "issues", column: "lease_expires_at", inTx: true,
			steps: []step{database("beads"), tables("issues"), columns("`issues`", "lease_expires_at")},
			want:  true,
		},
		{
			name: "a failing listing is returned", table: "issues", column: "id",
			steps:   []step{database("beads"), {query: "SHOW TABLES", err: errors.New("listing failed")}},
			wantErr: true,
		},
		{
			// Unquoted, SHOW COLUMNS FROM select is a syntax error (1105).
			name: "a reserved word is quoted", table: "select", column: "x",
			steps: []step{database("beads"), tables("select"), columns("`select`", "x")},
			want:  true,
		},
		{
			name: "a name holding % is quoted", table: "t%pct", column: "c",
			steps: []step{database("beads"), tables("t%pct"), columns("`t%pct`", "c")},
			want:  true,
		},
		{
			// A backtick inside the name is doubled, so it cannot end the
			// quotes early.
			name: "a backtick in the name is doubled", table: "a`b", column: "x",
			steps: []step{database("beads"), tables("a`b"), columns("`a``b`", "x")},
			want:  true,
		},
		{
			// Unquoted, a.b would name table b of database a. Quoted, it is
			// the table the listing found here, as the count's TABLE_NAME = ?
			// matched it.
			name: "a dotted name is one table of this database", table: "a.b", column: "x",
			steps: []step{database("beads"), tables("a.b"), columns("`a.b`", "x")},
			want:  true,
		},
		{
			// Another connection dropped the table after the listing found it.
			// The count answered 0 then, and showColumnExists reads the same
			// error as absent.
			name: "a table dropped after the listing reads as absent", table: "issues", column: "id",
			steps: []step{database("beads"), tables("issues"),
				columnsFail("`issues`", &mysql.MySQLError{Number: 1146, Message: "table not found: issues"})},
			want: false,
		},
		{
			name: "any other SHOW COLUMNS failure is returned", table: "issues", column: "id",
			steps: []step{database("beads"), tables("issues"),
				columnsFail("`issues`", &mysql.MySQLError{Number: 1105, Message: "something else"})},
			wantErr: true,
		},
		{
			// The session's database was dropped by another connection:
			// DATABASE() still names it and the listing fails with 1049. That
			// error is returned on purpose (see columnExists).
			name: "a listing of a dropped database is returned", table: "issues", column: "id",
			steps: []step{database("gone"),
				{query: "SHOW TABLES", err: &mysql.MySQLError{Number: 1049, Message: "database not found: gone"}}},
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			if err != nil {
				t.Fatalf("sqlmock.New: %v", err)
			}
			defer db.Close()

			var conn DBConn = db
			var tx *sql.Tx
			if tc.inTx {
				mock.ExpectBegin()
			}
			for _, s := range tc.steps {
				q := mock.ExpectQuery(s.query)
				if s.err != nil {
					q.WillReturnError(s.err)
				} else {
					q.WillReturnRows(s.rows)
				}
			}
			if tc.inTx {
				mock.ExpectCommit()
				tx, err = db.Begin()
				if err != nil {
					t.Fatalf("begin: %v", err)
				}
				conn = tx
			}

			got, err := columnExists(context.Background(), conn, tc.table, tc.column)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("columnExists(%s, %s) = %t, nil; want the listing's error", tc.table, tc.column, got)
				}
			} else {
				if err != nil {
					t.Fatalf("columnExists(%s, %s): %v", tc.table, tc.column, err)
				}
				if got != tc.want {
					t.Fatalf("columnExists(%s, %s) = %t, want %t", tc.table, tc.column, got, tc.want)
				}
			}
			if tx != nil {
				if err := tx.Commit(); err != nil {
					t.Fatalf("commit: %v", err)
				}
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatalf("statements sent differ from the probe: %v", err)
			}
		})
	}
}

// retiredColumnCount is the probe columnExists used to send, kept here as the
// reference its answers are held to.
func retiredColumnCount(ctx context.Context, db DBConn, table, column string) (bool, error) {
	var count int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM INFORMATION_SCHEMA.COLUMNS
		 WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? AND COLUMN_NAME = ?`,
		table, column).Scan(&count); err != nil {
		return false, err
	}
	return count > 0, nil
}

// dropBeforeShowColumns is a DBConn that runs drop once, just before it sends
// the first SHOW COLUMNS: another connection dropping the table (or its
// database, or a right to read it) between columnExists's listing and its
// SHOW COLUMNS.
type dropBeforeShowColumns struct {
	DBConn
	drop    func() error
	dropped bool
}

func (d *dropBeforeShowColumns) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if !d.dropped && strings.HasPrefix(query, "SHOW COLUMNS FROM ") {
		d.dropped = true
		if err := d.drop(); err != nil {
			return nil, fmt.Errorf("running the drop before SHOW COLUMNS: %w", err)
		}
	}
	return d.DBConn.QueryContext(ctx, query, args...)
}

// TestColumnExistsAnswersAsTheRetiredCountOnSQLServer holds columnExists to the
// INFORMATION_SCHEMA count it replaced, on a real Dolt sql-server, for every
// shape a caller can meet: a present column, an absent column, an absent
// table, names holding '_' or '%' (a column's or a table's), names in another
// letter case, table names that only work quoted (a reserved word, backticks
// inside the name or at either edge of it, a dot, a space, a hyphen, a quote,
// a backslash), a view, and every (table, column) pair this package's callers
// pass; on a pooled handle, on a pinned session, inside a transaction that
// commits and one that rolls back, on a session holding the migration lock,
// on a session with no database selected, and on the session of a user that
// may read only some tables. It also shows that probing an absent table
// leaves the session able to see that table once another connection creates
// it, that the probe of a table inside a transaction neither fails it, nor
// commits it early, nor changes what it keeps, that temporary tables answer
// as the count does, and that a table another connection drops between the
// listing and SHOW COLUMNS answers false with no error, as the count did. The
// answers that differ from the count (see columnExists) are pinned too: on a
// session whose database another connection dropped, before the probe or
// between its statements; on a view inside a transaction that rolls back; on
// a view whose base table was dropped; and on a table whose right to read it
// is revoked between the listing and SHOW COLUMNS.
func TestColumnExistsAnswersAsTheRetiredCountOnSQLServer(t *testing.T) {
	ctx := context.Background()
	port := startScratchDoltServer(t)
	pool := openScratchDatabase(t, ctx, port, "column_probe")
	// A second database holding table tbl. Unquoted, SHOW COLUMNS FROM
	// dotdb.tbl would list that table, not column_probe's table "dotdb.tbl".
	other := openScratchDatabase(t, ctx, port, "dotdb")
	if _, err := other.ExecContext(ctx, "CREATE TABLE tbl (y INT)"); err != nil {
		t.Fatalf("create dotdb.tbl: %v", err)
	}
	for _, stmt := range []string{
		"CREATE TABLE issues (id VARCHAR(32) PRIMARY KEY, lease_expires_at DATETIME, Mixed_Case INT)",
		"CREATE TABLE abc (abcxdef INT)",
		"CREATE TABLE UpperT (x INT)",
		"CREATE TABLE t_pct (foo_bar INT, `col%x` INT)",
		"CREATE TABLE `t%pct` (c INT)",
		"CREATE TABLE `select` (x INT)",
		"CREATE TABLE `order` (x INT)",
		"CREATE TABLE `a``b` (x INT)",
		"CREATE TABLE `dotdb.tbl` (x INT)",
		// '_' in a table name is no wildcard: t_a_b and txaxb are two tables.
		"CREATE TABLE t_a_b (c INT)",
		"CREATE TABLE txaxb (d INT)",
		// Backticks apart, together and at either edge (a`b`c, a``b, `lead,
		// trail`, `edge`), and other characters only a quoted name holds.
		"CREATE TABLE `a``b``c` (x INT)",
		"CREATE TABLE `a````b` (x INT)",
		"CREATE TABLE ```lead` (x INT)",
		"CREATE TABLE `trail``` (x INT)",
		"CREATE TABLE ```edge``` (x INT)",
		"CREATE TABLE `my table` (x INT)",
		"CREATE TABLE `my-table` (x INT)",
		"CREATE TABLE `a'b` (x INT)",
		"CREATE TABLE `a\"b` (x INT)",
		"CREATE TABLE `a\\b` (x INT)",
		"CREATE VIEW v_issues AS SELECT id, lease_expires_at FROM issues",
		"CREATE TABLE shadow_t (base_col INT)",
		// The other tables this package's callers probe.
		"CREATE TABLE events (id VARCHAR(36))",
		"CREATE TABLE comments (id VARCHAR(36), external_ref VARCHAR(255), updated_at DATETIME)",
		"CREATE TABLE issue_snapshots (id VARCHAR(36))",
		"CREATE TABLE compaction_snapshots (id VARCHAR(36))",
		"CREATE TABLE dependencies (id VARCHAR(36))",
		"CREATE TABLE wisp_dependencies (id VARCHAR(36))",
		"CREATE TABLE wisps (id VARCHAR(36), current_revision INT)",
		"CREATE TABLE wisp_comments (id VARCHAR(36), external_ref VARCHAR(255))",
	} {
		if _, err := pool.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	type columnCase struct {
		table, column string
		want          bool
	}
	cases := []columnCase{
		{"issues", "lease_expires_at", true},
		{"issues", "id", true},
		{"issues", "absent_column", false},
		{"absent_table", "id", false},
		{"abc", "abc_def", false}, // '_' compared exactly: abcxdef is not it
		{"issues", "LEASE_EXPIRES_AT", true},
		{"issues", "mixed_case", true}, // stored as Mixed_Case
		{"issues", "Mixed_Case", true},
		{"ISSUES", "lease_expires_at", true},
		{"uppert", "x", true}, // stored as UpperT
		{"UpperT", "X", true},
		{"t_pct", "col%x", true},
		{"t_pct", "foo%", false},    // '%' compared exactly: foo_bar is not it
		{"t_pct", "col123x", false}, // nor does col%x match as a pattern
		{"t%pct", "c", true},
		{"t123pct", "c", false},
		{"select", "x", true}, // reserved words
		{"SELECT", "X", true},
		{"order", "x", true},
		{"a`b", "x", true},
		{"dotdb.tbl", "x", true},  // column_probe's table "dotdb.tbl",
		{"dotdb.tbl", "y", false}, // not table tbl of database dotdb
		// '_' in a table name compared exactly: t_a_b is not txaxb.
		{"t_a_b", "c", true},
		{"t_a_b", "d", false},
		{"txaxb", "d", true},
		{"txaxb", "c", false},
		// Backticks apart, together and at either edge, then other
		// characters only a quoted name holds.
		{"a`b`c", "x", true},
		{"a`b`c", "y", false},
		{"a``b", "x", true},
		{"`lead", "x", true},
		{"trail`", "x", true},
		{"`edge`", "x", true},
		{"my table", "x", true},
		{"my table", "y", false},
		{"my-table", "x", true},
		{"a'b", "x", true},
		{"a\"b", "x", true},
		{"a\\b", "x", true},
		{"a\\b", "y", false},
		{"v_issues", "lease_expires_at", true},
		{"v_issues", "absent_column", false},
		// Every (table, column) pair this package's callers pass.
		{"events", "id", true},
		{"comments", "id", true},
		{"comments", "updated_at", true},
		{"comments", "external_ref", true},
		{"issue_snapshots", "id", true},
		{"compaction_snapshots", "id", true},
		{"dependencies", "id", true},
		{"wisp_dependencies", "id", true},
		{"wisps", "current_revision", true},
		{"wisp_comments", "external_ref", true},
		{"issues", "hook_bead", false},
		{"issues", "role_bead", false},
		{"issues", "agent_state", false},
		{"issues", "last_activity", false},
		{"issues", "role_type", false},
		{"issues", "rig", false},
	}
	// noView is every case but the view's. On Dolt 2.6.0, SHOW COLUMNS of a
	// view commits an open transaction (see columnExists), so the two
	// transaction subtests leave the view out, and its own subtest pins that.
	noView := cases[:0:0]
	for _, c := range cases {
		if c.table != "v_issues" {
			noView = append(noView, c)
		}
	}
	checkCases := func(t *testing.T, surface string, db DBConn, cases []columnCase) {
		t.Helper()
		for _, c := range cases {
			got, err := columnExists(ctx, db, c.table, c.column)
			old, oldErr := retiredColumnCount(ctx, db, c.table, c.column)
			if err != nil || oldErr != nil || got != old || got != c.want {
				t.Errorf("%s: %s.%s: columnExists=(%t, %v), retired count=(%t, %v), want (%t, nil)",
					surface, c.table, c.column, got, err, old, oldErr, c.want)
			}
		}
	}
	check := func(t *testing.T, surface string, db DBConn) {
		t.Helper()
		checkCases(t, surface, db, cases)
	}

	t.Run("pooled handle", func(t *testing.T) { check(t, "pool", pool) })

	t.Run("pinned session", func(t *testing.T) {
		conn, err := pool.Conn(ctx)
		if err != nil {
			t.Fatalf("conn: %v", err)
		}
		defer conn.Close()
		check(t, "conn", conn)
	})

	t.Run("inside a transaction", func(t *testing.T) {
		// seen counts the transaction's row from another connection.
		seen := func(t *testing.T) int {
			t.Helper()
			var n int
			if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM issues WHERE id = 'written-in-tx'").Scan(&n); err != nil {
				t.Fatalf("read back: %v", err)
			}
			return n
		}
		tx, err := pool.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO issues (id) VALUES ('written-in-tx')"); err != nil {
			_ = tx.Rollback()
			t.Fatalf("insert: %v", err)
		}
		// Every case but the view's (noView).
		checkCases(t, "tx", tx, noView)
		// No probe committed the transaction: its row is not seen before
		// tx.Commit, and is after it.
		if n := seen(t); n != 0 {
			_ = tx.Rollback()
			t.Fatalf("the transaction's row before commit, after the probes: %d, want 0", n)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit after the probes: %v", err)
		}
		if n := seen(t); n != 1 {
			t.Fatalf("the transaction's row after commit: %d, want 1", n)
		}
	})

	t.Run("no database selected", func(t *testing.T) {
		nodb, err := sql.Open("mysql", fmt.Sprintf("root@tcp(127.0.0.1:%d)/?parseTime=true&multiStatements=true", port))
		if err != nil {
			t.Fatalf("open: %v", err)
		}
		defer nodb.Close()
		for _, c := range cases {
			got, err := columnExists(ctx, nodb, c.table, c.column)
			if err != nil {
				t.Fatalf("columnExists(%s, %s) with no database: %v", c.table, c.column, err)
			}
			old, err := retiredColumnCount(ctx, nodb, c.table, c.column)
			if err != nil {
				t.Fatalf("retired count (%s, %s) with no database: %v", c.table, c.column, err)
			}
			if got || old {
				t.Errorf("no database: %s.%s: columnExists=%t, retired count=%t, want false",
					c.table, c.column, got, old)
			}
		}
	})

	t.Run("an absent table created afterwards is seen on the same session", func(t *testing.T) {
		conn, err := pool.Conn(ctx)
		if err != nil {
			t.Fatalf("conn: %v", err)
		}
		defer conn.Close()
		if got, err := columnExists(ctx, conn, "created_later", "z"); err != nil || got {
			t.Fatalf("before the table exists: %t, %v; want false, nil", got, err)
		}
		if _, err := pool.ExecContext(ctx, "CREATE TABLE created_later (z INT)"); err != nil {
			t.Fatalf("create on another connection: %v", err)
		}
		got, err := columnExists(ctx, conn, "created_later", "z")
		if err != nil {
			t.Fatalf("after the table exists: %v", err)
		}
		old, err := retiredColumnCount(ctx, conn, "created_later", "z")
		if err != nil {
			t.Fatalf("retired count after the table exists: %v", err)
		}
		if !got || !old {
			t.Fatalf("after another connection created the table: columnExists=%t, retired count=%t, want true",
				got, old)
		}
	})

	t.Run("inside a transaction that rolls back", func(t *testing.T) {
		// Every case but the view's (noView), which the next subtest takes.
		tx, err := pool.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO issues (id) VALUES ('rolled-back-in-tx')"); err != nil {
			_ = tx.Rollback()
			t.Fatalf("insert: %v", err)
		}
		checkCases(t, "tx rolled back", tx, noView)
		if err := tx.Rollback(); err != nil {
			t.Fatalf("rollback after the probes: %v", err)
		}
		// None of the probe's statements committed the transaction.
		var n int
		if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM issues WHERE id = 'rolled-back-in-tx'").Scan(&n); err != nil {
			t.Fatalf("read back: %v", err)
		}
		if n != 0 {
			t.Fatalf("the transaction's row after rollback: %d, want 0", n)
		}
	})

	t.Run("a view inside a transaction that rolls back", func(t *testing.T) {
		// rolledBack runs probe inside a transaction that wrote id, rolls it
		// back, and counts the rows id left behind.
		rolledBack := func(id string, probe func(tx *sql.Tx) (bool, error)) (bool, int) {
			t.Helper()
			tx, err := pool.BeginTx(ctx, nil)
			if err != nil {
				t.Fatalf("begin: %v", err)
			}
			if _, err := tx.ExecContext(ctx, "INSERT INTO issues (id) VALUES (?)", id); err != nil {
				_ = tx.Rollback()
				t.Fatalf("insert: %v", err)
			}
			got, err := probe(tx)
			if err != nil {
				_ = tx.Rollback()
				t.Fatalf("probe of the view: %v", err)
			}
			if err := tx.Rollback(); err != nil {
				t.Fatalf("rollback after the probe: %v", err)
			}
			var n int
			if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM issues WHERE id = ?", id).Scan(&n); err != nil {
				t.Fatalf("read back: %v", err)
			}
			return got, n
		}
		old, oldKept := rolledBack("view-count-in-tx", func(tx *sql.Tx) (bool, error) {
			return retiredColumnCount(ctx, tx, "v_issues", "lease_expires_at")
		})
		got, kept := rolledBack("view-probe-in-tx", func(tx *sql.Tx) (bool, error) {
			return columnExists(ctx, tx, "v_issues", "lease_expires_at")
		})
		if !old || !got {
			t.Fatalf("the view's column: columnExists=%t, retired count=%t, want true", got, old)
		}
		if oldKept != 0 {
			t.Fatalf("the retired count inside a rolled-back transaction: its write left %d rows, want 0", oldKept)
		}
		// The second answer kept apart from the count (see columnExists): on
		// Dolt 2.6.0, SHOW COLUMNS of a view commits the open transaction,
		// quoted or not, so the rollback finds the write already committed.
		if kept != 1 {
			t.Fatalf("columnExists on a view inside a rolled-back transaction: its write left %d rows; "+
				"this pin expects 1, as Dolt 2.6.0 commits on SHOW COLUMNS of a view. If the server no longer does, "+
				"give the two transaction subtests every case (drop noView) and drop the sentence from "+
				"columnExists's comment", kept)
		}
	})

	t.Run("on a session holding the migration lock", func(t *testing.T) {
		conn := pinConn(t, ctx, pool)
		lockName := MigrationLockName("column_probe")
		if err := AcquireMigrationLock(ctx, conn, lockName); err != nil {
			t.Fatalf("acquire the migration lock: %v", err)
		}
		var id int64
		if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&id); err != nil {
			t.Fatalf("connection id: %v", err)
		}
		check(t, "locked session", conn)
		var holder sql.NullInt64
		if err := conn.QueryRowContext(ctx, "SELECT IS_USED_LOCK(?)", lockName).Scan(&holder); err != nil {
			t.Fatalf("lock holder after the probes: %v", err)
		}
		if !holder.Valid || holder.Int64 != id {
			t.Errorf("after the probes the migration lock is held by %v, want this session (%d)", holder, id)
		}
		if err := ReleaseMigrationLock(conn, lockName); err != nil {
			t.Fatalf("release the migration lock after the probes: %v", err)
		}
	})

	t.Run("temporary tables", func(t *testing.T) {
		// A temporary table lives on its one session, and shadow_t's hides
		// the base table of that name there.
		conn := pinConn(t, ctx, pool)
		for _, stmt := range []string{
			"CREATE TEMPORARY TABLE tmp_only (tmp_col INT)",
			"CREATE TEMPORARY TABLE shadow_t (tmp_col INT)",
		} {
			if _, err := conn.ExecContext(ctx, stmt); err != nil {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
		for _, c := range []struct{ table, column string }{
			{"tmp_only", "tmp_col"},
			{"shadow_t", "base_col"},
			{"shadow_t", "tmp_col"},
		} {
			got, err := columnExists(ctx, conn, c.table, c.column)
			old, oldErr := retiredColumnCount(ctx, conn, c.table, c.column)
			if err != nil || oldErr != nil || got != old {
				t.Errorf("temporary %s.%s: columnExists=(%t, %v), retired count=(%t, %v)",
					c.table, c.column, got, err, old, oldErr)
			}
			t.Logf("temporary %s.%s: columnExists=%t, retired count=%t", c.table, c.column, got, old)
		}
	})

	t.Run("a table dropped between the listing and SHOW COLUMNS", func(t *testing.T) {
		if _, err := pool.ExecContext(ctx, "CREATE TABLE dropped_midway (z INT)"); err != nil {
			t.Fatalf("create: %v", err)
		}
		conn := pinConn(t, ctx, pool)
		racing := &dropBeforeShowColumns{DBConn: conn, drop: func() error {
			// pool hands out another connection than the pinned one.
			_, err := pool.ExecContext(ctx, "DROP TABLE dropped_midway")
			return err
		}}
		got, err := columnExists(ctx, racing, "dropped_midway", "z")
		if !racing.dropped {
			t.Fatalf("the probe sent no SHOW COLUMNS, so nothing was dropped between its statements")
		}
		if err != nil || got {
			t.Fatalf("table dropped after the listing: columnExists=(%t, %v), want (false, nil)", got, err)
		}
		old, oldErr := retiredColumnCount(ctx, conn, "dropped_midway", "z")
		if oldErr != nil || old {
			t.Fatalf("retired count after the drop: (%t, %v), want (false, nil)", old, oldErr)
		}
	})

	t.Run("a session whose database another connection dropped", func(t *testing.T) {
		gone := openScratchDatabase(t, ctx, port, "dropped_db")
		for _, stmt := range []string{
			"CREATE TABLE issues (id VARCHAR(32), lease_expires_at DATETIME)",
			"CREATE TABLE schema_migrations (version INT)",
			"INSERT INTO schema_migrations VALUES (54)",
		} {
			if _, err := gone.ExecContext(ctx, stmt); err != nil {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
		conn := pinConn(t, ctx, gone)
		if _, err := pool.ExecContext(ctx, "DROP DATABASE dropped_db"); err != nil {
			t.Fatalf("drop the session's database from another connection: %v", err)
		}

		old, oldErr := retiredColumnCount(ctx, conn, "issues", "lease_expires_at")
		if oldErr != nil || old {
			t.Fatalf("retired count on the dropped database: (%t, %v), want (false, nil)", old, oldErr)
		}
		// The one answer kept apart from the count: DATABASE() still names
		// the dropped database, and the listing's Error 1049 is returned.
		got, err := columnExists(ctx, conn, "issues", "lease_expires_at")
		var myErr *mysql.MySQLError
		if got || !errors.As(err, &myErr) || myErr.Number != 1049 {
			t.Fatalf("columnExists on the dropped database: (%t, %v), want false and Error 1049", got, err)
		}
		// The cursor read the lineage callers send ahead of this probe fails
		// the same way there.
		var cursorErr *mysql.MySQLError
		if has54, err := cursorRowExists(ctx, conn, "schema_migrations", 54); has54 ||
			!errors.As(err, &cursorErr) || cursorErr.Number != 1049 {
			t.Fatalf("the cursor read on the dropped database: (%t, %v), want false and Error 1049", has54, err)
		}
	})

	t.Run("a database dropped between the listing and SHOW COLUMNS", func(t *testing.T) {
		racingDB := openScratchDatabase(t, ctx, port, "dropped_midway_db")
		if _, err := racingDB.ExecContext(ctx, "CREATE TABLE t1 (c INT)"); err != nil {
			t.Fatalf("create: %v", err)
		}
		conn := pinConn(t, ctx, racingDB)
		racing := &dropBeforeShowColumns{DBConn: conn, drop: func() error {
			_, err := pool.ExecContext(ctx, "DROP DATABASE dropped_midway_db")
			return err
		}}
		got, err := columnExists(ctx, racing, "t1", "c")
		if !racing.dropped {
			t.Fatalf("the probe sent no SHOW COLUMNS, so nothing was dropped between its statements")
		}
		// The dropped database's Error 1049, kept apart from the count as in
		// the subtest before: SHOW COLUMNS fails with it, not with 1146, so it
		// is returned, not read as an absent table.
		var myErr *mysql.MySQLError
		if got || !errors.As(err, &myErr) || myErr.Number != 1049 {
			t.Fatalf("database dropped after the listing: (%t, %v), want false and Error 1049", got, err)
		}
		old, oldErr := retiredColumnCount(ctx, conn, "t1", "c")
		if oldErr != nil || old {
			t.Fatalf("retired count after the drop: (%t, %v), want (false, nil)", old, oldErr)
		}
	})

	t.Run("a view whose base table was dropped", func(t *testing.T) {
		// A database of its own, so no other subtest's listing holds the view.
		db := openScratchDatabase(t, ctx, port, "dangling_view_db")
		for _, stmt := range []string{
			"CREATE TABLE gone_base (k INT)",
			"CREATE VIEW v_dangling AS SELECT k FROM gone_base",
			"DROP TABLE gone_base",
		} {
			if _, err := db.ExecContext(ctx, stmt); err != nil {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
		old, oldErr := retiredColumnCount(ctx, db, "v_dangling", "k")
		if oldErr != nil || old {
			t.Fatalf("retired count on the dangling view: (%t, %v), want (false, nil)", old, oldErr)
		}
		// The third answer kept apart from the count (see columnExists): the
		// listing still names the view, and SHOW COLUMNS of it fails with
		// Error 1105, which is returned. No caller probes a view.
		if listed, err := showTableExists(ctx, db, "v_dangling"); err != nil || !listed {
			t.Fatalf("the listing of the dangling view: (%t, %v); this pin expects (true, nil)", listed, err)
		}
		got, err := columnExists(ctx, db, "v_dangling", "k")
		var myErr *mysql.MySQLError
		if got || !errors.As(err, &myErr) || myErr.Number != 1105 {
			t.Fatalf("columnExists on a view whose base table was dropped: (%t, %v); this pin expects false and "+
				"Error 1105, as Dolt 2.6.0 lists the view and fails SHOW COLUMNS of it. If it now answers as the "+
				"count does, assert that here and drop the sentence from columnExists's comment", got, err)
		}
	})

	t.Run("a user that may read only some tables", func(t *testing.T) {
		db := openScratchDatabase(t, ctx, port, "limited_db")
		for _, stmt := range []string{
			"CREATE TABLE granted_t (c INT)",
			"CREATE TABLE hidden_t (c INT)",
			"CREATE TABLE revoked_t (c INT)",
			"CREATE USER 'limited'@'127.0.0.1'",
			"GRANT SELECT ON limited_db.granted_t TO 'limited'@'127.0.0.1'",
			"GRANT SELECT ON limited_db.revoked_t TO 'limited'@'127.0.0.1'",
		} {
			if _, err := db.ExecContext(ctx, stmt); err != nil {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
		limited, err := sql.Open("mysql", fmt.Sprintf("limited@tcp(127.0.0.1:%d)/limited_db?parseTime=true", port))
		if err != nil {
			t.Fatalf("open as the limited user: %v", err)
		}
		defer limited.Close()
		// The listing holds only what the user may read, as the count did.
		checkCases(t, "limited user", limited, []columnCase{
			{"granted_t", "c", true},
			{"granted_t", "z", false},
			{"hidden_t", "c", false},
		})
		// A right revoked between the listing and SHOW COLUMNS: Dolt refuses
		// the statement with Error 1105, not 1146, so the refusal is returned,
		// not read as an absent table; the count, sent after the revoke,
		// answers (false, nil).
		conn := pinConn(t, ctx, limited)
		racing := &dropBeforeShowColumns{DBConn: conn, drop: func() error {
			_, err := db.ExecContext(ctx, "REVOKE SELECT ON limited_db.revoked_t FROM 'limited'@'127.0.0.1'")
			return err
		}}
		got, err := columnExists(ctx, racing, "revoked_t", "c")
		if !racing.dropped {
			t.Fatalf("the probe sent no SHOW COLUMNS, so nothing was revoked between its statements")
		}
		var myErr *mysql.MySQLError
		if got || !errors.As(err, &myErr) || myErr.Number != 1105 {
			t.Fatalf("columnExists with its right revoked after the listing: (%t, %v), want false and Error 1105",
				got, err)
		}
		old, oldErr := retiredColumnCount(ctx, conn, "revoked_t", "c")
		if oldErr != nil || old {
			t.Fatalf("retired count after the revoke: (%t, %v), want (false, nil)", old, oldErr)
		}
	})
}
