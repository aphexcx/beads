package schema

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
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
	columns := func(table string, fields ...string) step {
		return step{"SHOW COLUMNS FROM " + table, showColumnsRows(fields...), nil}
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
			steps: []step{database("beads"), tables("events", "issues"), columns("issues", "id", "lease_expires_at")},
			want:  true,
		},
		{
			name: "absent column", table: "issues", column: "lease_expires_at",
			steps: []step{database("beads"), tables("events", "issues"), columns("issues", "id", "title")},
			want:  false,
		},
		{
			// The retired count matched COLUMN_NAME case-insensitively.
			name: "column stored in another letter case", table: "issues", column: "lease_expires_at",
			steps: []step{database("beads"), tables("issues"), columns("issues", "id", "Lease_Expires_At")},
			want:  true,
		},
		{
			// '_' is a single-character wildcard under LIKE; the count compared
			// with '=', so a lookalike is not the column.
			name: "lookalike that only LIKE would match", table: "issues", column: "lease_expires_at",
			steps: []step{database("beads"), tables("issues"), columns("issues", "id", "leaseXexpires_at")},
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
			name: "table listed in another letter case", table: "issues", column: "id",
			steps: []step{database("beads"), tables("ISSUES"), columns("issues", "id")},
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
			steps: []step{database("beads"), tables("issues"), columns("issues", "lease_expires_at")},
			want:  true,
		},
		{
			name: "a failing listing is returned", table: "issues", column: "id",
			steps:   []step{database("beads"), {query: "SHOW TABLES", err: errors.New("listing failed")}},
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

// TestColumnExistsAnswersAsTheRetiredCountOnSQLServer holds columnExists to the
// INFORMATION_SCHEMA count it replaced, on a real Dolt sql-server, for every
// shape a caller can meet: a present column, an absent column, an absent
// table, a name holding '_', names in another letter case, on a pooled
// handle, on a pinned session, inside a transaction, and on a session with no
// database selected. It also shows that probing an absent table leaves the
// session able to see that table once another connection creates it, and
// that the probe inside a transaction neither fails it nor loses its write.
func TestColumnExistsAnswersAsTheRetiredCountOnSQLServer(t *testing.T) {
	ctx := context.Background()
	port := startScratchDoltServer(t)
	pool := openScratchDatabase(t, ctx, port, "column_probe")
	for _, stmt := range []string{
		"CREATE TABLE issues (id VARCHAR(32) PRIMARY KEY, lease_expires_at DATETIME, Mixed_Case INT)",
		"CREATE TABLE abc (abcxdef INT)",
		"CREATE TABLE UpperT (x INT)",
	} {
		if _, err := pool.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}

	cases := []struct {
		table, column string
		want          bool
	}{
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
	}
	check := func(t *testing.T, surface string, db DBConn) {
		t.Helper()
		for _, c := range cases {
			got, err := columnExists(ctx, db, c.table, c.column)
			if err != nil {
				t.Fatalf("%s: columnExists(%s, %s): %v", surface, c.table, c.column, err)
			}
			old, err := retiredColumnCount(ctx, db, c.table, c.column)
			if err != nil {
				t.Fatalf("%s: retired count (%s, %s): %v", surface, c.table, c.column, err)
			}
			if got != old || got != c.want {
				t.Errorf("%s: %s.%s: columnExists=%t, retired count=%t, want %t",
					surface, c.table, c.column, got, old, c.want)
			}
		}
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
		tx, err := pool.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin: %v", err)
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO issues (id) VALUES ('written-in-tx')"); err != nil {
			_ = tx.Rollback()
			t.Fatalf("insert: %v", err)
		}
		check(t, "tx", tx)
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit after the probes: %v", err)
		}
		var n int
		if err := pool.QueryRowContext(ctx, "SELECT COUNT(*) FROM issues WHERE id = 'written-in-tx'").Scan(&n); err != nil {
			t.Fatalf("read back: %v", err)
		}
		if n != 1 {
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
}
