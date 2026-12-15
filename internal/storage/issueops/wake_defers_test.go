package issueops

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"

	"github.com/steveyegge/beads/internal/storage/sqlcount"
)

// TestWakeExpiredDefersSkipsTheSweepOnUnusableConfig pins the fail-closed
// rule: a store whose federation config cannot be parsed may be federated, so
// the sweep is skipped whole. The nil transaction proves it — any query
// would panic.
func TestWakeExpiredDefersSkipsTheSweepOnUnusableConfig(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.yaml"), []byte("federation.prefix_home.hw: [citadel\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := WakeExpiredDefersInTx(WithDeferWakeWorkspace(context.Background(), dir), nil)
	if err != nil {
		t.Fatalf("WakeExpiredDefersInTx: %v, want the sweep skipped without an error", err)
	}
	if len(got.Issues)+len(got.Wisps)+len(got.Skipped) != 0 {
		t.Fatalf("result = %+v, want an untouched store", got)
	}
}

func TestDeferWakeOwner(t *testing.T) {
	homes := map[string]string{"hw": "citadel", "beads-vscode": "laptop"}
	cases := []struct{ name, id, label, want string }{
		{"owner label wins over the prefix home", "hw-abc", "owner:jadegate", "jadegate"},
		{"owner label is trimmed", "hw-abc", "owner: citadel ", "citadel"},
		{"unlabelled row belongs to the prefix home", "hw-abc", "", "citadel"},
		{"empty owner value is no label: the prefix home applies", "hw-abc", "owner:", "citadel"},
		{"empty owner value with no prefix home has no owner", "gp-abc", "owner: ", ""},
		{"wisp ids resolve their store prefix", "hw-wisp-abc", "", "citadel"},
		{"longest declared prefix wins", "beads-vscode-1", "", "laptop"},
		{"undeclared prefix has no owner", "gp-abc", "", ""},
		{"id without a hyphen has no owner", "abc", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := deferWakeOwner(tc.id, tc.label, homes); got != tc.want {
				t.Fatalf("deferWakeOwner(%q, %q) = %q, want %q", tc.id, tc.label, got, tc.want)
			}
		})
	}
}

func TestFormatDeferWakeSkipSummary(t *testing.T) {
	line := formatDeferWakeSkipSummary([]DeferWakeSkip{
		{ID: "hw-1", Owner: "citadel"},
		{ID: "hw-2", Owner: ""},
		{ID: "hw-3", Owner: "citadel"},
	}, "jadegate")
	for _, want := range []string{
		`defer-wake: skipped 3 expired dated defers not owned by this node ("jadegate"): `,
		`"citadel" (2), no owner label and no federation.prefix_home.<prefix> (1).`,
	} {
		if !strings.Contains(line, want) {
			t.Errorf("summary missing %q:\n%s", want, line)
		}
	}
	if line := formatDeferWakeSkipSummary([]DeferWakeSkip{{ID: "hw-1", Owner: "citadel"}}, ""); !strings.Contains(line, "(node_id unset)") {
		t.Errorf("summary for a node without node_id should say so:\n%s", line)
	}
}

// With versioned history off the mint is a no-op, so the sweep has no reason
// to look at an expired row before it wakes it, nor after. With history on it
// reads the woken row to mint its version; a later change that also checks
// each row against the mint before waking it (so that one unversionable row
// cannot abort the whole sweep) must keep that check free when history is
// off.
//
// The mock scripts exactly the statements a one-row sweep issues: the
// expired-row SELECT, the UPDATE, the event's same-content SELECT and its
// INSERT, and the empty wisps pass. Nothing else is expected, and the mock is
// reached through sqlcount, which counts every statement the sweep sends. So
// a sweep that loaded the row (or read its participation) before or after
// waking it fails the pin even if it swallowed the error sqlmock answers that
// statement with, which sqlmock's own checks would not see. The history-on
// run of the same script is the control: the mint's read must make the pin
// refuse it.
func TestWakeExpiredDefersWithHistoryOffLoadsNothingBeforeWaking(t *testing.T) {
	if err := wakeAgainstScript(t, false); err != nil {
		t.Fatalf("history off: %v", err)
	}
	t.Run("history on is refused by the same script", func(t *testing.T) {
		err := wakeAgainstScript(t, true)
		if err == nil {
			t.Fatal("the sweep with history on passed the history-off script; " +
				"the script no longer sees the reads history adds, so the history-off run above proves nothing")
		}
		t.Logf("history on, as expected: %v", err)
	})
}

// wakeStatements is how many statements the script below holds, and so how
// many the history-off sweep may send.
const wakeStatements = 5

// wakeAgainstScript runs a one-row sweep on a mocked transaction scoped with
// versioned history as asked, against the script of the statements the
// history-off sweep issues. It returns why the sweep broke the script, or nil
// if it sent exactly the scripted statements and woke the scripted row.
func wakeAgainstScript(t *testing.T, history bool) error {
	t.Helper()
	mock, tx, counts := countedMockTx(t)
	if history {
		t.Cleanup(ScopeVersionedHistoryTransaction(tx, true))
	}
	// Otherwise tx is not scoped for versioned history, which is how every
	// transaction reads while it is off.
	// The snapshot's shape is this lineage's (gp-ot52): the owner label rides
	// beside the id so a federated store's owner scope can decide per row. On
	// an unscoped store, as here, the second column is the constant ''. The
	// statement count this pin exists for is upstream's, unchanged.
	mock.ExpectQuery(`SELECT t\.id, '' FROM issues t WHERE t\.status = 'deferred'`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "owner"}).AddRow("bd-1", ""))
	mock.ExpectExec(`UPDATE issues SET status = 'open', defer_until = NULL`).
		WithArgs(sqlmock.AnyArg(), sqlmock.AnyArg(), "bd-1").
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(`SELECT id FROM events WHERE issue_id`).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectExec(`INSERT INTO events`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(`SELECT t\.id, '' FROM wisps t WHERE t\.status = 'deferred'`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "owner"}))

	got, err := WakeExpiredDefersInTx(t.Context(), tx)
	if err != nil {
		return fmt.Errorf("the sweep failed against the script: %w", err)
	}
	if n := counts.Total(); n != wakeStatements {
		return fmt.Errorf("the sweep sent %d statements, want exactly the %d scripted; "+
			"sqlmock refused each extra one with an error the sweep dropped", n, wakeStatements)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		return fmt.Errorf("the sweep did not send the scripted statements: %w", err)
	}
	if !slices.Equal(got.Issues, []string{"bd-1"}) || len(got.Wisps) != 0 {
		return fmt.Errorf("woken = issues %v, wisps %v, want [bd-1] and none", got.Issues, got.Wisps)
	}
	return nil
}

var sqlmockSeq atomic.Int64

// countedMockTx begins a transaction on a fresh sqlmock connection that is
// reached through sqlcount, so a pin can count every statement the code
// under test sends, including one whose error it swallowed.
func countedMockTx(t *testing.T) (sqlmock.Sqlmock, *sql.Tx, *sqlcount.Counts) {
	t.Helper()
	dsn := fmt.Sprintf("issueops_counted_%d", sqlmockSeq.Add(1))
	mockDB, mock, err := sqlmock.NewWithDSN(dsn)
	if err != nil {
		t.Fatalf("sqlmock.NewWithDSN: %v", err)
	}
	counts := &sqlcount.Counts{}
	db := sql.OpenDB(sqlcount.WrapConnector(sqlmockConnector{dsn: dsn, driver: mockDB.Driver()}, counts))
	t.Cleanup(func() {
		_ = db.Close()
		_ = mockDB.Close()
	})
	mock.ExpectBegin()
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return mock, tx, counts
}

// sqlmockConnector opens the sqlmock connection registered under dsn, for
// sql.OpenDB through a wrapping connector.
type sqlmockConnector struct {
	dsn    string
	driver driver.Driver
}

func (c sqlmockConnector) Connect(context.Context) (driver.Conn, error) { return c.driver.Open(c.dsn) }
func (c sqlmockConnector) Driver() driver.Driver                        { return c.driver }
