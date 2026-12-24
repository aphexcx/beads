//go:build cgo

package embeddeddolt_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/steveyegge/beads/internal/storage/embeddeddolt"
	"github.com/steveyegge/beads/internal/storage/issueops"
	"github.com/steveyegge/beads/internal/storage/sqlbuild"
	"github.com/steveyegge/beads/internal/types"
)

// TestCountsIncludeWispDependencies is the regression guard for the PR #4010
// review (be-xbl83). The Count* methods that feed `bd show --json`
// (DependentCount/DependencyCount) must include `wisp_dependencies` edges,
// matching the slice-path relationship APIs (GetDependentsWithMetadata) that
// the human-readable `bd show` already uses.
//
// Before the fix, CountDependents/CountDependencies/CountDependentsByStatus
// queried only the `dependencies` table, so a permanent issue with a wisp
// dependent reported a too-small dependent_count — contradicting the
// dependents the same tool returns elsewhere.
func TestCountsIncludeWispDependencies(t *testing.T) {
	skipUnlessEmbeddedDolt(t)

	te := newTestEnv(t, "ec")
	ctx := t.Context()

	// ec-perm-dep --blocks--> ec-target   (edge in `dependencies`)
	// ec-wisp-dep --blocks--> ec-target   (edge in `wisp_dependencies`)
	for _, issue := range []*types.Issue{
		{ID: "ec-target", Title: "target", Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask},
		{ID: "ec-perm-dep", Title: "perm dependent", Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask},
		{ID: "ec-wisp-dep", Title: "wisp dependent", Status: types.StatusOpen, Priority: 2, IssueType: types.TypeTask, Ephemeral: true},
	} {
		if err := te.store.CreateIssue(ctx, issue, "tester"); err != nil {
			t.Fatalf("CreateIssue %s: %v", issue.ID, err)
		}
	}
	for _, dep := range []*types.Dependency{
		{IssueID: "ec-perm-dep", DependsOnID: "ec-target", Type: types.DepBlocks},
		{IssueID: "ec-wisp-dep", DependsOnID: "ec-target", Type: types.DepBlocks},
	} {
		if err := te.store.AddDependency(ctx, dep, "tester"); err != nil {
			t.Fatalf("AddDependency %s->%s: %v", dep.IssueID, dep.DependsOnID, err)
		}
	}

	// Precondition: the slice path bd show's human output uses counts both.
	deps, err := te.store.GetDependentsWithMetadata(ctx, "ec-target")
	if err != nil {
		t.Fatalf("GetDependentsWithMetadata: %v", err)
	}
	if len(deps) != 2 {
		t.Fatalf("precondition: GetDependentsWithMetadata(ec-target) = %d, want 2", len(deps))
	}

	if n, err := te.store.CountDependents(ctx, "ec-target"); err != nil {
		t.Fatalf("CountDependents: %v", err)
	} else if n != 2 {
		t.Errorf("CountDependents(ec-target) = %d, want 2 (1 perm + 1 wisp); wisp_dependencies edge dropped", n)
	}

	if n, err := te.store.CountDependentsByStatus(ctx, "ec-target", types.StatusOpen); err != nil {
		t.Fatalf("CountDependentsByStatus: %v", err)
	} else if n != 2 {
		t.Errorf("CountDependentsByStatus(ec-target, open) = %d, want 2", n)
	}

	if n, err := te.store.CountDependencies(ctx, "ec-wisp-dep"); err != nil {
		t.Fatalf("CountDependencies: %v", err)
	} else if n != 1 {
		t.Errorf("CountDependencies(ec-wisp-dep) = %d, want 1 (edge lives in wisp_dependencies)", n)
	}
}

func explainPlanLines(t *testing.T, ctx context.Context, db *sql.DB, query string, args ...any) string {
	t.Helper()
	rows, err := db.QueryContext(ctx, "EXPLAIN PLAN "+query, args...)
	if err != nil {
		t.Fatalf("EXPLAIN PLAN: %v\nSQL:\n%s", err, query)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var line sql.NullString
		if err := rows.Scan(&line); err != nil {
			t.Fatalf("scan EXPLAIN PLAN: %v", err)
		}
		lines = append(lines, line.String)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows EXPLAIN PLAN: %v", err)
	}
	return strings.Join(lines, "\n")
}

type recordedSQLStmt struct {
	query string
	args  []any
}

type sqlRecorderDBTX struct {
	issueops.DBTX
	stmts []recordedSQLStmt
}

func (r *sqlRecorderDBTX) QueryRowContext(ctx context.Context, q string, a ...any) *sql.Row {
	r.stmts = append(r.stmts, recordedSQLStmt{q, a})
	return r.DBTX.QueryRowContext(ctx, q, a...)
}

func (r *sqlRecorderDBTX) ExecContext(ctx context.Context, q string, a ...any) (sql.Result, error) {
	r.stmts = append(r.stmts, recordedSQLStmt{q, a})
	return r.DBTX.ExecContext(ctx, q, a...)
}

func (r *sqlRecorderDBTX) QueryContext(ctx context.Context, q string, a ...any) (*sql.Rows, error) {
	r.stmts = append(r.stmts, recordedSQLStmt{q, a})
	return r.DBTX.QueryContext(ctx, q, a...)
}

// TestLabelListPlanNoOpenScanOrWholeTableGroup proves against real Dolt that:
//  1. A label-filtered list (SearchIssuesWithCountsInTx) drives from
//     [labels.label] / [wisp_labels.label] and probes [issues.id] / [wisps.id],
//     never scanning open rows via [is_blocked, status].
//  2. Hydration queries constrain every GROUP BY (labels, dependencies,
//     comments) to the matched IDs — never a whole-table GROUP BY — and use
//     indexed reverse-blocker lookups instead of COALESCE IN scans.
//  3. A label-filtered ready query (GetReadyWorkWithCountsInTx, including
//     unbounded Limit=0) also drives from the label index with no whole-table
//     GROUP BY.
//  4. Results (issues, labels, counts, parent, deps) match across issues and
//     wisps for list, multi-label, label-any, metadata-field, and ready.
func TestLabelListPlanNoOpenScanOrWholeTableGroup(t *testing.T) {
	skipUnlessEmbeddedDolt(t)

	te := newTestEnv(t, "lp")
	ctx := t.Context()

	// Seed enough open issues/wisps so an unhinted planner picks the
	// [is_blocked, status] index scan over issues rather than idx_labels_label.
	for i := 0; i < 40; i++ {
		id := fmt.Sprintf("lp-open-%03d", i)
		if err := te.store.CreateIssue(ctx, &types.Issue{
			ID:        id,
			Title:     "noise " + id,
			Status:    types.StatusOpen,
			Priority:  2,
			IssueType: types.TypeTask,
			Metadata:  json.RawMessage(`{"alias":"noise"}`),
		}, "tester"); err != nil {
			t.Fatalf("CreateIssue %s: %v", id, err)
		}
		if err := te.store.AddLabel(ctx, id, "gc:extmsg-transcript", "tester"); err != nil {
			t.Fatalf("AddLabel %s: %v", id, err)
		}
	}
	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("lp-sess-closed-%02d", i)
		if err := te.store.CreateIssue(ctx, &types.Issue{
			ID:        id,
			Title:     "closed session " + id,
			Status:    types.StatusOpen,
			Priority:  2,
			IssueType: types.TypeTask,
			Metadata:  json.RawMessage(`{"alias":"old"}`),
		}, "tester"); err != nil {
			t.Fatalf("CreateIssue %s: %v", id, err)
		}
		if err := te.store.AddLabel(ctx, id, "gc:session", "tester"); err != nil {
			t.Fatalf("AddLabel %s: %v", id, err)
		}
		if err := te.store.CloseIssue(ctx, id, "done", "tester", "s1"); err != nil {
			t.Fatalf("CloseIssue %s: %v", id, err)
		}
	}
	for _, iss := range []*types.Issue{
		{
			ID:        "lp-sess-hit",
			Title:     "live session",
			Status:    types.StatusOpen,
			Priority:  1,
			IssueType: types.TypeTask,
			Metadata:  json.RawMessage(`{"alias":"target"}`),
		},
		{
			ID:        "lp-sess-parent",
			Title:     "parent epic",
			Status:    types.StatusOpen,
			Priority:  2,
			IssueType: types.TypeEpic,
		},
		{
			ID:        "lp-sess-blocker",
			Title:     "blocker",
			Status:    types.StatusOpen,
			Priority:  2,
			IssueType: types.TypeTask,
		},
		{
			ID:        "lp-wisp-hit",
			Title:     "live wisp session",
			Status:    types.StatusOpen,
			Priority:  1,
			IssueType: types.TypeTask,
			Ephemeral: true,
			Metadata:  json.RawMessage(`{"alias":"wisp-target"}`),
		},
	} {
		if err := te.store.CreateIssue(ctx, iss, "tester"); err != nil {
			t.Fatalf("CreateIssue %s: %v", iss.ID, err)
		}
	}
	for _, lb := range []struct{ id, label string }{
		{"lp-sess-hit", "gc:session"},
		{"lp-sess-hit", "lane:a"},
		{"lp-sess-hit", "lane:b"},
		{"lp-wisp-hit", "gc:session"},
		{"lp-wisp-hit", "nudge:n1"},
	} {
		if err := te.store.AddLabel(ctx, lb.id, lb.label, "tester"); err != nil {
			t.Fatalf("AddLabel %s/%s: %v", lb.id, lb.label, err)
		}
	}
	if err := te.store.AddDependency(ctx, &types.Dependency{
		IssueID: "lp-sess-blocker", DependsOnID: "lp-sess-hit", Type: types.DepBlocks,
	}, "tester"); err != nil {
		t.Fatalf("AddDependency: %v", err)
	}
	if err := te.store.AddDependency(ctx, &types.Dependency{
		IssueID: "lp-sess-blocker", DependsOnID: "lp-sess-parent", Type: types.DepParentChild,
	}, "tester"); err != nil {
		t.Fatalf("AddDependency parent-child: %v", err)
	}
	if _, err := te.store.AddIssueComment(ctx, "lp-sess-hit", "tester", "note"); err != nil {
		t.Fatalf("AddIssueComment: %v", err)
	}

	db, cleanup, err := embeddeddolt.OpenSQL(ctx, te.dataDir, te.database, "main")
	if err != nil {
		t.Fatalf("OpenSQL: %v", err)
	}
	defer cleanup()

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	defer func() { _ = tx.Rollback() }()

	// 1. Real SearchIssuesWithCountsInTx: --label=gc:session --metadata-field alias=target
	t.Run("list label+metadata drives from label index and hydrates only matched IDs", func(t *testing.T) {
		rec := &sqlRecorderDBTX{DBTX: tx}
		filter := types.IssueFilter{
			Labels:         []string{"gc:session"},
			MetadataFields: map[string]string{"alias": "target"},
			ExcludeStatus:  []types.Status{types.StatusClosed, types.StatusPinned},
			Limit:          51,
		}
		got, err := issueops.SearchIssuesWithCountsInTx(ctx, rec, "", filter)
		if err != nil {
			t.Fatalf("SearchIssuesWithCountsInTx: %v", err)
		}
		if len(got) != 1 || got[0].Issue.ID != "lp-sess-hit" {
			t.Fatalf("got %d rows (%v), want [lp-sess-hit]", len(got), got)
		}
		if got[0].DependentCount != 1 || got[0].CommentCount != 1 {
			t.Fatalf("counts: rdep=%d comments=%d, want 1, 1", got[0].DependentCount, got[0].CommentCount)
		}
		if len(got[0].Issue.Labels) != 3 {
			t.Fatalf("labels = %v, want 3 labels", got[0].Issue.Labels)
		}

		var sawIssueIDScan, sawWispIDScan, sawIssueHydrate bool
		for _, st := range rec.stmts {
			if strings.HasPrefix(strings.TrimSpace(st.query), "SELECT 1 FROM") {
				continue
			}
			plan := explainPlanLines(t, ctx, db, st.query, st.args...)
			if strings.Contains(plan, "index: [issues.is_blocked,issues.status]") || strings.Contains(plan, "index: [wisps.is_blocked,wisps.status]") {
				t.Errorf("query scanned open rows via [is_blocked, status]:\nSQL:\n%s\nPLAN:\n%s", st.query, plan)
			}
			if strings.Contains(st.query, "FROM labels label_filter_0") {
				sawIssueIDScan = true
				if !strings.Contains(plan, "index: [labels.label]") || !strings.Contains(plan, "index: [issues.id]") {
					t.Errorf("issues label ID scan must drive [labels.label] -> [issues.id]; plan:\n%s", plan)
				}
				if strings.Contains(plan, "GroupBy") {
					t.Errorf("phase-1 issues ID scan must not contain GroupBy; plan:\n%s", plan)
				}
			}
			if strings.Contains(st.query, "FROM wisp_labels label_filter_0") {
				sawWispIDScan = true
				if !strings.Contains(plan, "index: [wisp_labels.label]") || !strings.Contains(plan, "index: [wisps.id]") {
					t.Errorf("wisps label ID scan must drive [wisp_labels.label] -> [wisps.id]; plan:\n%s", plan)
				}
			}
			if strings.Contains(st.query, "JSON_ARRAYAGG") {
				sawIssueHydrate = true
				if strings.Contains(st.query, "JOIN wisps i") {
					t.Errorf("wisps matched 0 rows and must not run hydration query:\n%s", st.query)
				}
				if strings.Contains(plan, "filters: [{[blocks, blocks], [NULL, ∞)}]") {
					t.Errorf("by-IDs hydration must not scan all blocks rows in dependencies; plan:\n%s", plan)
				}
				for _, want := range []string{
					"IndexedTableAccess(issues)",
					"IndexedTableAccess(leases)",
					"IndexedTableAccess(labels)",
					"IndexedTableAccess(dependencies)",
					"IndexedTableAccess(comments)",
					"keys: jt._bid",
				} {
					if !strings.Contains(plan, want) {
						t.Errorf("by-IDs hydration plan missing %q; plan:\n%s", want, plan)
					}
				}
				if len(st.args) == 0 || st.args[0] != `["lp-sess-hit"]` {
					t.Errorf("by-IDs hydration must bind only matched ID lp-sess-hit; args=%v", st.args)
				}
			}
		}
		if !sawIssueIDScan || !sawWispIDScan || !sawIssueHydrate {
			t.Fatalf("expected issue ID scan (%v), wisp ID scan (%v), and issue hydration (%v)", sawIssueIDScan, sawWispIDScan, sawIssueHydrate)
		}
	})

	// 2. Multi-value LabelsAny + AND label must not duplicate rows or scan open issues.
	t.Run("list AND + multi LabelsAny dedupes and stays label-driven", func(t *testing.T) {
		rec := &sqlRecorderDBTX{DBTX: tx}
		filter := types.IssueFilter{
			Labels:        []string{"gc:session"},
			LabelsAny:     []string{"lane:a", "lane:b"},
			ExcludeStatus: []types.Status{types.StatusClosed, types.StatusPinned},
			SkipWisps:     true,
		}
		got, err := issueops.SearchIssuesWithCountsInTx(ctx, rec, "", filter)
		if err != nil {
			t.Fatalf("SearchIssuesWithCountsInTx: %v", err)
		}
		if len(got) != 1 || got[0].Issue.ID != "lp-sess-hit" {
			t.Fatalf("got %d rows, want 1 deduped row lp-sess-hit", len(got))
		}
		for _, st := range rec.stmts {
			if strings.Contains(st.query, "label_filter_0") {
				plan := explainPlanLines(t, ctx, db, st.query, st.args...)
				if strings.Contains(plan, "index: [issues.is_blocked,issues.status]") {
					t.Errorf("combined AND+OR label query must not scan open issues; plan:\n%s", plan)
				}
			}
		}
	})

	// 3. Ready with label + Limit=0 (unbounded) must drive from label index and never whole-table GROUP BY.
	t.Run("ready with label and unbounded limit uses label driver and by-IDs hydration", func(t *testing.T) {
		rec := &sqlRecorderDBTX{DBTX: tx}
		got, total, err := issueops.GetReadyWorkWithCountsAndTotalInTx(ctx, rec, types.WorkFilter{
			Labels:           []string{"gc:session"},
			LabelsAny:        []string{"lane:a", "lane:b"},
			IncludeDeferred:  true,
			IncludeEphemeral: false,
		})
		if err != nil {
			t.Fatalf("GetReadyWorkWithCountsAndTotalInTx: %v", err)
		}
		if len(got) != 1 || total != 1 || got[0].Issue.ID != "lp-sess-hit" {
			t.Fatalf("got %d rows (total=%d), want 1 (lp-sess-hit)", len(got), total)
		}
		for _, st := range rec.stmts {
			if strings.Contains(st.query, "label_filter_0") {
				plan := explainPlanLines(t, ctx, db, st.query, st.args...)
				if strings.Contains(plan, "index: [issues.is_blocked,issues.status]") {
					t.Errorf("ready label query must not scan open issues; plan:\n%s", plan)
				}
				if strings.Contains(plan, "GroupBy") {
					t.Errorf("ready phase-1 query must not contain whole-table GroupBy; plan:\n%s", plan)
				}
			}
		}
	})

	// 4. Ready with Limit>0 + LabelsAny checks COUNT(*) OVER () never double-counts.
	t.Run("ready bounded with multi LabelsAny exact window total", func(t *testing.T) {
		got, total, err := issueops.GetReadyWorkWithCountsAndTotalInTx(ctx, tx, types.WorkFilter{
			LabelsAny:       []string{"lane:a", "lane:b"},
			IncludeDeferred: true,
			Limit:           10,
		})
		if err != nil {
			t.Fatalf("GetReadyWorkWithCountsAndTotalInTx: %v", err)
		}
		if len(got) != 1 || total != 1 || got[0].Issue.ID != "lp-sess-hit" {
			t.Fatalf("got len=%d total=%d, want 1 and 1 (no double-count across LabelsAny)", len(got), total)
		}
	})

	// 5. Verify SearchCountsSQL by-IDs (JSON_TABLE + combined outgoing deps)
	// matches predicate form row-for-row, including duplicate IDs, outgoing
	// blocks, incoming blocks, parent-child, comments, and labels.
	t.Run("SearchCountsSQL by-IDs matches predicate form including duplicate IDs", func(t *testing.T) {
		hyd := sqlbuild.CountsHydration{}
		scanAll := func(q string, args []any) map[string]*types.IssueWithCounts {
			t.Helper()
			rows, err := tx.QueryContext(ctx, q, args...)
			if err != nil {
				t.Fatalf("query failed: %v\nSQL:\n%s", err, q)
			}
			defer func() { _ = rows.Close() }()
			out := make(map[string]*types.IssueWithCounts)
			for rows.Next() {
				iwc, err := issueops.ScanReadyWorkRowWithCounts(rows, hyd)
				if err != nil {
					t.Fatalf("ScanReadyWorkRowWithCounts: %v", err)
				}
				out[iwc.Issue.ID] = iwc
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("rows.Err: %v", err)
			}
			return out
		}

		predSQL, _ := sqlbuild.SearchCountsSQL(
			sqlbuild.IssuesFilterTables, nil,
			"WHERE i.id IN ('lp-sess-hit', 'lp-sess-blocker')", "", "", true, hyd,
		)
		byIDSQL, byIDArgs := sqlbuild.SearchCountsSQL(
			sqlbuild.IssuesFilterTables,
			[]string{"lp-sess-hit", "lp-sess-blocker", "lp-sess-hit"},
			"", "", "", true, hyd,
		)
		want := scanAll(predSQL, nil)
		got := scanAll(byIDSQL, byIDArgs)
		if len(got) != 2 || len(want) != 2 {
			t.Fatalf("got %d rows, want %d", len(got), len(want))
		}
		for _, id := range []string{"lp-sess-hit", "lp-sess-blocker"} {
			w, g := want[id], got[id]
			if g.DependencyCount != w.DependencyCount || g.DependentCount != w.DependentCount || g.CommentCount != w.CommentCount {
				t.Errorf("%s counts mismatch: got (%d,%d,%d), want (%d,%d,%d)",
					id, g.DependencyCount, g.DependentCount, g.CommentCount,
					w.DependencyCount, w.DependentCount, w.CommentCount)
			}
			wantParent, gotParent := "", ""
			if w.Parent != nil {
				wantParent = *w.Parent
			}
			if g.Parent != nil {
				gotParent = *g.Parent
			}
			if gotParent != wantParent {
				t.Errorf("%s parent mismatch: got %q, want %q", id, gotParent, wantParent)
			}
			if len(g.Issue.Dependencies) != len(w.Issue.Dependencies) {
				t.Errorf("%s deps len mismatch: got %d, want %d", id, len(g.Issue.Dependencies), len(w.Issue.Dependencies))
			}
			if strings.Join(g.Issue.Labels, ",") != strings.Join(w.Issue.Labels, ",") {
				t.Errorf("%s labels mismatch: got %v, want %v", id, g.Issue.Labels, w.Issue.Labels)
			}
		}
		if got["lp-sess-blocker"].DependencyCount != 1 {
			t.Errorf("lp-sess-blocker dep_count = %d, want 1", got["lp-sess-blocker"].DependencyCount)
		}
		if got["lp-sess-blocker"].Parent == nil || *got["lp-sess-blocker"].Parent != "lp-sess-parent" {
			t.Errorf("lp-sess-blocker parent = %v, want lp-sess-parent", got["lp-sess-blocker"].Parent)
		}
		if got["lp-sess-hit"].DependentCount != 1 || got["lp-sess-hit"].CommentCount != 1 {
			t.Errorf("lp-sess-hit rdep=%d cc=%d, want 1, 1", got["lp-sess-hit"].DependentCount, got["lp-sess-hit"].CommentCount)
		}
	})

	// 6. Opus F1 / Fable Finding 4: an empty label beside a real label must
	// match 0 rows (same as plain BuildIssueFilterClauses), not drop "".
	t.Run("empty label alongside real label returns zero rows across all read paths", func(t *testing.T) {
		filter := types.IssueFilter{
			Labels:    []string{"gc:session", ""},
			SkipWisps: true,
		}
		countsGot, err := issueops.SearchIssuesWithCountsInTx(ctx, tx, "", filter)
		if err != nil {
			t.Fatalf("SearchIssuesWithCountsInTx: %v", err)
		}
		if len(countsGot) != 0 {
			t.Fatalf("SearchIssuesWithCountsInTx returned %d rows for [gc:session, \"\"], want 0", len(countsGot))
		}
		plainGot, err := issueops.SearchIssuesInTx(ctx, tx, "", filter)
		if err != nil {
			t.Fatalf("SearchIssuesInTx: %v", err)
		}
		if len(plainGot) != 0 {
			t.Fatalf("SearchIssuesInTx returned %d rows for [gc:session, \"\"], want 0", len(plainGot))
		}
		cnt, err := issueops.CountIssuesInTx(ctx, tx, "", filter)
		if err != nil {
			t.Fatalf("CountIssuesInTx: %v", err)
		}
		if cnt != 0 {
			t.Fatalf("CountIssuesInTx = %d for [gc:session, \"\"], want 0", cnt)
		}
		readyGot, readyTotal, err := issueops.GetReadyWorkWithCountsAndTotalInTx(ctx, tx, types.WorkFilter{
			Labels:          []string{"gc:session", ""},
			IncludeDeferred: true,
		})
		if err != nil {
			t.Fatalf("GetReadyWorkWithCountsAndTotalInTx: %v", err)
		}
		if len(readyGot) != 0 || readyTotal != 0 {
			t.Fatalf("GetReadyWorkWithCountsAndTotalInTx returned (%d, %d) for [gc:session, \"\"], want (0, 0)", len(readyGot), readyTotal)
		}
	})

	// 7. Fable Finding 1: broad label + narrow assignee/external_ref/rare status
	// must NOT force JOIN_ORDER(label_filter_0, issues).
	t.Run("narrow assignee or status with label does not force label-first join order", func(t *testing.T) {
		alice := "alice"
		rec := &sqlRecorderDBTX{DBTX: tx}
		_, err := issueops.SearchIssuesWithCountsInTx(ctx, rec, "", types.IssueFilter{
			Labels:    []string{"gc:session"},
			Assignee:  &alice,
			Limit:     50,
			SkipWisps: true,
		})
		if err != nil {
			t.Fatalf("SearchIssuesWithCountsInTx: %v", err)
		}
		for _, st := range rec.stmts {
			if strings.Contains(st.query, "JOIN_ORDER(label_filter_0") {
				t.Errorf("assignee + label must not force label-first JOIN_ORDER:\n%s", st.query)
			}
		}

		rec2 := &sqlRecorderDBTX{DBTX: tx}
		_, _, err = issueops.GetReadyWorkWithCountsAndTotalInTx(ctx, rec2, types.WorkFilter{
			Labels:          []string{"gc:session"},
			Status:          types.StatusInProgress,
			IncludeDeferred: true,
			Limit:           50,
		})
		if err != nil {
			t.Fatalf("GetReadyWorkWithCountsAndTotalInTx: %v", err)
		}
		for _, st := range rec2.stmts {
			if strings.Contains(st.query, "JOIN_ORDER(label_filter_0") {
				t.Errorf("rare status + label on ready must not force label-first JOIN_ORDER:\n%s", st.query)
			}
		}
	})

	// 8. Fable Finding 2: SearchCountsSQLWithDriver (label-driven predicate
	// fallback for >1,000 rows) and ordered by-IDs SearchCountsSQL both execute
	// cleanly on real Dolt and match plain predicate counts row-for-row.
	t.Run("label-driven predicate fallback and ordered by-IDs match plain counts", func(t *testing.T) {
		hyd := sqlbuild.CountsHydration{}
		statusOpen := types.StatusOpen
		plan := sqlbuild.BuildLabelDrivenSearch(types.IssueFilter{
			Labels: []string{"gc:session"},
			Status: &statusOpen,
		}, sqlbuild.IssuesFilterTables)
		whereClauses, args, err := sqlbuild.BuildIssueFilterClauses("", plan.Filter, sqlbuild.IssuesFilterTables)
		if err != nil {
			t.Fatalf("BuildIssueFilterClauses: %v", err)
		}
		whereClauses, args = plan.MergeInto(whereClauses, args)
		whereSQL := "WHERE " + strings.Join(whereClauses, " AND ")

		drivenSQL := sqlbuild.SearchCountsSQLWithDriver(
			sqlbuild.IssuesFilterTables, plan.SelectKeyword(), plan.FromSQL,
			whereSQL, "ORDER BY i.id ASC", "", true, hyd,
		)
		rows, err := tx.QueryContext(ctx, drivenSQL, args...)
		if err != nil {
			t.Fatalf("SearchCountsSQLWithDriver failed: %v\nSQL:\n%s", err, drivenSQL)
		}
		defer func() { _ = rows.Close() }()
		var driven []*types.IssueWithCounts
		for rows.Next() {
			iwc, err := issueops.ScanReadyWorkRowWithCounts(rows, hyd)
			if err != nil {
				t.Fatalf("ScanReadyWorkRowWithCounts: %v", err)
			}
			driven = append(driven, iwc)
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("rows.Err: %v", err)
		}
		if len(driven) != 1 || driven[0].Issue.ID != "lp-sess-hit" || driven[0].DependentCount != 1 || driven[0].CommentCount != 1 {
			t.Fatalf("driven = %+v, want [lp-sess-hit] with rdep=1 comments=1", driven)
		}

		orderedSQL, orderedArgs := sqlbuild.SearchCountsSQL(
			sqlbuild.IssuesFilterTables,
			[]string{"lp-sess-parent", "lp-sess-hit", "lp-sess-blocker"},
			"", "ORDER BY i.id ASC", "", true, hyd,
		)
		oRows, err := tx.QueryContext(ctx, orderedSQL, orderedArgs...)
		if err != nil {
			t.Fatalf("ordered by-IDs failed: %v\nSQL:\n%s", err, orderedSQL)
		}
		defer func() { _ = oRows.Close() }()
		var orderedIDs []string
		for oRows.Next() {
			iwc, err := issueops.ScanReadyWorkRowWithCounts(oRows, hyd)
			if err != nil {
				t.Fatalf("ScanReadyWorkRowWithCounts: %v", err)
			}
			orderedIDs = append(orderedIDs, iwc.Issue.ID)
		}
		if err := oRows.Err(); err != nil {
			t.Fatalf("oRows.Err: %v", err)
		}
		if len(orderedIDs) != 3 || orderedIDs[0] != "lp-sess-blocker" || orderedIDs[1] != "lp-sess-hit" || orderedIDs[2] != "lp-sess-parent" {
			t.Fatalf("orderedIDs = %v, want [lp-sess-blocker lp-sess-hit lp-sess-parent]", orderedIDs)
		}
	})

	// 9. Fable Note 6: plain SearchIssuesInTx with label + Limit=0 joins leases
	// and must still drive from [labels.label] -> [issues.id] -> [leases].
	t.Run("plain SearchIssuesInTx with label and leases stays label-driven", func(t *testing.T) {
		rec := &sqlRecorderDBTX{DBTX: tx}
		got, err := issueops.SearchIssuesInTx(ctx, rec, "", types.IssueFilter{
			Labels:        []string{"gc:session"},
			ExcludeStatus: []types.Status{types.StatusClosed},
			SkipWisps:     true,
		})
		if err != nil {
			t.Fatalf("SearchIssuesInTx: %v", err)
		}
		if len(got) != 1 || got[0].ID != "lp-sess-hit" {
			t.Fatalf("got %d rows (%v), want [lp-sess-hit]", len(got), got)
		}
		sawLabelScan := false
		for _, st := range rec.stmts {
			if strings.Contains(st.query, "FROM labels label_filter_0") {
				sawLabelScan = true
				plan := explainPlanLines(t, ctx, db, st.query, st.args...)
				if strings.Contains(plan, "index: [issues.is_blocked,issues.status]") {
					t.Errorf("plain label search scanned open issues:\nSQL:\n%s\nPLAN:\n%s", st.query, plan)
				}
				if !strings.Contains(plan, "index: [labels.label]") || !strings.Contains(plan, "index: [issues.id]") {
					t.Errorf("plain label search must drive [labels.label] -> [issues.id]; plan:\n%s", plan)
				}
			}
		}
		if !sawLabelScan {
			t.Fatal("expected label-driven query in SearchIssuesInTx")
		}
	})

	// 10. Opus F2 / Fable Finding 3: zero-row match on a broken database missing
	// comments or wisp_comments must still return a missing-table error.
	t.Run("zero-row counts search and ready fail loudly when side table is missing", func(t *testing.T) {
		broken := newTestEnv(t, "lpz")
		broken.exec(t, ctx, "RENAME TABLE comments TO comments_renamed_away")

		bDB, bCleanup, err := embeddeddolt.OpenSQL(ctx, broken.dataDir, broken.database, "main")
		if err != nil {
			t.Fatalf("OpenSQL: %v", err)
		}
		defer bCleanup()

		bTx, err := bDB.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("BeginTx: %v", err)
		}
		defer func() { _ = bTx.Rollback() }()

		if got, err := issueops.SearchIssuesWithCountsInTx(ctx, bTx, "", types.IssueFilter{
			Labels:    []string{"nonexistent-label"},
			Limit:     50,
			SkipWisps: true,
		}); err == nil {
			t.Fatalf("zero-row bounded counts search hid missing comments table, returned %d rows", len(got))
		}
		if got, err := issueops.SearchIssuesWithCountsInTx(ctx, bTx, "", types.IssueFilter{
			Labels:    []string{"nonexistent-label"},
			SkipWisps: true,
		}); err == nil {
			t.Fatalf("zero-row unbounded counts search hid missing comments table, returned %d rows", len(got))
		}
		if got, err := issueops.GetReadyWorkWithCountsInTx(ctx, bTx, types.WorkFilter{
			Labels:          []string{"nonexistent-label"},
			IncludeDeferred: true,
		}); err == nil {
			t.Fatalf("zero-row unbounded label ready hid missing comments table, returned %d rows", len(got))
		}
		if got, _, err := issueops.GetReadyWorkWithCountsAndTotalInTx(ctx, bTx, types.WorkFilter{
			Labels:          []string{"nonexistent-label"},
			IncludeDeferred: true,
			Limit:           10,
		}); err == nil {
			t.Fatalf("zero-row bounded label ready hid missing comments table, returned %d rows", len(got))
		}
	})
}
