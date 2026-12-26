package issueops

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/steveyegge/beads/internal/storage/sqlbuild"
	"github.com/steveyegge/beads/internal/types"
)

func TestSearchIssuesWithCountsAppliesLimitToEachSourceQuery(t *testing.T) {
	t.Parallel()

	_, mock, tx := beginMockTx(t)
	mock.ExpectQuery(`SELECT 1 FROM wisp_dependencies LIMIT 1`).
		WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
	mock.ExpectQuery(`(?s)SELECT issues\.id FROM issues.*ORDER BY issues\.priority ASC, issues\.created_at DESC, issues\.id ASC\s+LIMIT 3`).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectQuery(`SELECT 1 FROM leases WHERE 1 = 0`).
		WillReturnRows(sqlmock.NewRows([]string{"1"}))
	mock.ExpectQuery(`SELECT 1 FROM wisps LIMIT 1`).
		WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
	mock.ExpectQuery(`(?s)SELECT wisps\.id FROM wisps.*ORDER BY wisps\.priority ASC, wisps\.created_at DESC, wisps\.id ASC\s+LIMIT 3`).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectQuery(`SELECT 1 FROM leases WHERE 1 = 0`).
		WillReturnRows(sqlmock.NewRows([]string{"1"}))

	got, err := SearchIssuesWithCountsInTx(context.Background(), tx, "", types.IssueFilter{Limit: 3})
	if err != nil {
		t.Fatalf("SearchIssuesWithCountsInTx: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("SearchIssuesWithCountsInTx returned %d rows, want none", len(got))
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// Regression for bd-6dnrw.42: SkipWisps must suppress the wisps probe and
// merge, matching SearchIssuesInTx and the domain/db counts path. sqlmock
// rejects any query without a matching expectation, so only the
// wisp_dependencies probe, the issues probe, and its side-table check may run.
func TestSearchIssuesWithCountsHonorsSkipWisps(t *testing.T) {
	t.Parallel()

	_, mock, tx := beginMockTx(t)
	mock.ExpectQuery(`SELECT 1 FROM wisp_dependencies LIMIT 1`).
		WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
	mock.ExpectQuery(`(?s)SELECT issues\.id FROM issues.*LIMIT 1001`).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectQuery(`SELECT 1 FROM leases WHERE 1 = 0`).
		WillReturnRows(sqlmock.NewRows([]string{"1"}))

	got, err := SearchIssuesWithCountsInTx(context.Background(), tx, "", types.IssueFilter{SkipWisps: true})
	if err != nil {
		t.Fatalf("SearchIssuesWithCountsInTx: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("SearchIssuesWithCountsInTx returned %d rows, want none", len(got))
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// Regression for bd-6dnrw.43: SortBy/SortDesc must reach the per-table SQL
// ORDER BY; otherwise LIMIT is applied under priority order and the wrong
// row SET survives (not just the wrong order).
func TestSearchIssuesWithCountsPushesSortIntoSQL(t *testing.T) {
	t.Parallel()

	_, mock, tx := beginMockTx(t)
	mock.ExpectQuery(`SELECT 1 FROM wisp_dependencies LIMIT 1`).
		WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
	mock.ExpectQuery(`(?s)SELECT issues\.id FROM issues.*ORDER BY issues\.created_at DESC, issues\.id ASC\s+LIMIT 2`).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectQuery(`SELECT 1 FROM leases WHERE 1 = 0`).
		WillReturnRows(sqlmock.NewRows([]string{"1"}))
	mock.ExpectQuery(`SELECT 1 FROM wisps LIMIT 1`).
		WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
	mock.ExpectQuery(`(?s)SELECT wisps\.id FROM wisps.*ORDER BY wisps\.created_at DESC, wisps\.id ASC\s+LIMIT 2`).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectQuery(`SELECT 1 FROM leases WHERE 1 = 0`).
		WillReturnRows(sqlmock.NewRows([]string{"1"}))

	filter := types.IssueFilter{SortBy: "created", Limit: 2}
	if _, err := SearchIssuesWithCountsInTx(context.Background(), tx, "", filter); err != nil {
		t.Fatalf("SearchIssuesWithCountsInTx: %v", err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatalf("unmet SQL expectations: %v", err)
	}
}

// Regression for bd-6dnrw.43 (merge half): when issues and wisps results are
// merged before the limit cut, the in-memory sort must follow the requested
// SortBy, or the surviving row set reverts to priority order.
func TestFinishSearchIssuesWithCountsTruncatesByRequestedSort(t *testing.T) {
	t.Parallel()

	at := func(day int) time.Time {
		return time.Date(2026, 6, day, 0, 0, 0, 0, time.UTC)
	}
	iwc := func(id string, priority int, created time.Time) *types.IssueWithCounts {
		return &types.IssueWithCounts{Issue: &types.Issue{ID: id, Priority: priority, CreatedAt: created}}
	}
	// P0 but oldest; the two newest are low priority.
	items := []*types.IssueWithCounts{
		iwc("bd-old-p0", 0, at(1)),
		iwc("bd-new-p3", 3, at(9)),
		iwc("bd-mid-p2", 2, at(5)),
		iwc("bd-newest-p4", 4, at(10)),
	}

	got, err := finishSearchIssuesWithCounts(items, types.IssueFilter{SortBy: "created", Limit: 2})
	if err != nil {
		t.Fatalf("sort=created limit=2: unexpected error: %v", err)
	}
	if len(got) != 2 || got[0].Issue.ID != "bd-newest-p4" || got[1].Issue.ID != "bd-new-p3" {
		ids := make([]string, len(got))
		for i, g := range got {
			ids[i] = g.Issue.ID
		}
		t.Fatalf("sort=created limit=2 kept %v, want [bd-newest-p4 bd-new-p3]", ids)
	}

	// SortDesc flips the per-key default direction: created becomes ASC.
	got, err = finishSearchIssuesWithCounts(items, types.IssueFilter{SortBy: "created", SortDesc: true, Limit: 2})
	if err != nil {
		t.Fatalf("sort=created desc limit=2: unexpected error: %v", err)
	}
	if len(got) != 2 || got[0].Issue.ID != "bd-old-p0" || got[1].Issue.ID != "bd-mid-p2" {
		ids := make([]string, len(got))
		for i, g := range got {
			ids[i] = g.Issue.ID
		}
		t.Fatalf("sort=created desc limit=2 kept %v, want [bd-old-p0 bd-mid-p2]", ids)
	}

	// Default (no SortBy) keeps the historical priority/created/id order.
	got, err = finishSearchIssuesWithCounts(items, types.IssueFilter{Limit: 2})
	if err != nil {
		t.Fatalf("default sort limit=2: unexpected error: %v", err)
	}
	if len(got) != 2 || got[0].Issue.ID != "bd-old-p0" || got[1].Issue.ID != "bd-mid-p2" {
		ids := make([]string, len(got))
		for i, g := range got {
			ids[i] = g.Issue.ID
		}
		t.Fatalf("default sort limit=2 kept %v, want [bd-old-p0 bd-mid-p2]", ids)
	}
}

// TestSearchIssuesWithCountsLabelFilterNoWholeTableGroup verifies that a
// label-filtered counts search drives from the label index in an ID-only phase
// without any whole-table GROUP BY or JSON_ARRAYAGG, skips hydration entirely
// when zero IDs match, and constrains every aggregate subquery to matched IDs.
func TestSearchIssuesWithCountsLabelFilterNoWholeTableGroup(t *testing.T) {
	t.Parallel()

	var captured []string
	matcher := sqlmock.QueryMatcherFunc(func(expectedSQL, actualSQL string) error {
		captured = append(captured, actualSQL)
		return sqlmock.QueryMatcherRegexp.Match(expectedSQL, actualSQL)
	})
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(matcher))
	if err != nil {
		t.Fatalf("sqlmock.New: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	mock.ExpectBegin()
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatalf("BeginTx: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })

	mock.ExpectQuery(`SELECT 1 FROM wisp_dependencies LIMIT 1`).
		WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
	mock.ExpectQuery(`(?s).*`).
		WillReturnRows(sqlmock.NewRows([]string{"id"}))
	mock.ExpectQuery(`SELECT 1 FROM leases WHERE 1 = 0`).
		WillReturnRows(sqlmock.NewRows([]string{"1"}))

	filter := types.IssueFilter{
		Labels:         []string{"gc:session"},
		MetadataFields: map[string]string{"alias": "mayor"},
		ExcludeStatus:  []types.Status{types.StatusClosed, types.StatusPinned},
		Limit:          51,
		SkipWisps:      true,
	}
	got, err := SearchIssuesWithCountsInTx(context.Background(), tx, "", filter)
	if err != nil {
		t.Fatalf("SearchIssuesWithCountsInTx: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("got %d rows, want 0", len(got))
	}
	if len(captured) != 3 {
		t.Fatalf("captured %d queries, want 3 (wisp_dependencies probe + ID scan + side-table probe)", len(captured))
	}
	idQuery := captured[1]
	if !strings.Contains(idQuery, "JOIN_ORDER(label_filter_0, issues)") || !strings.Contains(idQuery, "LOOKUP_JOIN(label_filter_0, issues)") {
		t.Errorf("label search must hint label-driven lookup join; got:\n%s", idQuery)
	}
	if !strings.Contains(idQuery, "FROM labels label_filter_0") {
		t.Errorf("label search must drive FROM labels label_filter_0; got:\n%s", idQuery)
	}
	for _, forbidden := range []string{"GROUP BY", "JSON_ARRAYAGG", "LEFT JOIN"} {
		if strings.Contains(idQuery, forbidden) {
			t.Errorf("phase-1 label ID query must not contain %q; got:\n%s", forbidden, idQuery)
		}
	}
	if !strings.Contains(captured[2], "WHERE 1 = 0") {
		t.Errorf("zero-row match must run WHERE 1 = 0 side-table probe; got:\n%s", captured[2])
	}
}

// TestSearchIssuesWithCountsUnboundedProbeAndFallback pins the hybrid threshold
// for unbounded (Limit=0) lists: <=1,000 matches hydrate in one ordered
// JSON_TABLE batch (avoiding whole-table GROUP BY on narrow hooks), while
// >1,000 matches fall back to the single-statement predicate form (avoiding
// multi-batch random seeks on multi-thousand-row message dumps).
func TestSearchIssuesWithCountsUnboundedProbeAndFallback(t *testing.T) {
	t.Parallel()

	t.Run("small_unbounded_uses_single_ordered_json_table_batch", func(t *testing.T) {
		t.Parallel()
		var captured []string
		mock, tx := beginCapturingMockTx(t, &captured)

		mock.ExpectQuery(`SELECT 1 FROM wisp_dependencies LIMIT 1`).
			WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
		mock.ExpectQuery(`(?s)SELECT issues\.id FROM issues.*LIMIT 1001`).
			WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow("bd-1").AddRow("bd-2"))
		mock.ExpectQuery(`(?s)JSON_TABLE.*JOIN issues i.*ORDER BY i\.created_at DESC, i\.id ASC`).
			WillReturnRows(sqlmock.NewRows([]string{"id"}))

		_, err := SearchIssuesWithCountsInTx(context.Background(), tx, "", types.IssueFilter{
			SortBy:    "created",
			SkipWisps: true,
		})
		if err != nil {
			t.Fatalf("SearchIssuesWithCountsInTx: %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet SQL expectations: %v", err)
		}
		if strings.Contains(captured[1], "ORDER BY") {
			t.Errorf("unbounded probe must omit ORDER BY so Dolt stops at row %d:\n%s", sqlbuild.CountsByIDFallbackThreshold+1, captured[1])
		}
	})

	t.Run("large_unbounded_falls_back_to_predicate_form", func(t *testing.T) {
		t.Parallel()
		var captured []string
		mock, tx := beginCapturingMockTx(t, &captured)

		probeRows := sqlmock.NewRows([]string{"id"})
		for i := 0; i <= sqlbuild.CountsByIDFallbackThreshold; i++ {
			probeRows.AddRow(fmt.Sprintf("bd-%04d", i))
		}
		mock.ExpectQuery(`SELECT 1 FROM wisp_dependencies LIMIT 1`).
			WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
		mock.ExpectQuery(`(?s)SELECT issues\.id FROM issues.*LIMIT 1001`).
			WillReturnRows(probeRows)
		mock.ExpectQuery(`(?s)FROM \(\s*SELECT i\.\*\s+FROM issues i.*ORDER BY i\.priority ASC`).
			WillReturnRows(sqlmock.NewRows([]string{"id"}))

		statusOpen := types.StatusOpen
		_, err := SearchIssuesWithCountsInTx(context.Background(), tx, "", types.IssueFilter{
			Status:    &statusOpen,
			SkipWisps: true,
		})
		if err != nil {
			t.Fatalf("SearchIssuesWithCountsInTx: %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet SQL expectations: %v", err)
		}
		if strings.Contains(captured[2], "JSON_TABLE") {
			t.Errorf("fallback past threshold must use predicate form, not JSON_TABLE:\n%s", captured[2])
		}
	})

	t.Run("large_unbounded_with_label_keeps_label_driver_in_predicate_fallback", func(t *testing.T) {
		t.Parallel()
		var captured []string
		mock, tx := beginCapturingMockTx(t, &captured)

		probeRows := sqlmock.NewRows([]string{"id"})
		for i := 0; i <= sqlbuild.CountsByIDFallbackThreshold; i++ {
			probeRows.AddRow(fmt.Sprintf("bd-%04d", i))
		}
		mock.ExpectQuery(`SELECT 1 FROM wisp_dependencies LIMIT 1`).
			WillReturnRows(sqlmock.NewRows([]string{"1"}).AddRow(1))
		mock.ExpectQuery(`(?s)JOIN_ORDER\(label_filter_0, issues\).*LIMIT 1001`).
			WillReturnRows(probeRows)
		mock.ExpectQuery(`(?s)FROM \(\s*SELECT /\*\+ JOIN_ORDER\(label_filter_0, issues\).*issues\.\*\s+FROM labels label_filter_0 JOIN issues`).
			WillReturnRows(sqlmock.NewRows([]string{"id"}))

		_, err := SearchIssuesWithCountsInTx(context.Background(), tx, "", types.IssueFilter{
			Labels:    []string{"owner:citadel"},
			SkipWisps: true,
		})
		if err != nil {
			t.Fatalf("SearchIssuesWithCountsInTx: %v", err)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatalf("unmet SQL expectations: %v", err)
		}
	})
}
