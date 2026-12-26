package issueops

import (
	"context"
	"fmt"
	"sort"

	"github.com/steveyegge/beads/internal/storage/sqlbuild"
	"github.com/steveyegge/beads/internal/types"
)

func SearchIssuesWithCountsInTx(ctx context.Context, tx DBTX, query string, filter types.IssueFilter) ([]*types.IssueWithCounts, error) {
	wispDepsExist, err := optionalTableExistsInTx(ctx, tx, "wisp_dependencies")
	if err != nil {
		return nil, fmt.Errorf("search issues with counts: wisp dependency probe: %w", err)
	}

	if filter.Ephemeral != nil && *filter.Ephemeral {
		empty, probeErr := wispsTableEmptyOrMissingInTx(ctx, tx)
		if probeErr != nil {
			return nil, fmt.Errorf("search issues with counts: ephemeral wisp probe: %w", probeErr)
		}
		if !empty && wispDepsExist {
			wisps, err := runFilterSearchQueryInTx(ctx, tx, query, filter, WispsFilterTables, true)
			if err != nil && !missingOptionalWispTable(err) {
				return nil, err
			}
			if len(wisps) > 0 {
				return finishSearchIssuesWithCounts(wisps, filter)
			}
		}
		// Fall through: the wisps tier is missing/empty or matched no rows.
		// Mirror SearchIssuesInTx / CountIssuesInTx so count-projection searches
		// also surface a durable issues-table row flagged ephemeral=1 instead of
		// dropping it. Use the same IssuesFilterTables query the non-ephemeral
		// path uses, keeping the GH#4387 count/list cardinality parity for
		// searches that project counts (e.g. `bd search --counts --include-infra`).
		out, err := runFilterSearchQueryInTx(ctx, tx, query, filter, IssuesFilterTables, wispDepsExist)
		if err != nil {
			return nil, err
		}
		return finishSearchIssuesWithCounts(out, filter)
	}

	out, err := runFilterSearchQueryInTx(ctx, tx, query, filter, IssuesFilterTables, wispDepsExist)
	if err != nil {
		return nil, err
	}

	// Skip wisps merge entirely when caller opts out (Q2: perf escape hatch).
	if filter.SkipWisps {
		return finishSearchIssuesWithCounts(out, filter)
	}

	empty, probeErr := wispsTableEmptyOrMissingInTx(ctx, tx)
	if probeErr != nil {
		return nil, fmt.Errorf("search issues with counts: wisp probe: %w", probeErr)
	}
	if empty {
		return finishSearchIssuesWithCounts(out, filter)
	}
	if !wispDepsExist {
		return finishSearchIssuesWithCounts(out, filter)
	}

	wisps, err := runFilterSearchQueryInTx(ctx, tx, query, filter, WispsFilterTables, true)
	if err != nil {
		if missingOptionalWispTable(err) {
			return finishSearchIssuesWithCounts(out, filter)
		}
		return nil, err
	}
	if len(wisps) == 0 {
		return finishSearchIssuesWithCounts(out, filter)
	}

	// Prefer the canonical wisp record when an ID exists in both tables (be-iabdi).
	wispByID := make(map[string]struct{}, len(wisps))
	for _, w := range wisps {
		if w != nil && w.Issue != nil {
			wispByID[w.Issue.ID] = struct{}{}
		}
	}
	var kept []*types.IssueWithCounts
	for _, iwc := range out {
		if iwc == nil || iwc.Issue == nil {
			kept = append(kept, iwc)
			continue
		}
		if _, dup := wispByID[iwc.Issue.ID]; !dup {
			kept = append(kept, iwc)
		}
	}
	kept = append(kept, wisps...)
	return finishSearchIssuesWithCounts(kept, filter)
}

// hydrationFor reads the two hydration opt-outs off a search filter. It is one
// function rather than two field reads at each call site so a path cannot pick
// up one of the pair and quietly drop the other.
func hydrationFor(filter types.IssueFilter) sqlbuild.CountsHydration {
	return sqlbuild.CountsHydration{SkipLabels: filter.SkipLabels, SkipCounts: filter.SkipCounts, Lite: filter.Lite}
}

func runFilterSearchQueryInTx(ctx context.Context, tx DBTX, query string, filter types.IssueFilter, tables FilterTables, includeWispReverseDeps bool) ([]*types.IssueWithCounts, error) {
	plan := sqlbuild.BuildLabelDrivenSearch(filter, tables)
	whereClauses, args, err := BuildIssueFilterClauses(query, plan.Filter, tables)
	if err != nil {
		return nil, err
	}
	whereClauses, args = plan.MergeInto(whereClauses, args)
	whereSQL := ""
	if len(whereClauses) > 0 {
		whereSQL = "WHERE " + joinAnd(whereClauses)
	}
	// A PAGE BOUND IS ONLY EVER PUSHED UNDER AN ORDER THE QUERY CAN EXPRESS —
	// the same rule searchTableInTxT applies on the plain seam. sqlbuild.OrderBy
	// renders no ORDER BY for a Go-side sort key ("id"), and a LIMIT with no
	// ORDER BY returns n rows, not the first n; this is the seam
	// bd query '<expr>' --sort id reaches on the store-shaped backends
	// (storequerier → SearchIssuesWithCounts), where BuildQueryPlan always
	// pushes a bound. So under a Go-side sort the query scans the complete
	// matching ID set and the same eff bound is applied below, after the order
	// exists and before hydrating counts — leaving every downstream count
	// (the merge, the terminal finishSearchIssuesWithCounts trim-then-cap)
	// exactly what the SQL LIMIT used to hand it.
	goSideSort := sqlbuild.IsGoSideSort(filter.SortBy)
	eff := EffectiveSearchLimit(filter.Limit, filter.MaxRows)
	limitSQL := ""
	if eff > 0 && !goSideSort {
		limitSQL = fmt.Sprintf("LIMIT %d", eff)
	}
	hyd := hydrationFor(filter)

	// Path 1: Small bounded SQL-ordered search (eff <= CountsByIDFallbackThreshold).
	// Ordered ID scan -> single-batch JSON_TABLE hydration; never falls back to
	// whole-table GROUP BY.
	if eff > 0 && eff <= sqlbuild.CountsByIDFallbackThreshold && !goSideSort {
		orderBy := sqlbuild.OrderBy(filter.SortBy, filter.SortDesc, tables.Main)
		//nolint:gosec // G201: SQL fragments are built from fixed table/column names and parameterized filters.
		idSQL := fmt.Sprintf("%s%s.id FROM %s %s %s %s",
			plan.SelectKeyword(), tables.Main, plan.FromSQL, whereSQL, orderBy, limitSQL)
		pageIDs, err := querySearchIssueIDsInTx(ctx, tx, tables.Main, idSQL, args)
		if err != nil {
			return nil, err
		}
		if len(pageIDs) == 0 {
			if err := probeCountsSideTablesInTx(ctx, tx, tables, includeWispReverseDeps, hyd); err != nil {
				return nil, err
			}
			return nil, nil
		}
		return hydrateSearchCountsByIDsInTx(ctx, tx, tables, pageIDs, includeWispReverseDeps, hyd)
	}

	// Path 2: Go-side sort ("id"). SQL cannot order this key, so scan the
	// complete matching ID set without a LIMIT, sort and trim in Go, then
	// hydrate by IDs (<= threshold) or fall back to the single-statement
	// predicate form (> threshold).
	if goSideSort {
		//nolint:gosec // G201: SQL fragments are built from fixed table/column names and parameterized filters.
		idSQL := fmt.Sprintf("%s%s.id FROM %s %s",
			plan.SelectKeyword(), tables.Main, plan.FromSQL, whereSQL)
		pageIDs, err := querySearchIssueIDsInTx(ctx, tx, tables.Main, idSQL, args)
		if err != nil {
			return nil, err
		}
		pageIDs = goSideSortAndTrim(pageIDs, func(id string) string { return id }, filter.SortDesc, eff)
		if len(pageIDs) == 0 {
			if err := probeCountsSideTablesInTx(ctx, tx, tables, includeWispReverseDeps, hyd); err != nil {
				return nil, err
			}
			return nil, nil
		}
		if len(pageIDs) <= sqlbuild.CountsByIDFallbackThreshold {
			return hydrateSearchCountsByIDsInTx(ctx, tx, tables, pageIDs, includeWispReverseDeps, hyd)
		}
		countsSQL := sqlbuild.SearchCountsSQLWithDriver(tables, plan.SelectKeyword(), plan.FromSQL, whereSQL, "", "", includeWispReverseDeps, hyd)
		out, err := scanCountsRowsInTx(ctx, tx, tables.Main, countsSQL, args, hyd)
		if err != nil {
			return nil, err
		}
		return goSideSortAndTrim(out, func(iwc *types.IssueWithCounts) string { return iwc.Issue.ID }, filter.SortDesc, eff), nil
	}

	// Path 3: Unbounded or large-limit SQL-ordered search (eff == 0 or
	// eff > CountsByIDFallbackThreshold). Run a cheap unordered LIMIT
	// threshold+1 probe first:
	//   - 0 matches: verify side tables exist and return empty (avoids scanning
	//     side tables on empty planes such as issues when querying open messages).
	//   - 1..threshold matches: complete set fits in one ordered JSON_TABLE batch
	//     (2 statements total, e.g. narrow lane hooks with --limit 0).
	//   - >threshold matches: fall back to the single-statement predicate form
	//     (keeping label-first driving when active) so multi-thousand-row dumps
	//     avoid multi-batch random B-tree lookups.
	//nolint:gosec // G201: SQL fragments are built from fixed table/column names and parameterized filters.
	probeSQL := fmt.Sprintf("%s%s.id FROM %s %s LIMIT %d",
		plan.SelectKeyword(), tables.Main, plan.FromSQL, whereSQL, sqlbuild.CountsByIDFallbackThreshold+1)
	probeIDs, err := querySearchIssueIDsInTx(ctx, tx, tables.Main, probeSQL, args)
	if err != nil {
		return nil, err
	}
	if len(probeIDs) == 0 {
		if err := probeCountsSideTablesInTx(ctx, tx, tables, includeWispReverseDeps, hyd); err != nil {
			return nil, err
		}
		return nil, nil
	}
	orderByI := sqlbuild.OrderBy(filter.SortBy, filter.SortDesc, "i")
	if len(probeIDs) <= sqlbuild.CountsByIDFallbackThreshold {
		countsSQL, idArgs := sqlbuild.SearchCountsSQL(tables, probeIDs, "", orderByI, limitSQL, includeWispReverseDeps, hyd)
		return scanCountsRowsInTx(ctx, tx, tables.Main, countsSQL, idArgs, hyd)
	}
	countsSQL := sqlbuild.SearchCountsSQLWithDriver(tables, plan.SelectKeyword(), plan.FromSQL, whereSQL, orderByI, limitSQL, includeWispReverseDeps, hyd)
	return scanCountsRowsInTx(ctx, tx, tables.Main, countsSQL, args, hyd)
}

// probeCountsSideTablesInTx runs a zero-row query referencing every side table
// SearchCountsSQL reads so a zero-row match on a broken database still fails
// loudly instead of hiding missing leases/labels/dependencies/comments tables.
//
//nolint:gosec // G201: probe SQL is built from fixed table constants only.
func probeCountsSideTablesInTx(ctx context.Context, tx DBTX, tables FilterTables, includeWispReverseDeps bool, hyd sqlbuild.CountsHydration) error {
	probeSQL := sqlbuild.CountsSideTablesProbeSQL(tables, includeWispReverseDeps, hyd)
	rows, err := tx.QueryContext(ctx, probeSQL)
	if err != nil {
		return fmt.Errorf("search count %s: %w", tables.Main, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("search count %s: rows: %w", tables.Main, err)
	}
	return nil
}

// querySearchIssueIDsInTx executes a narrow ID-selection query and returns
// unique issue IDs preserving scan order.
//
//nolint:gosec // G201: query is builder-produced; user input rides ? placeholders.
func querySearchIssueIDsInTx(ctx context.Context, tx DBTX, mainTable, query string, args []interface{}) ([]string, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("search count %s: %w", mainTable, err)
	}
	defer func() { _ = rows.Close() }()

	var ids []string
	seen := make(map[string]struct{})
	for rows.Next() {
		var id string
		if scanErr := rows.Scan(&id); scanErr != nil {
			return nil, fmt.Errorf("search count %s: scan id: %w", mainTable, scanErr)
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("search count %s: rows: %w", mainTable, err)
	}
	return ids, nil
}

// hydrateSearchCountsByIDsInTx hydrates IssueWithCounts rows for an explicit
// ordered slice of IDs via SearchCountsSQL's by-IDs form, chunking into
// sqlbuild.CountsHydrationBatchSize batches and restoring the caller's exact ID
// order.
func hydrateSearchCountsByIDsInTx(ctx context.Context, tx DBTX, tables FilterTables, pageIDs []string, includeWispReverseDeps bool, hyd sqlbuild.CountsHydration) ([]*types.IssueWithCounts, error) {
	if len(pageIDs) == 0 {
		return nil, nil
	}
	byID := make(map[string]*types.IssueWithCounts, len(pageIDs))
	for start := 0; start < len(pageIDs); start += sqlbuild.CountsHydrationBatchSize {
		end := start + sqlbuild.CountsHydrationBatchSize
		if end > len(pageIDs) {
			end = len(pageIDs)
		}
		countsSQL, idArgs := sqlbuild.SearchCountsSQL(tables, pageIDs[start:end], "", "", "", includeWispReverseDeps, hyd)
		rows, scanErr := scanCountsRowsInTx(ctx, tx, tables.Main, countsSQL, idArgs, hyd)
		if scanErr != nil {
			return nil, scanErr
		}
		for _, r := range rows {
			if r != nil && r.Issue != nil {
				byID[r.Issue.ID] = r
			}
		}
	}
	ordered := make([]*types.IssueWithCounts, 0, len(pageIDs))
	for _, id := range pageIDs {
		if r, ok := byID[id]; ok {
			ordered = append(ordered, r)
		}
	}
	return ordered, nil
}

// scanCountsRowsInTx runs a prebuilt counts mega-query and hydrates each row
// through ScanReadyWorkRowWithCounts, deduping by issue ID. It is the single
// scan/dedupe loop shared by the predicate-form search path and the by-IDs
// ready-counts path.
//
//nolint:gosec // G201: query is builder-produced; user input rides ? placeholders.
func scanCountsRowsInTx(ctx context.Context, tx DBTX, mainTable, query string, args []interface{}, hyd sqlbuild.CountsHydration) ([]*types.IssueWithCounts, error) {
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("search count %s: %w", mainTable, err)
	}
	defer func() { _ = rows.Close() }()

	var out []*types.IssueWithCounts
	seen := make(map[string]bool)
	for rows.Next() {
		iwc, scanErr := ScanReadyWorkRowWithCounts(rows, hyd)
		if scanErr != nil {
			return nil, scanErr
		}
		if iwc == nil || iwc.Issue == nil {
			continue
		}
		if seen[iwc.Issue.ID] {
			continue
		}
		seen[iwc.Issue.ID] = true
		out = append(out, iwc)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("search count %s: rows: %w", mainTable, err)
	}
	return out, nil
}

// finishSearchIssuesWithCounts is the single terminal hook every
// SearchIssuesWithCountsInTx exit path routes through: it sorts the merged
// result, applies the caller-facing Limit trim, and only then enforces the
// defensive MaxRows cap (be-x42v) on the delivered count — mirroring
// searchInTx's trimToSearchLimit-before-EnforceMaxRowsCap ordering and
// finishReadyWorkWithCounts in ready_work_counts.go.
//
// Trim-before-cap matters for the merged (issues+wisps) case:
// runFilterSearchQueryInTx sizes each leg's SQL LIMIT independently via
// EffectiveSearchLimit(filter.Limit, filter.MaxRows), so the merged
// pre-trim slice can hold up to ~2x that per-leg bound — e.g. Limit=2,
// MaxRows=5, 3 rows in each table merges to 6, which would trip MaxRows
// even though the page actually handed back to the caller (trimmed to
// Limit=2) is well within the cap. Checking the cap against the delivered
// count instead avoids that false positive.
//
// This does not weaken cap enforcement for a single-source result: a lone
// query's LIMIT is already bounded to at most max(Limit, MaxRows+1), so its
// result never exceeds Limit when Limit>0 and the trim is a no-op there —
// only the two-source merge can produce more rows than Limit pre-trim, and
// a genuine overage (Limit=0, or Limit>MaxRows overage that survives the
// trim) still fires.
func finishSearchIssuesWithCounts(items []*types.IssueWithCounts, filter types.IssueFilter) ([]*types.IssueWithCounts, error) {
	sortSearchIssuesWithCounts(items, filter.SortBy, filter.SortDesc)
	if filter.Limit > 0 && len(items) > filter.Limit {
		items = items[:filter.Limit]
	}
	if err := EnforceMaxRowsCap(len(items), filter.MaxRows, filter.MaxRowsSource); err != nil {
		return nil, err
	}
	return items, nil
}

// sortSearchIssuesWithCounts must order the merged issues+wisps rows the same
// way sqlbuild.OrderBy orders each per-table query; otherwise the limit cut in
// finishSearchIssuesWithCounts keeps a different row set than SQL selected.
func sortSearchIssuesWithCounts(items []*types.IssueWithCounts, sortBy string, sortDesc bool) {
	if len(items) <= 1 {
		return
	}
	sort.SliceStable(items, func(i, j int) bool {
		a, b := items[i], items[j]
		if a == nil || a.Issue == nil {
			return false
		}
		if b == nil || b.Issue == nil {
			return true
		}
		return sqlbuild.Less(a.Issue, b.Issue, sortBy, sortDesc)
	})
}

func joinAnd(clauses []string) string {
	switch len(clauses) {
	case 0:
		return ""
	case 1:
		return clauses[0]
	}
	total := 0
	for _, c := range clauses {
		total += len(c)
	}
	total += 5 * (len(clauses) - 1)
	buf := make([]byte, 0, total)
	for i, c := range clauses {
		if i > 0 {
			buf = append(buf, " AND "...)
		}
		buf = append(buf, c...)
	}
	return string(buf)
}
