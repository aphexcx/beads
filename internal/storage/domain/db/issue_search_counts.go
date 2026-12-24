package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/steveyegge/beads/internal/storage/dberrors"
	"github.com/steveyegge/beads/internal/storage/domain"
	"github.com/steveyegge/beads/internal/storage/issueops"
	"github.com/steveyegge/beads/internal/storage/sqlbuild"
	"github.com/steveyegge/beads/internal/types"
)

func (r *issueSQLRepositoryImpl) searchAcrossIssuesAndWispsWithCounts(ctx context.Context, query string, filter types.IssueFilter) (domain.SearchCountsPage, error) {
	wispDepsExist, err := r.optionalTableExists(ctx, "wisp_dependencies")
	if err != nil {
		return domain.SearchCountsPage{}, fmt.Errorf("search issues with counts: wisp dependency probe: %w", err)
	}

	if filter.Ephemeral != nil && *filter.Ephemeral {
		empty, probeErr := r.wispsTableEmptyOrMissing(ctx)
		if probeErr != nil {
			return domain.SearchCountsPage{}, fmt.Errorf("search issues with counts: ephemeral wisp probe: %w", probeErr)
		}
		if empty || !wispDepsExist {
			return domain.SearchCountsPage{}, nil
		}
		return r.runFilterSearchQuery(ctx, query, filter, wispsFilterTables, true)
	}

	if filter.SkipWisps {
		return r.runFilterSearchQuery(ctx, query, filter, issuesFilterTables, wispDepsExist)
	}

	empty, probeErr := r.wispsTableEmptyOrMissing(ctx)
	if probeErr != nil {
		return domain.SearchCountsPage{}, fmt.Errorf("search issues with counts: wisp probe: %w", probeErr)
	}
	if empty || !wispDepsExist {
		return r.runFilterSearchQuery(ctx, query, filter, issuesFilterTables, wispDepsExist)
	}

	return r.searchUnionWithCounts(ctx, query, filter, wispDepsExist)
}

func (r *issueSQLRepositoryImpl) searchUnionWithCounts(ctx context.Context, query string, filter types.IssueFilter, wispDepsExist bool) (domain.SearchCountsPage, error) {
	outerOrderBy := unionOrderBySQL(filter.SortBy, filter.SortDesc)
	window := searchWindowForFilter(filter)
	legWindow := legWindowSQL(outerOrderBy, window)

	iSub, iArgs, err := r.buildUnionSubquery(query, filter, issuesFilterTables, "i", legWindow)
	if err != nil {
		return domain.SearchCountsPage{}, fmt.Errorf("search union with counts (issues): %w", err)
	}
	wSub, wArgs, err := r.buildUnionSubquery(query, filter, wispsFilterTables, "w", legWindow)
	if err != nil {
		return domain.SearchCountsPage{}, fmt.Errorf("search union with counts (wisps): %w", err)
	}

	// EACH LEG IS PARENTHESIZED, and it is not decoration. A leg that carries
	// its own ORDER BY and LIMIT (legWindowSQL) is a syntax error inside a bare
	// UNION ALL — the engine reads the clause as belonging to the union — so the
	// parentheses are what let the window be pushed down at all.
	//nolint:gosec // G201: subqueries built from hardcoded table names and ? placeholders.
	unionSQL := fmt.Sprintf("SELECT id, src FROM ((%s) UNION ALL (%s)) merged %s %s",
		iSub, wSub, outerOrderBy, window.sql)

	args := make([]any, 0, len(iArgs)+len(wArgs))
	args = append(args, iArgs...)
	args = append(args, wArgs...)

	rows, err := r.runner.QueryContext(ctx, unionSQL, args...)
	if err != nil {
		return domain.SearchCountsPage{}, fmt.Errorf("search union with counts: %w", err)
	}
	page, err := scanIDSrcPage(rows)
	if err != nil {
		return domain.SearchCountsPage{}, fmt.Errorf("search union with counts: %w", err)
	}
	page.sortGoSide(filter.SortBy, filter.SortDesc)
	hasMore, err := page.finishWindow(window)
	if err != nil {
		return domain.SearchCountsPage{}, err
	}

	issuesByID, err := r.fetchCountsByIDs(ctx, page.issueIDs, issuesFilterTables, wispDepsExist, hydrationFor(filter))
	if err != nil {
		return domain.SearchCountsPage{}, fmt.Errorf("search union with counts (hydrate issues): %w", err)
	}
	wispsByID, err := r.fetchCountsByIDs(ctx, page.wispIDs, wispsFilterTables, true, hydrationFor(filter))
	if err != nil && !missingOptionalWispTable(err) {
		return domain.SearchCountsPage{}, fmt.Errorf("search union with counts (hydrate wisps): %w", err)
	}

	out := reassembleBySrc(page.ordered, issuesByID, wispsByID)
	return domain.SearchCountsPage{Items: out, HasMore: hasMore}, nil
}

// hydrationFor reads the hydration opt-outs off a search filter, matching the
// store-backed path's helper of the same name (internal/storage/issueops).
// Both bodies must read the same fields off the same filter or a caller that
// set one would get different columns from the two backends.
func hydrationFor(filter types.IssueFilter) sqlbuild.CountsHydration {
	return sqlbuild.CountsHydration{SkipLabels: filter.SkipLabels, SkipCounts: filter.SkipCounts, Lite: filter.Lite}
}

// readyHydrationFor is the WORK-filter twin, matching
// issueops.readyHydrationFor. See it for why a ready filter carries Lite and
// neither of the other two.
func readyHydrationFor(filter types.WorkFilter) sqlbuild.CountsHydration {
	return sqlbuild.CountsHydration{Lite: filter.Lite}
}

// fetchCountsByIDs hydrates counts rows for explicit IDs via the by-IDs form
// of the counts mega-query, which also constrains every aggregate subquery to
// the matched IDs (row order is restored by the caller). IDs are chunked into
// sqlbuild.CountsHydrationBatchSize JSON_TABLE batches (mirrors
// issueops.hydrateSearchCountsByIDsInTx).
func (r *issueSQLRepositoryImpl) fetchCountsByIDs(ctx context.Context, ids []string, tables filterTables, includeWispReverseDeps bool, hyd sqlbuild.CountsHydration) (map[string]*types.IssueWithCounts, error) {
	out := make(map[string]*types.IssueWithCounts, len(ids))
	err := forEachIDBatchSized(ids, sqlbuild.CountsHydrationBatchSize, func(batch []string) error {
		countsSQL, args := sqlbuild.SearchCountsSQL(tables, batch, "", "", "", includeWispReverseDeps, hyd)
		items, err := r.scanCountsQuery(ctx, tables, countsSQL, args, hyd)
		if err != nil {
			return err
		}
		for _, iwc := range items {
			if iwc == nil || iwc.Issue == nil {
				continue
			}
			out[iwc.Issue.ID] = iwc
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (r *issueSQLRepositoryImpl) runFilterSearchQuery(ctx context.Context, query string, filter types.IssueFilter, tables filterTables, includeWispReverseDeps bool) (domain.SearchCountsPage, error) {
	plan := buildLabelDrivenSearch(filter, tables)
	whereClauses, args, err := buildIssueFilterClauses(query, plan.Filter, tables)
	if err != nil {
		return domain.SearchCountsPage{}, err
	}
	whereClauses, args = plan.MergeInto(whereClauses, args)
	whereSQL := ""
	if len(whereClauses) > 0 {
		whereSQL = "WHERE " + strings.Join(whereClauses, " AND ")
	}
	hyd := hydrationFor(filter)
	goSideSort := sqlbuild.IsGoSideSort(filter.SortBy)
	window := searchWindowForFilter(filter)

	// Path 1: Small bounded SQL-ordered search (Limit in 1..threshold).
	if !goSideSort && filter.Limit > 0 && filter.Limit <= sqlbuild.CountsByIDFallbackThreshold {
		ids, hasMore, err := r.scanFilterIDs(ctx, plan.SelectKeyword(), plan.FromSQL, whereSQL, args, filter, tables)
		if err != nil {
			return domain.SearchCountsPage{}, err
		}
		if len(ids) == 0 {
			if err := r.probeCountsSideTables(ctx, tables, includeWispReverseDeps, hyd); err != nil {
				return domain.SearchCountsPage{}, err
			}
			return domain.SearchCountsPage{HasMore: hasMore}, nil
		}
		byID, err := r.fetchCountsByIDs(ctx, ids, tables, includeWispReverseDeps, hyd)
		if err != nil {
			return domain.SearchCountsPage{}, fmt.Errorf("search count %s (hydrate): %w", tables.Main, err)
		}
		return domain.SearchCountsPage{Items: orderByIDs(ids, byID), HasMore: hasMore}, nil
	}

	// Path 2: Go-side sort ("id"). Scan full matching IDs without a page bound,
	// apply window in Go, then hydrate by IDs (<=threshold) or fall back to
	// single-statement predicate form (>threshold).
	if goSideSort {
		ids, hasMore, err := r.scanFilterIDs(ctx, plan.SelectKeyword(), plan.FromSQL, whereSQL, args, filter, tables)
		if err != nil {
			return domain.SearchCountsPage{}, err
		}
		if len(ids) == 0 {
			if err := r.probeCountsSideTables(ctx, tables, includeWispReverseDeps, hyd); err != nil {
				return domain.SearchCountsPage{}, err
			}
			return domain.SearchCountsPage{HasMore: hasMore}, nil
		}
		if len(ids) <= sqlbuild.CountsByIDFallbackThreshold {
			byID, err := r.fetchCountsByIDs(ctx, ids, tables, includeWispReverseDeps, hyd)
			if err != nil {
				return domain.SearchCountsPage{}, fmt.Errorf("search count %s (hydrate): %w", tables.Main, err)
			}
			return domain.SearchCountsPage{Items: orderByIDs(ids, byID), HasMore: hasMore}, nil
		}
		countsSQL := sqlbuild.SearchCountsSQLWithDriver(tables, plan.SelectKeyword(), plan.FromSQL, whereSQL, "", window.sql, includeWispReverseDeps, hyd)
		items, err := r.scanCountsQuery(ctx, tables, countsSQL, args, hyd)
		if err != nil {
			return domain.SearchCountsPage{}, err
		}
		sortRowsGoSide(items, func(iwc *types.IssueWithCounts) string { return iwc.Issue.ID }, filter.SortBy, filter.SortDesc)
		items, hasMore, err = finishWindow(items, window)
		if err != nil {
			return domain.SearchCountsPage{}, err
		}
		return domain.SearchCountsPage{Items: items, HasMore: hasMore}, nil
	}

	// Path 3: Unbounded or large-limit SQL-ordered search. Probe unordered with
	// LIMIT threshold+1; <=threshold hydrates in one ordered JSON_TABLE batch,
	// >threshold falls back to the single-statement predicate form.
	probeIDs, err := r.scanProbeIDs(ctx, plan.SelectKeyword(), plan.FromSQL, whereSQL, args, tables, sqlbuild.CountsByIDFallbackThreshold+1)
	if err != nil {
		return domain.SearchCountsPage{}, err
	}
	if len(probeIDs) == 0 {
		if err := r.probeCountsSideTables(ctx, tables, includeWispReverseDeps, hyd); err != nil {
			return domain.SearchCountsPage{}, err
		}
		return domain.SearchCountsPage{}, nil
	}
	orderByI := orderBySQL(filter.SortBy, filter.SortDesc, "i")
	if len(probeIDs) <= sqlbuild.CountsByIDFallbackThreshold {
		countsSQL, idArgs := sqlbuild.SearchCountsSQL(tables, probeIDs, "", orderByI, window.sql, includeWispReverseDeps, hyd)
		items, err := r.scanCountsQuery(ctx, tables, countsSQL, idArgs, hyd)
		if err != nil {
			return domain.SearchCountsPage{}, err
		}
		items, hasMore, err := finishWindow(items, window)
		if err != nil {
			return domain.SearchCountsPage{}, err
		}
		return domain.SearchCountsPage{Items: items, HasMore: hasMore}, nil
	}
	countsSQL := sqlbuild.SearchCountsSQLWithDriver(tables, plan.SelectKeyword(), plan.FromSQL, whereSQL, orderByI, window.sql, includeWispReverseDeps, hyd)
	items, err := r.scanCountsQuery(ctx, tables, countsSQL, args, hyd)
	if err != nil {
		return domain.SearchCountsPage{}, err
	}
	items, hasMore, err := finishWindow(items, window)
	if err != nil {
		return domain.SearchCountsPage{}, err
	}
	return domain.SearchCountsPage{Items: items, HasMore: hasMore}, nil
}

func (r *issueSQLRepositoryImpl) scanProbeIDs(ctx context.Context, selectKw, fromSQL, whereSQL string, args []any, tables filterTables, limit int) ([]string, error) {
	//nolint:gosec // G201: SQL fragments from fixed table names and parameterized filters; limit is an int.
	probeSQL := fmt.Sprintf(`%s%s.id FROM %s %s LIMIT %d`,
		selectKw, tables.Main, fromSQL, whereSQL, limit)
	rows, err := r.runner.QueryContext(ctx, probeSQL, args...)
	if err != nil {
		return nil, fmt.Errorf("search %s (id probe): %w", tables.Main, err)
	}
	defer func() { _ = rows.Close() }()

	var ids []string
	seen := make(map[string]struct{})
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("search %s (id probe): scan: %w", tables.Main, err)
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("search %s (id probe): rows: %w", tables.Main, err)
	}
	return ids, nil
}

//nolint:gosec // G201: probe SQL is built from fixed table constants only.
func (r *issueSQLRepositoryImpl) probeCountsSideTables(ctx context.Context, tables filterTables, includeWispReverseDeps bool, hyd sqlbuild.CountsHydration) error {
	probeSQL := sqlbuild.CountsSideTablesProbeSQL(tables, includeWispReverseDeps, hyd)
	rows, err := r.runner.QueryContext(ctx, probeSQL)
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

// scanCountsQuery runs a prebuilt counts mega-query and hydrates each row,
// deduping by issue ID (mirrors issueops.scanCountsRowsInTx).
func (r *issueSQLRepositoryImpl) scanCountsQuery(ctx context.Context, tables filterTables, query string, args []any, hyd sqlbuild.CountsHydration) ([]*types.IssueWithCounts, error) {
	rows, err := r.runner.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("search count %s: %w", tables.Main, err)
	}
	defer func() { _ = rows.Close() }()

	var out []*types.IssueWithCounts
	seen := make(map[string]bool)
	for rows.Next() {
		iwc, scanErr := scanReadyWorkRowWithCounts(rows, hyd)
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
		return nil, fmt.Errorf("search count %s: rows: %w", tables.Main, err)
	}
	return out, nil
}

func (r *issueSQLRepositoryImpl) optionalTableExists(ctx context.Context, table string) (bool, error) {
	var probe int
	//nolint:gosec // G201: table is a hardcoded constant from caller (issues, wisps, dependencies, wisp_dependencies, ...).
	err := r.runner.QueryRowContext(ctx, fmt.Sprintf("SELECT 1 FROM %s LIMIT 1", table)).Scan(&probe)
	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, sql.ErrNoRows):
		return true, nil
	case dberrors.IsTableNotExist(err):
		return false, nil
	default:
		return false, err
	}
}

// scanReadyWorkRowWithCounts delegates to the classic implementation so both
// stacks hydrate counts rows identically (same delegation pattern as
// scanIssue -> issueops.ScanIssueFrom).
func scanReadyWorkRowWithCounts(rows *sql.Rows, hyd sqlbuild.CountsHydration) (*types.IssueWithCounts, error) {
	return issueops.ScanReadyWorkRowWithCounts(rows, hyd)
}
