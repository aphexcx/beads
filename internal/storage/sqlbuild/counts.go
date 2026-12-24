package sqlbuild

import (
	"encoding/json"
	"fmt"
	"strings"
)

// ReadyWorkIssueColumns is IssueSelectColumns qualified with the "i." alias
// used by the counts mega-query. The lease overlay columns keep their own
// leases. qualifier (the mega-query FROM includes LeaseJoin("i")).
var ReadyWorkIssueColumns = QualifyColumns(IssueBaseColumns, "i.") + ", " + LeaseSelectColumns

// ReadyWorkIssueColumnsLite is the lite counterpart of ReadyWorkIssueColumns,
// selected by CountsHydration.Lite. The scan side is
// issueops.ScanIssueLiteFrom, reached through ScanReadyWorkRowWithCounts.
var ReadyWorkIssueColumnsLite = QualifyColumns(IssueBaseColumnsLite, "i.") + ", " + LeaseSelectColumns

// DepJSONObject renders one dependency row as JSON for JSON_ARRAYAGG
// aggregation in the counts mega-query. Field names must match the JSON tags
// of types.Dependency.
const DepJSONObject = `JSON_OBJECT(
	'issue_id', issue_id,
	'depends_on_id', COALESCE(depends_on_issue_id, depends_on_wisp_id, depends_on_external),
	'type', type,
	'created_at', DATE_FORMAT(created_at, '%Y-%m-%dT%H:%i:%sZ'),
	'created_by', created_by,
	'metadata', CAST(metadata AS CHAR),
	'thread_id', thread_id
)`

// CountsHydration selects what the counts mega-query materializes per row.
// Every member is an opt-OUT: the zero value hydrates everything.
//
// None of them changes WHICH ROWS come back or in what order. The aggregates
// hang off LEFT JOINs that preserve every driver row, so dropping one drops a
// column's value and nothing else; Lite changes only the driver's own SELECT
// list, and no filter predicate is expressed in the SELECT.
//
// SkipLabels leaves labels_json NULL, which the scan turns into no labels.
// SkipCounts leaves the three cardinalities 0, which a caller must read as
// unknown rather than as none — the promise issueops.ListRequest.SkipCounts
// makes above storage. Both keep the projection's SHAPE: the scan side reads
// the six extra columns positionally, so a suppressed aggregate is projected
// as a constant in place rather than removed.
//
// LITE IS THE ONE THAT CHANGES THE SHAPE, which is why it is not merely a
// third constant substitution. It swaps ReadyWorkIssueColumns for
// ReadyWorkIssueColumnsLite, so the driver projects six fewer columns and the
// scan must read the matching dest list — ScanReadyWorkRowWithCounts takes the
// whole struct for that reason and dispatches on this field. Substituting
// empty strings in place would have kept one scan path, and was rejected: the
// row would come back with blank free-form text and IsLitePartial=false, which
// is indistinguishable from a genuinely textless row (the ambiguity ga-clgh
// and CommentsOmitted already record). ScanIssueLiteFrom sets the flag.
type CountsHydration struct {
	SkipLabels bool
	SkipCounts bool
	Lite       bool
}

// IssueColumns returns the driver's SELECT list for this hydration.
func (h CountsHydration) IssueColumns() string {
	if h.Lite {
		return ReadyWorkIssueColumnsLite
	}
	return ReadyWorkIssueColumns
}

// SearchCountsSQL renders the counts mega-query: issue rows aliased "i" plus
// labels JSON, dep/rdep/comment counts, parent ID, and dependency JSON, for one
// table family. The scan side is issueops.ScanReadyWorkRowWithCounts, which
// scans hyd.IssueColumns() positionally followed by the six extra columns in
// the order projected here — so the SAME hydration value has to reach both, and
// is the reason the scan takes the struct rather than being told the shape
// separately.
//
// There are two forms of the same projection, selected by ids:
//
//   - Predicate form (ids empty): whereSQL bounds the driver in an inner
//     subquery BEFORE the aggregate LEFT JOINs (see below); orderBySQL and
//     limitSQL stay at the outer level, after the joins. Each count subquery
//     aggregates its whole side table. The caller supplies its own args; the
//     returned args slice is nil.
//
//   - By-IDs form (ids non-empty): whereSQL/orderBySQL/limitSQL are ignored and
//     the driver AND every count subquery join a deduplicated JSON_TABLE of ids
//     with explicit LOOKUP_JOIN hints (and split reverse blockers across the
//     three indexed target columns). This avoids whole-table side scans and
//     Dolt's super-linear IN-list range-building cost. The returned args carry
//     one JSON string per JSON_TABLE join site in left-to-right placeholder
//     order.
//
// The by-IDs form is result-identical to the predicate form over the same set
// of surviving rows: each per-issue count is a function of the whole dependency
// graph restricted to that issue, so filtering a subquery's input to ids cannot
// change any surviving row's count. dep/comment/parent counts are
// order-insensitive; labels are re-sorted in Go (ScanReadyWorkRowWithCounts).
// deps_json's element order is whatever JSON_ARRAYAGG emits (SQL does not
// guarantee one), but it is the same in both forms: restricting the aggregate's
// input to ids drops only rows for other issues, so the per-issue rows it
// aggregates — and their relative order — are unchanged.
//
// In the predicate form, whereSQL filters the main table in an inner subquery,
// BEFORE the aggregate LEFT JOINs. The joins all preserve every main row, so
// filtering before vs. after them yields the identical row set — but it changes
// the plan Dolt picks: instead of materializing the dep/rdep/comment/label/parent
// aggregates and joining them to every main row before the WHERE prunes the
// result, the joins now drive off the already-narrowed set. That is the win for
// the narrow ephemeral-work searches that dominate the hot path. Only the WHERE
// moves inward; orderBySQL and limitSQL remain after the joins, because ORDER BY
// and LIMIT must see the projected aggregate columns and must apply to the final
// joined result. An empty whereSQL keeps the plain "FROM <main> i" driver: there
// is no predicate to push down, so the derived table would only interpose a
// needless wrapper between the planner and the base table.
//
// That shape REQUIRES that whereSQL reference only main-table columns (or
// correlated subqueries against labels/deps/comments keyed by id) — never the
// six aggregate aliases (labels_json, dep_count, rdep_count, comment_count,
// parent_id, deps_json), which are projected by the OUTER query and are not in
// scope inside the derived subquery. The only producers of whereSQL,
// BuildIssueFilterClauses and BuildReadyWorkWhere, uphold this by construction.
// The invariant is self-enforcing: a predicate that referenced an aggregate
// would reference an out-of-scope column, so Dolt errors at query time rather
// than silently returning wrong rows — the failure is loud, not subtle. (The
// subquery scoping that makes it loud is pinned by TestSearchCountsSQLShape.)
//
// The by-IDs form keeps the plain "FROM <main> i" driver with its id predicate
// at the outer level: its subqueries are already id-constrained, so there is no
// join-then-filter blowup to avoid and no reason to interpose a derived table.
//
// The reverse-blocker rc subquery unions wisp_dependencies only when the caller
// has probed that the table exists (includeWispReverseDeps).
//
// hyd selects which aggregates are computed at all; see CountsHydration.
// CountsSideTablesProbeSQL renders a zero-row query that references every side
// table SearchCountsSQL touches for (tables, includeWispReverseDeps, hyd) aside
// from tables.Main (already queried in Phase 1). Two-phase counts callers run
// this when Phase 1 matches zero IDs so a missing side table (leases, labels,
// dependencies, comments, or their wisp twins) still returns a table-not-found
// error instead of silently answering empty.
func CountsSideTablesProbeSQL(tables FilterTables, includeWispReverseDeps bool, hyd CountsHydration) string {
	seen := map[string]bool{tables.Main: true}
	var arms []string
	add := func(table string) {
		if table == "" || seen[table] {
			return
		}
		seen[table] = true
		arms = append(arms, fmt.Sprintf("SELECT 1 FROM %s WHERE 1 = 0", table))
	}
	add("leases")
	if !hyd.SkipLabels {
		add(tables.Labels)
	}
	add(tables.Dependencies)
	if !hyd.SkipCounts {
		add("dependencies")
		if includeWispReverseDeps {
			add("wisp_dependencies")
		}
		add(tables.Comments)
	}
	return strings.Join(arms, " UNION ALL ")
}

func SearchCountsSQL(tables FilterTables, ids []string, whereSQL, orderBySQL, limitSQL string, includeWispReverseDeps bool, hyd CountsHydration) (string, []any) {
	if len(ids) > 0 {
		return searchCountsByIDsSQL(tables, ids, orderBySQL, limitSQL, includeWispReverseDeps, hyd)
	}
	return SearchCountsSQLWithDriver(tables, "", "", whereSQL, orderBySQL, limitSQL, includeWispReverseDeps, hyd), nil
}

// SearchCountsSQLWithDriver renders SearchCountsSQL's predicate form with an
// optional custom driver (such as a label-driven JOIN from
// BuildLabelDrivenSearch or BuildLabelDrivenReady). When fromSQL is empty or
// equals tables.Main, it renders the standard plain or derived main-table
// driver identically to SearchCountsSQL.
func SearchCountsSQLWithDriver(tables FilterTables, selectKeyword, fromSQL, whereSQL, orderBySQL, limitSQL string, includeWispReverseDeps bool, hyd CountsHydration) string {

	reverseBlockerSelect := fmt.Sprintf(`
				SELECT %s AS dep_id
				FROM dependencies WHERE type = 'blocks'
	`, DepTargetExpr)
	if includeWispReverseDeps {
		reverseBlockerSelect += fmt.Sprintf(`
				UNION ALL
				SELECT %s AS dep_id
				FROM wisp_dependencies WHERE type = 'blocks'
	`, DepTargetExpr)
	}

	labelsSelect := "l.labels_json AS labels_json"
	labelsJoin := fmt.Sprintf(`
		LEFT JOIN (
			SELECT issue_id, JSON_ARRAYAGG(label) AS labels_json
			FROM %s
			GROUP BY issue_id
		) l ON l.issue_id = i.id`, tables.Labels)
	if hyd.SkipLabels {
		labelsSelect = "NULL AS labels_json"
		labelsJoin = ""
	}

	countsSelect := `COALESCE(dc.cnt, 0) AS dep_count,
			COALESCE(rc.cnt, 0) AS rdep_count,
			COALESCE(cc.cnt, 0) AS comment_count`
	countsJoins := fmt.Sprintf(`
		LEFT JOIN (
			SELECT issue_id, COUNT(*) AS cnt
			FROM %s
			WHERE type = 'blocks'
			GROUP BY issue_id
		) dc ON dc.issue_id = i.id
		LEFT JOIN (
			SELECT dep_id, COUNT(*) AS cnt FROM (
				%s
			) all_blockers GROUP BY dep_id
		) rc ON rc.dep_id = i.id
		LEFT JOIN (
			SELECT issue_id, COUNT(*) AS cnt
			FROM %s
			GROUP BY issue_id
		) cc ON cc.issue_id = i.id`,
		tables.Dependencies,
		reverseBlockerSelect,
		tables.Comments)
	if hyd.SkipCounts {
		// Constants in the same three positions: the scan reads these columns
		// by index, and the rc join above is the one the embedded engine
		// cannot index (see the by-IDs rationale above).
		countsSelect = `0 AS dep_count,
			0 AS rdep_count,
			0 AS comment_count`
		countsJoins = ""
	}

	// Predicate form with a filter or label-driven JOIN: filter/drive the main
	// table inside a derived table so the aggregate joins drive off the
	// already-narrowed set; ORDER BY and LIMIT stay outer, after the joins.
	// Empty whereSQL with a plain main table keeps the plain driver.
	driverSQL := fmt.Sprintf("%s i", tables.Main)
	switch {
	case fromSQL != "" && fromSQL != tables.Main:
		if selectKeyword == "" {
			selectKeyword = "SELECT "
		}
		driverSQL = fmt.Sprintf(`(
			%s%s.*
			FROM %s
			%s
		) i`, selectKeyword, tables.Main, fromSQL, whereSQL)
	case whereSQL != "":
		driverSQL = fmt.Sprintf(`(
			SELECT i.*
			FROM %s i
			%s
		) i`, tables.Main, whereSQL)
	}
	outerClause := fmt.Sprintf("%s\n\t\t%s", orderBySQL, limitSQL)

	sqlText := fmt.Sprintf(`
		SELECT %s,
			%s,
			%s,
			pc.parent_id     AS parent_id,
			d.deps_json      AS deps_json
		FROM %s
		%s
		%s
		%s
		LEFT JOIN (
			SELECT issue_id,
			       MIN(%s) AS parent_id
			FROM %s
			WHERE type = 'parent-child'
			GROUP BY issue_id
		) pc ON pc.issue_id = i.id
		LEFT JOIN (
			SELECT issue_id, JSON_ARRAYAGG(%s) AS deps_json
			FROM %s
			GROUP BY issue_id
		) d ON d.issue_id = i.id
		%s
	`,
		hyd.IssueColumns(),
		labelsSelect,
		countsSelect,
		driverSQL,
		LeaseJoin("i"),
		labelsJoin,
		countsJoins,
		DepTargetExpr, tables.Dependencies,
		DepJSONObject, tables.Dependencies,
		outerClause,
	)

	return sqlText
}

// idListJSONTable expands a deduplicated JSON string array parameter into a
// single-column virtual table with alias jt and non-colliding column _bid.
// Driving each hydration lookup from JSON_TABLE with explicit LOOKUP_JOIN hints
// avoids Dolt/go-mysql-server's super-linear IN-list range-building cost while
// executing pure indexed lookups against main, leases, labels, dependencies,
// and comments.
const idListJSONTable = `JSON_TABLE(?, '$[*]' COLUMNS (_bid VARCHAR(255) PATH '$')) jt`

func encodeIDListJSON(ids []string) string {
	unique := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	b, err := json.Marshal(unique)
	if err != nil {
		return "[]"
	}
	return string(b)
}

func searchCountsByIDsSQL(tables FilterTables, ids []string, orderBySQL, limitSQL string, includeWispReverseDeps bool, hyd CountsHydration) (string, []any) {
	idsJSON := encodeIDListJSON(ids)

	labelsSelect := "l.labels_json AS labels_json"
	labelsJoin := fmt.Sprintf(`
		LEFT JOIN (
			SELECT /*+ JOIN_ORDER(jt, l) LOOKUP_JOIN(jt, l) */ l.issue_id, JSON_ARRAYAGG(l.label) AS labels_json
			FROM %s
			JOIN %s l ON l.issue_id = jt._bid
			GROUP BY l.issue_id
		) l ON l.issue_id = i.id`, idListJSONTable, tables.Labels)
	if hyd.SkipLabels {
		labelsSelect = "NULL AS labels_json"
		labelsJoin = ""
	}

	reverseBlockerSelect := buildReverseBlockerJSONTableSelect("dependencies")
	if includeWispReverseDeps {
		reverseBlockerSelect += "\n\t\t\t\tUNION ALL" + buildReverseBlockerJSONTableSelect("wisp_dependencies")
	}

	countsSelect := `COALESCE(d.dep_cnt, 0) AS dep_count,
			COALESCE(rc.cnt, 0) AS rdep_count,
			COALESCE(cc.cnt, 0) AS comment_count`
	countsJoins := fmt.Sprintf(`
		LEFT JOIN (
			SELECT dep_id, COUNT(*) AS cnt FROM (
				%s
			) all_blockers GROUP BY dep_id
		) rc ON rc.dep_id = i.id
		LEFT JOIN (
			SELECT /*+ JOIN_ORDER(jt, c) LOOKUP_JOIN(jt, c) */ c.issue_id, COUNT(*) AS cnt
			FROM %s
			JOIN %s c ON c.issue_id = jt._bid
			GROUP BY c.issue_id
		) cc ON cc.issue_id = i.id`,
		reverseBlockerSelect,
		idListJSONTable, tables.Comments)
	if hyd.SkipCounts {
		countsSelect = `0 AS dep_count,
			0 AS rdep_count,
			0 AS comment_count`
		countsJoins = ""
	}

	// Combine outgoing blocks count (dep_cnt), parent_id, and full deps_json
	// into a single LookupJoin over tables.Dependencies keyed on issue_id.
	// Avoiding a WHERE type = 'parent-child' filter prevents GMS from choosing
	// the non-selective idx_wisp_dep_type index instead of issue_id.
	sqlText := fmt.Sprintf(`
		SELECT /*+ JOIN_ORDER(jt, i) LOOKUP_JOIN(jt, i) LOOKUP_JOIN(i, leases) */ %s,
			%s,
			%s,
			d.parent_id      AS parent_id,
			d.deps_json      AS deps_json
		FROM %s
		JOIN %s i ON i.id = jt._bid
		%s
		%s
		%s
		LEFT JOIN (
			SELECT /*+ JOIN_ORDER(jt, d) LOOKUP_JOIN(jt, d) */ d.issue_id,
			       COUNT(CASE WHEN d.type = 'blocks' THEN 1 END) AS dep_cnt,
			       MIN(CASE WHEN d.type = 'parent-child' THEN COALESCE(d.depends_on_issue_id, d.depends_on_wisp_id, d.depends_on_external) END) AS parent_id,
			       JSON_ARRAYAGG(%s) AS deps_json
			FROM %s
			JOIN %s d ON d.issue_id = jt._bid
			GROUP BY d.issue_id
		) d ON d.issue_id = i.id
	`,
		hyd.IssueColumns(),
		labelsSelect,
		countsSelect,
		idListJSONTable,
		tables.Main,
		LeaseJoin("i"),
		labelsJoin,
		countsJoins,
		DepJSONObject,
		idListJSONTable,
		tables.Dependencies,
	)
	outerClause := strings.TrimSpace(orderBySQL + " " + limitSQL)
	if outerClause != "" {
		sqlText += "\t\t" + outerClause + "\n"
	}

	// args follow left-to-right placeholder order in sqlText:
	// driver, labels (unless skipped), rc dependencies (3 arms) + rc wisp (3
	// arms if included) + cc (all unless counts skipped), then combined d.
	args := make([]any, 0, 10)
	args = append(args, idsJSON) // driver
	if !hyd.SkipLabels {
		args = append(args, idsJSON) // labels
	}
	if !hyd.SkipCounts {
		args = append(args, idsJSON, idsJSON, idsJSON) // rc dependencies (3 indexed arms)
		if includeWispReverseDeps {
			args = append(args, idsJSON, idsJSON, idsJSON) // rc wisp_dependencies (3 indexed arms)
		}
		args = append(args, idsJSON) // cc
	}
	args = append(args, idsJSON) // combined d (dep_cnt, parent_id, deps_json)
	return sqlText, args
}

// buildReverseBlockerJSONTableSelect renders the reverse-blocker arms for one
// dependency table in the by-IDs form. Splitting COALESCE(depends_on_issue_id,
// depends_on_wisp_id, depends_on_external) into three mutually exclusive
// indexed LookupJoin arms (matching COALESCE precedence via IS NULL guards)
// lets Dolt seek [type, depends_on_*] instead of scanning every 'blocks' row.
func buildReverseBlockerJSONTableSelect(depTable string) string {
	return fmt.Sprintf(`
				SELECT /*+ JOIN_ORDER(jt, d) LOOKUP_JOIN(jt, d) */ d.depends_on_issue_id AS dep_id
				FROM %s
				JOIN %s d ON d.type = 'blocks' AND d.depends_on_issue_id = jt._bid
				UNION ALL
				SELECT /*+ JOIN_ORDER(jt, d) LOOKUP_JOIN(jt, d) */ d.depends_on_wisp_id AS dep_id
				FROM %s
				JOIN %s d ON d.type = 'blocks' AND d.depends_on_issue_id IS NULL AND d.depends_on_wisp_id = jt._bid
				UNION ALL
				SELECT /*+ JOIN_ORDER(jt, d) LOOKUP_JOIN(jt, d) */ d.depends_on_external AS dep_id
				FROM %s
				JOIN %s d ON d.type = 'blocks' AND d.depends_on_issue_id IS NULL AND d.depends_on_wisp_id IS NULL AND d.depends_on_external = jt._bid
	`, idListJSONTable, depTable, idListJSONTable, depTable, idListJSONTable, depTable)
}
