package sqlbuild

import (
	"fmt"
	"strings"

	"github.com/steveyegge/beads/internal/types"
)

// LabelSearchPlan rewrites label predicates (Labels AND-set, LabelsAny) from
// IN-subqueries into label-first JOINs with optimizer hints so Dolt/GMS drives
// from idx_labels_label / idx_wisp_labels_label and probes the main table by
// primary key instead of scanning all open issues. Filter is the input filter
// with the rewritten label fields cleared; callers pass it (not the original)
// to BuildIssueFilterClauses and then merge Where/Args via MergeInto.
type LabelSearchPlan struct {
	HintSQL       string
	FromSQL       string
	Where         []string
	Args          []any
	Distinct      bool
	Filter        types.IssueFilter
	driverAliases []string
}

// SelectKeyword returns "SELECT " with any optimizer hints and optional
// DISTINCT modifier in valid MySQL/Dolt syntax order.
func (p LabelSearchPlan) SelectKeyword() string {
	return selectKeywordWithHint(p.HintSQL, p.Distinct)
}

// SelectKeywordWithLeases returns the SELECT keyword with optimizer hints
// extended to include the trailing LEFT JOIN leases table when label-first
// driving is active, so Dolt/GMS does not drop a partial JOIN_ORDER hint on
// plain searches that overlay leases.
func (p LabelSearchPlan) SelectKeywordWithLeases() string {
	if len(p.driverAliases) == 0 {
		return selectKeywordWithHint(p.HintSQL, p.Distinct)
	}
	aliases := make([]string, len(p.driverAliases)+1)
	copy(aliases, p.driverAliases)
	aliases[len(p.driverAliases)] = "leases"
	return selectKeywordWithHint(buildJoinOrderLookupHint(aliases), p.Distinct)
}

// MergeInto prepends the plan's label clauses and args to filter-built clauses,
// preserving left-to-right placeholder order (including any args bound inside
// FromSQL's derived label-any subquery).
// Single-use: the result shares the plan's backing arrays, so merging one
// plan into two clause sets could clobber the first result's tail.
func (p LabelSearchPlan) MergeInto(where []string, args []any) ([]string, []any) {
	if len(p.Where) == 0 && len(p.Args) == 0 {
		return where, args
	}
	return append(p.Where, where...), append(p.Args, args...)
}

// ReadyLabelPlan is the WorkFilter counterpart of LabelSearchPlan, allowing
// ready-work queries with --label or --label-any to drive from the label index.
type ReadyLabelPlan struct {
	HintSQL  string
	FromSQL  string
	Where    []string
	Args     []any
	Distinct bool
	Filter   types.WorkFilter
}

// SelectKeyword returns "SELECT " with any optimizer hints and optional
// DISTINCT modifier in valid MySQL/Dolt syntax order.
func (p ReadyLabelPlan) SelectKeyword() string {
	return selectKeywordWithHint(p.HintSQL, p.Distinct)
}

// ApplyWhere prepends the plan's label predicates and args to a WHERE clause
// returned by BuildReadyWorkWhere ("WHERE ...").
func (p ReadyLabelPlan) ApplyWhere(whereSQL string, args []any) (string, []any) {
	if len(p.Where) == 0 && len(p.Args) == 0 {
		return whereSQL, args
	}
	mergedArgs := make([]any, 0, len(p.Args)+len(args))
	mergedArgs = append(mergedArgs, p.Args...)
	mergedArgs = append(mergedArgs, args...)
	if len(p.Where) == 0 {
		return whereSQL, mergedArgs
	}
	prefix := strings.Join(p.Where, " AND ")
	trimmed := strings.TrimPrefix(whereSQL, "WHERE ")
	if trimmed == "" {
		return "WHERE " + prefix, mergedArgs
	}
	return "WHERE " + prefix + " AND " + trimmed, mergedArgs
}

func selectKeywordWithHint(hintSQL string, distinct bool) string {
	if distinct {
		return "SELECT " + hintSQL + "DISTINCT "
	}
	return "SELECT " + hintSQL
}

type labelDriverPlan struct {
	hintSQL  string
	fromSQL  string
	where    []string
	args     []any
	distinct bool
	aliases  []string
}

func buildJoinOrderLookupHint(aliases []string) string {
	if len(aliases) < 2 {
		return ""
	}
	var b strings.Builder
	b.WriteString("/*+ JOIN_ORDER(")
	b.WriteString(strings.Join(aliases, ", "))
	b.WriteString(")")
	for i := 0; i < len(aliases)-1; i++ {
		fmt.Fprintf(&b, " LOOKUP_JOIN(%s, %s)", aliases[i], aliases[i+1])
	}
	b.WriteString(" */ ")
	return b.String()
}

// buildLabelDriver builds a label-first FROM clause, optimizer hints, and
// label WHERE predicates for AND/OR label filters.
//
// Because (issue_id, label) is the primary key of both labels and wisp_labels,
// each equality predicate (`label = ?`) produces at most one row per issue_id.
// Multi-value LabelsAny predicates deduplicate issue_id inside a derived
// `(SELECT DISTINCT issue_id FROM <labels> WHERE label IN (...))` subquery so
// the outer query never emits duplicate rows: this keeps Distinct=false,
// unlocks TopN pushdown, and guarantees COUNT(*) and COUNT(*) OVER () never
// double-count issues carrying multiple LabelsAny labels.
//
// When a derived multi-value LabelsAny subquery is present, it leads the join
// chain (before label_filter_0..k and tables.Main). A derived table has no
// secondary index and cannot sit on the right side of a LookupJoin; placing it
// first ensures every subsequent table in the chain is an indexed base table
// (`labels` PK (issue_id, label), then `issues`/`wisps` PK (id)) so Dolt/GMS
// satisfies every LOOKUP_JOIN hint without falling back to an open-issues scan.
func buildLabelDriver(tables FilterTables, labels, labelsAny []string) labelDriverPlan {
	if len(labels) == 0 && len(labelsAny) == 0 {
		return labelDriverPlan{fromSQL: tables.Main}
	}

	var aliases []string
	var fromParts []string
	var where []string
	var fromArgs []any
	var whereArgs []any

	driverAlias := ""
	addBaseLabel := func(alias, label string) {
		aliases = append(aliases, alias)
		if driverAlias == "" {
			driverAlias = alias
			fromParts = append(fromParts, fmt.Sprintf("%s %s", tables.Labels, alias))
		} else {
			fromParts = append(fromParts, fmt.Sprintf("JOIN %s %s ON %s.issue_id = %s.issue_id", tables.Labels, alias, alias, driverAlias))
		}
		where = append(where, fmt.Sprintf("%s.label = ?", alias))
		whereArgs = append(whereArgs, label)
	}

	// Lead with the deduped derived LabelsAny table when multi-valued so every
	// right-hand join target is an indexed base table.
	if len(labelsAny) > 1 {
		alias := "label_filter_any"
		driverAlias = alias
		aliases = append(aliases, alias)
		ph, anyArgs := InPlaceholders(labelsAny)
		fromParts = append(fromParts, fmt.Sprintf("(SELECT DISTINCT issue_id FROM %s WHERE label IN (%s)) %s", tables.Labels, ph, alias))
		fromArgs = append(fromArgs, anyArgs...)
	}

	for i, label := range labels {
		addBaseLabel(fmt.Sprintf("label_filter_%d", i), label)
	}

	if len(labelsAny) == 1 {
		addBaseLabel("label_filter_any", labelsAny[0])
	}

	aliases = append(aliases, tables.Main)
	fromParts = append(fromParts, fmt.Sprintf("JOIN %s ON %s.id = %s.issue_id", tables.Main, tables.Main, driverAlias))

	args := make([]any, 0, len(fromArgs)+len(whereArgs))
	args = append(args, fromArgs...)
	args = append(args, whereArgs...)

	return labelDriverPlan{
		hintSQL:  buildJoinOrderLookupHint(aliases),
		fromSQL:  strings.Join(fromParts, " "),
		where:    where,
		args:     args,
		distinct: false,
		aliases:  aliases,
	}
}

// joinableLabels reports whether (labels, labelsAny) can be rewritten into a
// label-first join without changing filter semantics. An empty-string entry
// must fall back to BuildIssueFilterClauses / LabelSetClauses so `label = ”`
// (which matches no rows under AND) is preserved instead of silently dropped.
func joinableLabels(labels, labelsAny []string) bool {
	if len(labels) == 0 && len(labelsAny) == 0 {
		return false
	}
	for _, l := range labels {
		if l == "" {
			return false
		}
	}
	for _, l := range labelsAny {
		if l == "" {
			return false
		}
	}
	return true
}

// isNarrowStatus reports whether s is a rare/selective status (anything other
// than empty, open, or closed) whose own status index is usually much narrower
// than a broad label such as owner:citadel.
func isNarrowStatus(s types.Status) bool {
	return s != "" && s != types.StatusOpen && s != types.StatusClosed
}

func allNarrowStatuses(statuses []types.Status) bool {
	if len(statuses) == 0 {
		return false
	}
	for _, s := range statuses {
		if !isNarrowStatus(s) {
			return false
		}
	}
	return true
}

func hasNarrowSearchPredicate(filter types.IssueFilter) bool {
	if len(filter.IDs) > 0 {
		return true
	}
	if filter.Assignee != nil && *filter.Assignee != "" {
		return true
	}
	if filter.ExternalRef != nil && *filter.ExternalRef != "" {
		return true
	}
	if filter.Status != nil && isNarrowStatus(*filter.Status) {
		return true
	}
	if allNarrowStatuses(filter.Statuses) {
		return true
	}
	return false
}

func hasNarrowReadyPredicate(filter types.WorkFilter) bool {
	if filter.Assignee != nil && *filter.Assignee != "" {
		return true
	}
	if filter.Status != "" {
		return isNarrowStatus(filter.Status)
	}
	return allNarrowStatuses(filter.Statuses)
}

// BuildLabelDrivenSearch produces the label-first FROM clause, optimizer hints,
// and residual filter for a table family. When a narrower main-table predicate
// (explicit IDs, non-empty Assignee or ExternalRef, or a rare status) is also
// present, or when any label entry is empty, the plan keeps the plain main
// table and leaves label predicates as residual filters so Dolt drives from
// the narrower index and preserves empty-label semantics.
func BuildLabelDrivenSearch(filter types.IssueFilter, tables FilterTables) LabelSearchPlan {
	if hasNarrowSearchPredicate(filter) || !joinableLabels(filter.Labels, filter.LabelsAny) {
		return LabelSearchPlan{FromSQL: tables.Main, Filter: filter}
	}

	filterForClauses := filter
	filterForClauses.Labels = nil
	filterForClauses.LabelsAny = nil

	driver := buildLabelDriver(tables, filter.Labels, filter.LabelsAny)
	return LabelSearchPlan{
		HintSQL:       driver.hintSQL,
		FromSQL:       driver.fromSQL,
		Where:         driver.where,
		Args:          driver.args,
		Distinct:      driver.distinct,
		Filter:        filterForClauses,
		driverAliases: driver.aliases,
	}
}

// BuildLabelDrivenReady produces the label-first FROM clause, optimizer hints,
// and residual WorkFilter for a ready-work query against one table family.
func BuildLabelDrivenReady(filter types.WorkFilter, tables FilterTables) ReadyLabelPlan {
	if hasNarrowReadyPredicate(filter) || !joinableLabels(filter.Labels, filter.LabelsAny) {
		return ReadyLabelPlan{FromSQL: tables.Main, Filter: filter}
	}

	filterForWhere := filter
	filterForWhere.Labels = nil
	filterForWhere.LabelsAny = nil

	driver := buildLabelDriver(tables, filter.Labels, filter.LabelsAny)
	return ReadyLabelPlan{
		HintSQL:  driver.hintSQL,
		FromSQL:  driver.fromSQL,
		Where:    driver.where,
		Args:     driver.args,
		Distinct: driver.distinct,
		Filter:   filterForWhere,
	}
}

// LabelSetClauses builds the AND / OR / NOT label predicates as IN-subqueries
// against tables.Labels, keyed on idExpr. Semantics are the ones users already
// know from bd list and bd ready: labels is AND (carry all of them), labelsAny
// is OR (carry at least one), exclude drops an issue carrying any. Clause and
// arg ordering, and the treatment of empty entries, mirror the equivalent
// blocks in BuildIssueFilterClauses so every listing command filters labels
// identically.
//
// BuildLabelDrivenSearch rewrites the AND/OR pair into JOINs for the search
// path, which the optimizer prefers on large corpora. This is the subquery
// form, for callers whose FROM clause is fixed and cannot take a join.
func LabelSetClauses(idExpr string, tables FilterTables, labels, labelsAny, exclude []string) ([]string, []any) {
	var where []string
	var args []any

	for _, label := range labels {
		where = append(where, fmt.Sprintf("%s IN (SELECT issue_id FROM %s WHERE label = ?)", idExpr, tables.Labels))
		args = append(args, label)
	}
	if len(labelsAny) > 0 {
		placeholders := make([]string, len(labelsAny))
		for i, label := range labelsAny {
			placeholders[i] = "?"
			args = append(args, label)
		}
		where = append(where, fmt.Sprintf("%s IN (SELECT issue_id FROM %s WHERE label IN (%s))",
			idExpr, tables.Labels, strings.Join(placeholders, ", ")))
	}
	if len(exclude) > 0 {
		placeholders := make([]string, len(exclude))
		for i, label := range exclude {
			placeholders[i] = "?"
			args = append(args, label)
		}
		where = append(where, fmt.Sprintf("%s NOT IN (SELECT issue_id FROM %s WHERE label IN (%s))",
			idExpr, tables.Labels, strings.Join(placeholders, ", ")))
	}

	return where, args
}
