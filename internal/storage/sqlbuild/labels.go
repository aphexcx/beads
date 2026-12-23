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
	HintSQL  string
	FromSQL  string
	Where    []string
	Args     []any
	Distinct bool
	Filter   types.IssueFilter
}

// SelectKeyword returns "SELECT " with any optimizer hints and optional
// DISTINCT modifier in valid MySQL/Dolt syntax order.
func (p LabelSearchPlan) SelectKeyword() string {
	return selectKeywordWithHint(p.HintSQL, p.Distinct)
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
	}
}

// BuildLabelDrivenSearch produces the label-first FROM clause, optimizer hints,
// and residual filter for a table family. When explicit filter.IDs are given,
// primary-key lookup on the main table already drives, so the plan keeps the
// plain main table and leaves label predicates as residual filters.
func BuildLabelDrivenSearch(filter types.IssueFilter, tables FilterTables) LabelSearchPlan {
	if len(filter.IDs) > 0 {
		return LabelSearchPlan{FromSQL: tables.Main, Filter: filter}
	}
	labels := CompactNonEmptyStrings(filter.Labels)
	labelsAny := CompactNonEmptyStrings(filter.LabelsAny)
	if len(labels) == 0 && len(labelsAny) == 0 {
		return LabelSearchPlan{FromSQL: tables.Main, Filter: filter}
	}

	filterForClauses := filter
	filterForClauses.Labels = nil
	filterForClauses.LabelsAny = nil

	driver := buildLabelDriver(tables, labels, labelsAny)
	return LabelSearchPlan{
		HintSQL:  driver.hintSQL,
		FromSQL:  driver.fromSQL,
		Where:    driver.where,
		Args:     driver.args,
		Distinct: driver.distinct,
		Filter:   filterForClauses,
	}
}

// BuildLabelDrivenReady produces the label-first FROM clause, optimizer hints,
// and residual WorkFilter for a ready-work query against one table family.
func BuildLabelDrivenReady(filter types.WorkFilter, tables FilterTables) ReadyLabelPlan {
	labels := CompactNonEmptyStrings(filter.Labels)
	labelsAny := CompactNonEmptyStrings(filter.LabelsAny)
	if len(labels) == 0 && len(labelsAny) == 0 {
		return ReadyLabelPlan{FromSQL: tables.Main, Filter: filter}
	}

	filterForWhere := filter
	filterForWhere.Labels = nil
	filterForWhere.LabelsAny = nil

	driver := buildLabelDriver(tables, labels, labelsAny)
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
