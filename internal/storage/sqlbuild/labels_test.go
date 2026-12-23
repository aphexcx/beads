package sqlbuild

import (
	"strings"
	"testing"

	"github.com/steveyegge/beads/internal/types"
)

// TestLabelSetClauses pins the SQL and arg ordering shared by the listing
// commands that cannot take a label JOIN (bd stale, bd blocked). The clauses
// must stay interchangeable with the equivalent blocks in
// BuildIssueFilterClauses — see TestLabelSetClausesMatchesFilterClauses.
func TestLabelSetClauses(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name      string
		idExpr    string
		tables    FilterTables
		labels    []string
		labelsAny []string
		exclude   []string
		wantWhere []string
		wantArgs  []any
	}{
		{
			name:   "no labels yields no clauses",
			idExpr: "id",
			tables: IssuesFilterTables,
		},
		{
			name:      "single AND label",
			idExpr:    "id",
			tables:    IssuesFilterTables,
			labels:    []string{"theme:personal"},
			wantWhere: []string{"id IN (SELECT issue_id FROM labels WHERE label = ?)"},
			wantArgs:  []any{"theme:personal"},
		},
		{
			name:   "AND labels emit one clause each, in order",
			idExpr: "id",
			tables: IssuesFilterTables,
			labels: []string{"theme:personal", "actor:robin"},
			wantWhere: []string{
				"id IN (SELECT issue_id FROM labels WHERE label = ?)",
				"id IN (SELECT issue_id FROM labels WHERE label = ?)",
			},
			wantArgs: []any{"theme:personal", "actor:robin"},
		},
		{
			name:      "OR labels collapse into one IN clause",
			idExpr:    "id",
			tables:    IssuesFilterTables,
			labelsAny: []string{"p0", "p1"},
			wantWhere: []string{"id IN (SELECT issue_id FROM labels WHERE label IN (?, ?))"},
			wantArgs:  []any{"p0", "p1"},
		},
		{
			name:      "exclude labels emit a NOT IN clause",
			idExpr:    "id",
			tables:    IssuesFilterTables,
			exclude:   []string{"monitor"},
			wantWhere: []string{"id NOT IN (SELECT issue_id FROM labels WHERE label IN (?))"},
			wantArgs:  []any{"monitor"},
		},
		{
			name:      "all three combine, AND then OR then NOT",
			idExpr:    "id",
			tables:    IssuesFilterTables,
			labels:    []string{"theme:personal"},
			labelsAny: []string{"p0", "p1"},
			exclude:   []string{"monitor"},
			wantWhere: []string{
				"id IN (SELECT issue_id FROM labels WHERE label = ?)",
				"id IN (SELECT issue_id FROM labels WHERE label IN (?, ?))",
				"id NOT IN (SELECT issue_id FROM labels WHERE label IN (?))",
			},
			wantArgs: []any{"theme:personal", "p0", "p1", "monitor"},
		},
		{
			name:      "wisps use their own label table",
			idExpr:    "id",
			tables:    WispsFilterTables,
			labels:    []string{"theme:personal"},
			wantWhere: []string{"id IN (SELECT issue_id FROM wisp_labels WHERE label = ?)"},
			wantArgs:  []any{"theme:personal"},
		},
		{
			name:      "qualified id expression is used verbatim",
			idExpr:    "issues.id",
			tables:    IssuesFilterTables,
			labels:    []string{"theme:personal"},
			wantWhere: []string{"issues.id IN (SELECT issue_id FROM labels WHERE label = ?)"},
			wantArgs:  []any{"theme:personal"},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			where, args := LabelSetClauses(tc.idExpr, tc.tables, tc.labels, tc.labelsAny, tc.exclude)
			if len(where) != len(tc.wantWhere) {
				t.Fatalf("got %d clauses %v, want %d %v", len(where), where, len(tc.wantWhere), tc.wantWhere)
			}
			for i := range where {
				if where[i] != tc.wantWhere[i] {
					t.Errorf("clause %d = %q, want %q", i, where[i], tc.wantWhere[i])
				}
			}
			if len(args) != len(tc.wantArgs) {
				t.Fatalf("got %d args %v, want %d %v", len(args), args, len(tc.wantArgs), tc.wantArgs)
			}
			for i := range args {
				if args[i] != tc.wantArgs[i] {
					t.Errorf("arg %d = %v, want %v", i, args[i], tc.wantArgs[i])
				}
			}
		})
	}
}

// TestLabelSetClausesPlaceholderArgAgreement guards the failure mode that
// actually bites at runtime: a clause carrying more ? than the args beside it,
// which the driver reports far from the code that built it.
func TestLabelSetClausesPlaceholderArgAgreement(t *testing.T) {
	t.Parallel()

	where, args := LabelSetClauses("id", IssuesFilterTables,
		[]string{"a", "b"}, []string{"c", "d", "e"}, []string{"f", "g"})

	placeholders := 0
	for _, clause := range where {
		placeholders += strings.Count(clause, "?")
	}
	if placeholders != len(args) {
		t.Errorf("clauses carry %d placeholders but %d args were returned: %v / %v",
			placeholders, len(args), where, args)
	}
}

// TestLabelSetClausesMatchesFilterClauses pins the helper against the inline
// label handling in BuildIssueFilterClauses. The two must agree: bd stale and
// bd blocked filter through the helper while bd list filters through
// BuildIssueFilterClauses, and a user is entitled to the same answer from
// --label whichever command they reach for.
func TestLabelSetClausesMatchesFilterClauses(t *testing.T) {
	t.Parallel()

	labels := []string{"theme:personal", "actor:robin"}
	labelsAny := []string{"p0", "p1"}
	exclude := []string{"monitor"}

	helperWhere, helperArgs := LabelSetClauses("id", IssuesFilterTables, labels, labelsAny, exclude)

	filterWhere, filterArgs, err := BuildIssueFilterClauses("", types.IssueFilter{
		Labels:        labels,
		LabelsAny:     labelsAny,
		ExcludeLabels: exclude,
	}, IssuesFilterTables)
	if err != nil {
		t.Fatalf("BuildIssueFilterClauses: %v", err)
	}

	if strings.Join(helperWhere, " AND ") != strings.Join(filterWhere, " AND ") {
		t.Errorf("clause mismatch:\n helper: %v\n filter: %v", helperWhere, filterWhere)
	}
	if len(helperArgs) != len(filterArgs) {
		t.Fatalf("arg count mismatch: helper %v, filter %v", helperArgs, filterArgs)
	}
	for i := range helperArgs {
		if helperArgs[i] != filterArgs[i] {
			t.Errorf("arg %d: helper %v, filter %v", i, helperArgs[i], filterArgs[i])
		}
	}
}

func TestBuildLabelDrivenSearchDrivesFromLabelIndex(t *testing.T) {
	t.Parallel()

	t.Run("single AND label", func(t *testing.T) {
		t.Parallel()
		plan := BuildLabelDrivenSearch(types.IssueFilter{Labels: []string{"gc:session"}}, IssuesFilterTables)
		if got, want := plan.FromSQL, "labels label_filter_0 JOIN issues ON issues.id = label_filter_0.issue_id"; got != want {
			t.Fatalf("FromSQL = %q, want %q", got, want)
		}
		if got, want := plan.SelectKeyword(), "SELECT /*+ JOIN_ORDER(label_filter_0, issues) LOOKUP_JOIN(label_filter_0, issues) */ "; got != want {
			t.Fatalf("SelectKeyword = %q, want %q", got, want)
		}
		if plan.Distinct {
			t.Fatal("single equality label must not set Distinct (PK guarantees unique issue_id)")
		}
		if len(plan.Where) != 1 || plan.Where[0] != "label_filter_0.label = ?" {
			t.Fatalf("Where = %v", plan.Where)
		}
		if len(plan.Args) != 1 || plan.Args[0] != "gc:session" {
			t.Fatalf("Args = %v", plan.Args)
		}
	})

	t.Run("multiple AND labels on wisps", func(t *testing.T) {
		t.Parallel()
		plan := BuildLabelDrivenSearch(types.IssueFilter{Labels: []string{"a", "b"}}, WispsFilterTables)
		wantFrom := "wisp_labels label_filter_0 JOIN wisp_labels label_filter_1 ON label_filter_1.issue_id = label_filter_0.issue_id JOIN wisps ON wisps.id = label_filter_0.issue_id"
		if plan.FromSQL != wantFrom {
			t.Fatalf("FromSQL = %q, want %q", plan.FromSQL, wantFrom)
		}
		wantKw := "SELECT /*+ JOIN_ORDER(label_filter_0, label_filter_1, wisps) LOOKUP_JOIN(label_filter_0, label_filter_1) LOOKUP_JOIN(label_filter_1, wisps) */ "
		if plan.SelectKeyword() != wantKw {
			t.Fatalf("SelectKeyword = %q, want %q", plan.SelectKeyword(), wantKw)
		}
		if plan.Distinct {
			t.Fatal("multiple equality AND labels must not set Distinct")
		}
	})

	t.Run("single LabelsAny uses direct equality", func(t *testing.T) {
		t.Parallel()
		plan := BuildLabelDrivenSearch(types.IssueFilter{LabelsAny: []string{"p0"}}, IssuesFilterTables)
		if got, want := plan.FromSQL, "labels label_filter_any JOIN issues ON issues.id = label_filter_any.issue_id"; got != want {
			t.Fatalf("FromSQL = %q, want %q", got, want)
		}
		if len(plan.Where) != 1 || plan.Where[0] != "label_filter_any.label = ?" {
			t.Fatalf("Where = %v", plan.Where)
		}
		if len(plan.Args) != 1 || plan.Args[0] != "p0" {
			t.Fatalf("Args = %v", plan.Args)
		}
	})

	t.Run("multi LabelsAny deduplicates in derived subquery and preserves MergeInto args", func(t *testing.T) {
		t.Parallel()
		plan := BuildLabelDrivenSearch(types.IssueFilter{LabelsAny: []string{"p0", "p1"}}, IssuesFilterTables)
		wantFrom := "(SELECT DISTINCT issue_id FROM labels WHERE label IN (?,?)) label_filter_any JOIN issues ON issues.id = label_filter_any.issue_id"
		if plan.FromSQL != wantFrom {
			t.Fatalf("FromSQL = %q, want %q", plan.FromSQL, wantFrom)
		}
		if plan.Distinct {
			t.Fatal("deduped derived LabelsAny must not set outer Distinct")
		}
		if len(plan.Where) != 0 {
			t.Fatalf("Where = %v, want empty", plan.Where)
		}
		mergedWhere, mergedArgs := plan.MergeInto([]string{"status = ?"}, []any{"open"})
		if len(mergedWhere) != 1 || mergedWhere[0] != "status = ?" {
			t.Fatalf("mergedWhere = %v", mergedWhere)
		}
		if len(mergedArgs) != 3 || mergedArgs[0] != "p0" || mergedArgs[1] != "p1" || mergedArgs[2] != "open" {
			t.Fatalf("mergedArgs = %v, want [p0 p1 open]", mergedArgs)
		}
	})

	t.Run("explicit IDs keep primary-key driver", func(t *testing.T) {
		t.Parallel()
		plan := BuildLabelDrivenSearch(types.IssueFilter{
			IDs:    []string{"bd-1", "bd-2"},
			Labels: []string{"gc:session"},
		}, IssuesFilterTables)
		if plan.FromSQL != "issues" {
			t.Fatalf("FromSQL = %q, want plain issues", plan.FromSQL)
		}
		if plan.HintSQL != "" {
			t.Fatalf("HintSQL = %q, want empty", plan.HintSQL)
		}
		if len(plan.Filter.Labels) != 1 || plan.Filter.Labels[0] != "gc:session" {
			t.Fatalf("Labels must remain on residual filter when IDs drive: %v", plan.Filter.Labels)
		}
	})
}

func TestBuildLabelDrivenReadyDrivesFromLabelIndex(t *testing.T) {
	t.Parallel()

	plan := BuildLabelDrivenReady(types.WorkFilter{
		Labels:    []string{"gc:session"},
		LabelsAny: []string{"lane-a", "lane-b"},
	}, WispsFilterTables)
	if !strings.HasPrefix(plan.FromSQL, "(SELECT DISTINCT issue_id FROM wisp_labels WHERE label IN (?,?)) label_filter_any ") ||
		!strings.HasSuffix(plan.FromSQL, "JOIN wisps ON wisps.id = label_filter_any.issue_id") {
		t.Fatalf("FromSQL = %q", plan.FromSQL)
	}
	if !strings.Contains(plan.SelectKeyword(), "JOIN_ORDER(label_filter_any, label_filter_0, wisps)") {
		t.Fatalf("SelectKeyword = %q", plan.SelectKeyword())
	}
	if len(plan.Filter.Labels) != 0 || len(plan.Filter.LabelsAny) != 0 {
		t.Fatalf("label filters must be cleared on residual WorkFilter: %+v", plan.Filter)
	}
	whereSQL, args := plan.ApplyWhere("WHERE status = ?", []any{"open"})
	if whereSQL != "WHERE label_filter_0.label = ? AND status = ?" {
		t.Fatalf("whereSQL = %q", whereSQL)
	}
	if len(args) != 4 || args[0] != "lane-a" || args[1] != "lane-b" || args[2] != "gc:session" || args[3] != "open" {
		t.Fatalf("args = %v, want [lane-a lane-b gc:session open]", args)
	}
}
