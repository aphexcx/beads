//go:build cgo

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/steveyegge/beads/internal/storage/dbproxy/proxy"
	"github.com/steveyegge/beads/internal/storage/doltutil"
	"github.com/steveyegge/beads/internal/storage/domain"
	domaindb "github.com/steveyegge/beads/internal/storage/domain/db"
	"github.com/steveyegge/beads/internal/types"
)

type proofSeedSpec struct {
	durableCount    int
	wispCount       int
	noHistoryCount  int
	noLabelAndMany  bool
	closedArchived  bool
	includeMemories bool
}

type seededProofExpectation struct {
	durableLabels  map[string][]string
	wispLabels     map[string][]string
	defaultIDs     map[string]bool
	allIDs         map[string]bool
	promotedIDs    map[string]bool
	unpromotedIDs  map[string]bool
	durableTotal   int
	wispTotal      int
	durableLblRows int
	wispLblRows    int
}

func initLocalProxiedProofProject(t *testing.T, bdBin string, doltPort int, prefix, dbName string) (proxiedProject, *sql.DB) {
	t.Helper()
	p := bdProxiedInit(t, bdBin, prefix,
		"--database", dbName,
		"--proxied-server-external-host", "127.0.0.1",
		"--proxied-server-external-port", strconv.Itoa(doltPort),
	)
	p.database = dbName

	sqlDB, err := sql.Open("mysql", doltutil.ServerDSN{
		Host:     "127.0.0.1",
		Port:     doltPort,
		User:     "root",
		Database: dbName,
	}.String())
	if err != nil {
		t.Fatalf("open db %s: %v", dbName, err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	return p, sqlDB
}

func seedProofFixture(t *testing.T, db *sql.DB, prefix string, spec proofSeedSpec) seededProofExpectation {
	t.Helper()
	ctx := context.Background()
	exp := seededProofExpectation{
		durableLabels: make(map[string][]string),
		wispLabels:    make(map[string][]string),
		defaultIDs:    make(map[string]bool),
		allIDs:        make(map[string]bool),
		promotedIDs:   make(map[string]bool),
		unpromotedIDs: make(map[string]bool),
	}

	baseTime := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	type rowSeed struct {
		id              string
		title           string
		status          string
		priority        int
		issueType       string
		ephemeral       bool
		noHistory       bool
		isTemplate      bool
		pinned          bool
		closedAt        *time.Time
		closeReason     string
		compactionLevel int
		compactedAt     *time.Time
		originalSize    int
		createdAt       time.Time
		updatedAt       time.Time
	}

	insertBatch := func(table string, rows []rowSeed) {
		for start := 0; start < len(rows); start += 100 {
			end := min(start+100, len(rows))
			var b strings.Builder
			args := make([]any, 0, (end-start)*16)
			fmt.Fprintf(&b,
				"INSERT INTO %s (id, title, description, design, acceptance_criteria, notes, status, priority, issue_type, ephemeral, no_history, is_template, pinned, closed_at, close_reason, compaction_level, compacted_at, original_size, created_at, updated_at) VALUES ",
				table,
			)
			for i, r := range rows[start:end] {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteString("(?, ?, '', '', '', '', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
				args = append(args,
					r.id, r.title, r.status, r.priority, r.issueType,
					r.ephemeral, r.noHistory, r.isTemplate, r.pinned,
					r.closedAt, r.closeReason, r.compactionLevel, r.compactedAt, r.originalSize,
					r.createdAt, r.updatedAt,
				)
			}
			if _, err := db.ExecContext(ctx, b.String(), args...); err != nil {
				t.Fatalf("insert %s batch: %v", table, err)
			}
		}
	}

	insertLabels := func(table string, pairs [][2]string) {
		for start := 0; start < len(pairs); start += 100 {
			end := min(start+100, len(pairs))
			var b strings.Builder
			args := make([]any, 0, (end-start)*2)
			fmt.Fprintf(&b, "INSERT INTO %s (issue_id, label) VALUES ", table)
			for i, p := range pairs[start:end] {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteString("(?, ?)")
				args = append(args, p[0], p[1])
			}
			if _, err := db.ExecContext(ctx, b.String(), args...); err != nil {
				t.Fatalf("insert %s batch: %v", table, err)
			}
		}
	}

	var durableRows, wispRows []rowSeed
	var durableLabelPairs, wispLabelPairs [][2]string

	addDurableLabel := func(id, label string) {
		durableLabelPairs = append(durableLabelPairs, [2]string{id, label})
		exp.durableLabels[id] = append(exp.durableLabels[id], label)
		exp.durableLblRows++
	}
	addWispLabel := func(id, label string) {
		wispLabelPairs = append(wispLabelPairs, [2]string{id, label})
		exp.wispLabels[id] = append(exp.wispLabels[id], label)
		exp.wispLblRows++
	}

	// Deterministic boundary-spanning durable records.
	for i := range spec.durableCount {
		id := fmt.Sprintf("%s-d-%04d", prefix, i)
		ts := baseTime.Add(time.Duration(i) * time.Second)
		durableRows = append(durableRows, rowSeed{
			id:        id,
			title:     fmt.Sprintf("Durable item %04d", i),
			status:    "open",
			priority:  i % 5,
			issueType: "task",
			createdAt: ts,
			updatedAt: ts,
		})
		exp.defaultIDs[id] = true
		exp.allIDs[id] = true

		// Ensure labels exist on both sides of batch boundaries (199, 200, 201, 399, 400, 401),
		// first and last records, while leaving index 0 unlabeled when noLabelAndMany is false
		// so every multi-record fixture has both labeled and unlabeled items.
		if i == 0 && spec.durableCount > 1 {
			continue
		}
		if i == 1 || i == spec.durableCount-1 ||
			i == 197 || i == 198 || i == 199 || i == 200 || i == 201 ||
			i == 398 || i == 399 || i == 400 || i == 401 ||
			i%17 == 0 {
			// Insert in reverse order to verify deterministic alphabetical label sorting.
			addDurableLabel(id, fmt.Sprintf("z-lbl-%04d", i))
			addDurableLabel(id, fmt.Sprintf("a-lbl-%04d", i))
		}
	}

	if spec.noLabelAndMany {
		noLblID := prefix + "-nolabel"
		manyLblID := prefix + "-manylabels"
		ts1 := baseTime.Add(1000 * time.Second)
		ts2 := baseTime.Add(1001 * time.Second)
		durableRows = append(durableRows,
			rowSeed{
				id: noLblID, title: "Record with zero labels",
				status: "open", priority: 2, issueType: "task",
				createdAt: ts1, updatedAt: ts1,
			},
			rowSeed{
				id: manyLblID, title: "Record with twenty-five labels",
				status: "open", priority: 1, issueType: "feature",
				createdAt: ts2, updatedAt: ts2,
			},
		)
		exp.defaultIDs[noLblID] = true
		exp.allIDs[noLblID] = true
		exp.defaultIDs[manyLblID] = true
		exp.allIDs[manyLblID] = true
		for k := 24; k >= 0; k-- {
			addDurableLabel(manyLblID, fmt.Sprintf("many-%02d", k))
		}
	}

	if spec.closedArchived {
		closedAt := baseTime.Add(2 * time.Hour)
		compactedAt := baseTime.Add(3 * time.Hour)

		categories := []struct {
			row       rowSeed
			inDefault bool
			wispTable bool
			labels    []string
		}{
			{
				row: rowSeed{
					id: prefix + "-st-open", title: "Open record",
					status: "open", priority: 2, issueType: "task",
					createdAt: baseTime.Add(2000 * time.Second), updatedAt: baseTime.Add(2000 * time.Second),
				},
				inDefault: true,
				labels:    []string{"state:open", "team:core"},
			},
			{
				row: rowSeed{
					id: prefix + "-st-inprog", title: "In progress record",
					status: "in_progress", priority: 1, issueType: "bug",
					createdAt: baseTime.Add(2001 * time.Second), updatedAt: baseTime.Add(2001 * time.Second),
				},
				inDefault: true,
				labels:    []string{"state:in_progress"},
			},
			{
				row: rowSeed{
					id: prefix + "-st-deferred", title: "Deferred record",
					status: "deferred", priority: 3, issueType: "chore",
					createdAt: baseTime.Add(2002 * time.Second), updatedAt: baseTime.Add(2002 * time.Second),
				},
				inDefault: true,
				labels:    []string{"state:deferred"},
			},
			{
				row: rowSeed{
					id: prefix + "-st-pinned", title: "Pinned record",
					status: "open", priority: 0, issueType: "epic", pinned: true,
					createdAt: baseTime.Add(2003 * time.Second), updatedAt: baseTime.Add(2003 * time.Second),
				},
				inDefault: true,
				labels:    []string{"state:pinned"},
			},
			{
				row: rowSeed{
					id: prefix + "-st-closed", title: "Closed record",
					status: "closed", priority: 2, issueType: "task",
					closedAt: &closedAt, closeReason: "completed cleanly",
					createdAt: baseTime.Add(2004 * time.Second), updatedAt: closedAt,
				},
				inDefault: true,
				labels:    []string{"state:closed", "release:v1"},
			},
			{
				row: rowSeed{
					id: prefix + "-st-archived", title: "Compacted archived closed record",
					status: "closed", priority: 2, issueType: "task",
					closedAt: &closedAt, closeReason: "archived after compaction",
					compactionLevel: 1, compactedAt: &compactedAt, originalSize: 4096,
					createdAt: baseTime.Add(2005 * time.Second), updatedAt: compactedAt,
				},
				inDefault: true,
				labels:    []string{"archive:tier1", "state:archived"},
			},
			{
				row: rowSeed{
					id: prefix + "-st-template", title: "Template record",
					status: "open", priority: 2, issueType: "task", isTemplate: true,
					createdAt: baseTime.Add(2006 * time.Second), updatedAt: baseTime.Add(2006 * time.Second),
				},
				inDefault: false,
				labels:    []string{"kind:template"},
			},
			{
				row: rowSeed{
					id: prefix + "-st-infra", title: "Infra message bead",
					status: "open", priority: 3, issueType: "message", ephemeral: true,
					createdAt: baseTime.Add(2007 * time.Second), updatedAt: baseTime.Add(2007 * time.Second),
				},
				inDefault: false,
				wispTable: true,
				labels:    []string{"kind:infra"},
			},
			{
				row: rowSeed{
					id: prefix + "-st-promoted", title: "Promoted no-history durable row",
					status: "open", priority: 2, issueType: "task", noHistory: true,
					createdAt: baseTime.Add(2008 * time.Second), updatedAt: baseTime.Add(2008 * time.Second),
				},
				inDefault: true,
				labels:    []string{"plane:promoted-durable"},
			},
		}

		for _, c := range categories {
			if c.wispTable {
				wispRows = append(wispRows, c.row)
				for _, l := range c.labels {
					addWispLabel(c.row.id, l)
				}
			} else {
				durableRows = append(durableRows, c.row)
				for _, l := range c.labels {
					addDurableLabel(c.row.id, l)
				}
				if c.row.noHistory {
					exp.promotedIDs[c.row.id] = true
				}
			}
			exp.allIDs[c.row.id] = true
			if c.inDefault {
				exp.defaultIDs[c.row.id] = true
			}
		}
	}

	// Ephemeral wisps (excluded from default export, included in --all).
	for i := range spec.wispCount {
		id := fmt.Sprintf("%s-w-%04d", prefix, i)
		ts := baseTime.Add(time.Duration(3000+i) * time.Second)
		wispRows = append(wispRows, rowSeed{
			id:        id,
			title:     fmt.Sprintf("Ephemeral wisp %04d", i),
			status:    "open",
			priority:  2,
			issueType: "task",
			ephemeral: true,
			createdAt: ts,
			updatedAt: ts,
		})
		exp.allIDs[id] = true
		if i == 0 || i == spec.wispCount-1 || i == 198 || i == 199 || i == 200 || i == 201 || i%19 == 0 {
			addWispLabel(id, fmt.Sprintf("wz-%04d", i))
			addWispLabel(id, fmt.Sprintf("wa-%04d", i))
		}
	}

	// Unpromoted no_history wisps (included in default and --all, stamped with wisp_plane: true).
	for i := range spec.noHistoryCount {
		id := fmt.Sprintf("%s-nh-%04d", prefix, i)
		ts := baseTime.Add(time.Duration(4000+i) * time.Second)
		wispRows = append(wispRows, rowSeed{
			id:        id,
			title:     fmt.Sprintf("No-history wisp %04d", i),
			status:    "open",
			priority:  2,
			issueType: "task",
			noHistory: true,
			createdAt: ts,
			updatedAt: ts,
		})
		exp.defaultIDs[id] = true
		exp.allIDs[id] = true
		exp.unpromotedIDs[id] = true
		if i == 0 || i == spec.noHistoryCount-1 || i == 198 || i == 199 || i == 200 || i == 201 || i%23 == 0 {
			addWispLabel(id, fmt.Sprintf("nh-%04d", i))
		}
	}

	insertBatch("issues", durableRows)
	insertBatch("wisps", wispRows)
	insertLabels("labels", durableLabelPairs)
	insertLabels("wisp_labels", wispLabelPairs)

	exp.durableTotal = len(durableRows)
	exp.wispTotal = len(wispRows)

	// Add a comment and a blocking dependency when >= 2 durable rows exist so all relation readers exercise data.
	if len(durableRows) >= 2 {
		depRepo := domaindb.NewDependencySQLRepository(db)
		if err := depRepo.Insert(ctx, &types.Dependency{
			IssueID:     durableRows[len(durableRows)-1].id,
			DependsOnID: durableRows[0].id,
			Type:        types.DepBlocks,
			CreatedAt:   baseTime,
			CreatedBy:   "tester",
		}, "tester", domain.DepInsertOpts{}); err != nil {
			t.Fatalf("insert dep: %v", err)
		}
		if _, err := db.ExecContext(ctx,
			"INSERT INTO comments (id, issue_id, author, text, created_at) VALUES (?, ?, 'tester', 'boundary comment', ?)",
			prefix+"-c1", durableRows[len(durableRows)-1].id, baseTime); err != nil {
			t.Fatalf("insert comment: %v", err)
		}
	}

	if spec.includeMemories {
		for k, v := range map[string]string{
			"kv.memory.zeta":  "second memory",
			"kv.memory.alpha": "first memory",
		} {
			if _, err := db.ExecContext(ctx, "REPLACE INTO config (`key`, value) VALUES (?, ?)", k, v); err != nil {
				t.Fatalf("seed memory %s: %v", k, err)
			}
		}
	}

	for id := range exp.durableLabels {
		sort.Strings(exp.durableLabels[id])
	}
	for id := range exp.wispLabels {
		sort.Strings(exp.wispLabels[id])
	}

	if _, err := db.ExecContext(ctx, "CALL DOLT_COMMIT('-Am', 'seed proof fixture')"); err != nil {
		// Empty fixture has nothing to commit; tolerate nothing-to-commit only.
		if !strings.Contains(strings.ToLower(err.Error()), "nothing to commit") {
			t.Fatalf("dolt commit fixture: %v", err)
		}
	}
	return exp
}

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func verifyExportStreamAgainstExpectation(t *testing.T, name string, raw []byte, all bool, exp seededProofExpectation, includeMemories bool) (int, int) {
	t.Helper()
	records := exportLines(t, string(raw))

	wantIDs := exp.defaultIDs
	if all {
		wantIDs = exp.allIDs
	}

	gotIDs := make(map[string]bool, len(records))
	totalLabels := 0
	memCount := 0
	for _, rec := range records {
		switch rec["_type"] {
		case "memory":
			memCount++
		case "issue":
			id, _ := rec["id"].(string)
			if id == "" {
				t.Fatalf("%s: issue record missing id: %v", name, rec)
			}
			if gotIDs[id] {
				t.Fatalf("%s: duplicate exported issue id %s", name, id)
			}
			gotIDs[id] = true

			gotLabels := exportStrings(rec["labels"])
			totalLabels += len(gotLabels)

			var wantLabels []string
			if l, ok := exp.durableLabels[id]; ok {
				wantLabels = l
			} else if l, ok := exp.wispLabels[id]; ok {
				wantLabels = l
			}
			if len(wantLabels) == 0 {
				if len(gotLabels) != 0 {
					t.Fatalf("%s: record %s got unexpected labels %v", name, id, gotLabels)
				}
			} else if !reflect.DeepEqual(gotLabels, wantLabels) {
				t.Fatalf("%s: record %s labels = %v, want %v", name, id, gotLabels, wantLabels)
			}

			if exp.promotedIDs[id] {
				if _, marked := rec["wisp_plane"]; marked {
					t.Fatalf("%s: promoted durable record %s unexpectedly stamped wisp_plane", name, id)
				}
			}
			if exp.unpromotedIDs[id] {
				if wp, _ := rec["wisp_plane"].(bool); !wp {
					t.Fatalf("%s: unpromoted no_history wisp %s missing wisp_plane=true", name, id)
				}
			}
		default:
			t.Fatalf("%s: unexpected record _type=%v", name, rec["_type"])
		}
	}

	if len(gotIDs) != len(wantIDs) {
		t.Fatalf("%s: exported %d issues, want %d", name, len(gotIDs), len(wantIDs))
	}
	for id := range wantIDs {
		if !gotIDs[id] {
			t.Fatalf("%s: missing expected issue %s", name, id)
		}
	}
	if all && includeMemories && memCount != 2 {
		t.Fatalf("%s: --all exported %d memories, want 2", name, memCount)
	}
	if !all && memCount != 0 {
		t.Fatalf("%s: default export unexpectedly included %d memories", name, memCount)
	}

	return len(gotIDs), totalLabels
}

// TestExportByteEqualProofs proves that the branch export produces exact,
// deterministically ordered JSONL records with every label intact across all
// boundary and archival fixtures, and when BEADS_TEST_BASE_BD_BINARY is set,
// proves byte-for-byte equality against the unmodified base bd binary on the
// exact same throwaway Dolt store.
func TestExportByteEqualProofs(t *testing.T) {
	doltPort, _ := startLocalExportDoltServer(t)
	branchBD := buildEmbeddedBD(t)
	baseBD := strings.TrimSpace(os.Getenv("BEADS_TEST_BASE_BD_BINARY"))

	fixtures := []struct {
		name   string
		prefix string
		spec   proofSeedSpec
	}{
		{
			name:   "empty_store",
			prefix: "pe",
			spec:   proofSeedSpec{},
		},
		{
			name:   "no_label_and_many_labels",
			prefix: "pm",
			spec:   proofSeedSpec{noLabelAndMany: true},
		},
		{
			name:   "boundary_199",
			prefix: "p199",
			spec:   proofSeedSpec{durableCount: 199},
		},
		{
			name:   "boundary_200",
			prefix: "p200",
			spec:   proofSeedSpec{durableCount: 200},
		},
		{
			name:   "boundary_201",
			prefix: "p201",
			spec:   proofSeedSpec{durableCount: 201},
		},
		{
			name:   "multi_batch_450",
			prefix: "p450",
			spec:   proofSeedSpec{durableCount: 450},
		},
		{
			name:   "wisps_with_labels",
			prefix: "pw",
			spec:   proofSeedSpec{durableCount: 10, wispCount: 220, noHistoryCount: 210},
		},
		{
			name:   "closed_and_archived",
			prefix: "pa",
			spec:   proofSeedSpec{durableCount: 5, closedArchived: true, includeMemories: true},
		},
	}

	for _, fx := range fixtures {
		t.Run(fx.name, func(t *testing.T) {
			dbName := "bdproof_" + fx.name
			p, db := initLocalProxiedProofProject(t, branchBD, doltPort, fx.prefix, dbName)
			exp := seedProofFixture(t, db, fx.prefix, fx.spec)

			for _, mode := range []struct {
				label string
				args  []string
				all   bool
			}{
				{label: "default", args: []string{"export"}, all: false},
				{label: "all", args: []string{"export", "--all"}, all: true},
			} {
				out1, stderr1, err := bdProxiedRunBuffers(t, branchBD, p.dir, mode.args...)
				if err != nil {
					t.Fatalf("branch %s export failed: %v\nstderr:\n%s", mode.label, err, stderr1)
				}
				out2, stderr2, err := bdProxiedRunBuffers(t, branchBD, p.dir, mode.args...)
				if err != nil {
					t.Fatalf("branch %s repeat export failed: %v\nstderr:\n%s", mode.label, err, stderr2)
				}
				if out1 != out2 {
					t.Fatalf("branch %s export not deterministic across repeated runs:\n%s",
						mode.label, firstStreamDiff(out1, out2))
				}

				recCount, lblCount := verifyExportStreamAgainstExpectation(
					t, fx.name+"/"+mode.label, []byte(out1), mode.all, exp, fx.spec.includeMemories,
				)

				if baseBD == "" {
					t.Logf("fixture=%s mode=%s records=%d labels=%d bytes=%d sha256=%s (base comparison skipped: set BEADS_TEST_BASE_BD_BINARY)",
						fx.name, mode.label, recCount, lblCount, len(out1), sha256Hex([]byte(out1)))
					continue
				}

				// Shut down branch proxy so base binary starts its own proxy against the exact same DB.
				if err := proxy.Shutdown(p.proxyRoot); err != nil {
					t.Fatalf("shutdown branch proxy before base run: %v", err)
				}
				baseOut, baseStderr, err := bdProxiedRunBuffers(t, baseBD, p.dir, mode.args...)
				if err != nil {
					t.Fatalf("base %s export failed: %v\nstderr:\n%s", mode.label, err, baseStderr)
				}
				if err := proxy.Shutdown(p.proxyRoot); err != nil {
					t.Fatalf("shutdown base proxy after base run: %v", err)
				}

				if !bytes.Equal([]byte(baseOut), []byte(out1)) {
					t.Fatalf("fixture=%s mode=%s base vs branch export differs:\n%s",
						fx.name, mode.label, firstStreamDiff(out1, baseOut))
				}
				t.Logf("BYTE-EQUAL fixture=%s mode=%s records=%d labels=%d bytes=%d sha256=%s",
					fx.name, mode.label, recCount, lblCount, len(out1), sha256Hex([]byte(out1)))
			}
		})
	}
}

func loadAllTableLabels(t *testing.T, db *sql.DB, table string) (map[string][]string, int) {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		fmt.Sprintf("SELECT issue_id, label FROM %s ORDER BY issue_id, label", table))
	if err != nil {
		t.Fatalf("query %s: %v", table, err)
	}
	defer rows.Close()

	out := make(map[string][]string)
	total := 0
	for rows.Next() {
		var id, label string
		if err := rows.Scan(&id, &label); err != nil {
			t.Fatalf("scan %s: %v", table, err)
		}
		out[id] = append(out[id], label)
		total++
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows %s: %v", table, err)
	}
	return out, total
}

func loadTableIDs(t *testing.T, db *sql.DB, table string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		fmt.Sprintf("SELECT id FROM %s ORDER BY id", table))
	if err != nil {
		t.Fatalf("query ids from %s: %v", table, err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatalf("scan id from %s: %v", table, err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows ids from %s: %v", table, err)
	}
	return out
}

// TestExportRestorePreservesEveryLabel exports a multi-batch store spanning
// durable records, zero/many labels, batch boundaries, closed and archived
// records, ephemeral wisps, unpromoted no-history wisps, and promoted
// no-history durable rows, restores the JSONL into a fresh throwaway store via
// `bd import`, and proves exact counts and record-by-record label equality.
func TestExportRestorePreservesEveryLabel(t *testing.T) {
	doltPort, _ := startLocalExportDoltServer(t)
	bdBin := buildEmbeddedBD(t)

	srcProj, srcDB := initLocalProxiedProofProject(t, bdBin, doltPort, "rst", "bdrestore_src")
	_ = seedProofFixture(t, srcDB, "rst", proofSeedSpec{
		durableCount:    450,
		wispCount:       220,
		noHistoryCount:  210,
		noLabelAndMany:  true,
		closedArchived:  true,
		includeMemories: true,
	})

	exportPath := filepath.Join(t.TempDir(), "full-restore-proof.jsonl")
	if _, stderr, err := bdProxiedRunBuffers(t, bdBin, srcProj.dir, "export", "--all", "-o", exportPath); err != nil {
		t.Fatalf("source bd export --all failed: %v\nstderr:\n%s", err, stderr)
	}
	srcExportBytes, err := os.ReadFile(exportPath)
	if err != nil {
		t.Fatalf("read exported file: %v", err)
	}

	dstProj, dstDB := initLocalProxiedProofProject(t, bdBin, doltPort, "rst", "bdrestore_dst")
	importReport := bdProxiedImport(t, bdBin, dstProj.dir, exportPath)
	t.Logf("import report:\n%s", strings.TrimSpace(importReport))

	srcDurableIDs := loadTableIDs(t, srcDB, "issues")
	dstDurableIDs := loadTableIDs(t, dstDB, "issues")
	if !reflect.DeepEqual(srcDurableIDs, dstDurableIDs) {
		t.Fatalf("restored durable issue IDs mismatch: src=%d dst=%d", len(srcDurableIDs), len(dstDurableIDs))
	}

	srcWispIDs := loadTableIDs(t, srcDB, "wisps")
	dstWispIDs := loadTableIDs(t, dstDB, "wisps")
	if !reflect.DeepEqual(srcWispIDs, dstWispIDs) {
		t.Fatalf("restored wisp IDs mismatch: src=%d dst=%d", len(srcWispIDs), len(dstWispIDs))
	}

	srcDurableLabels, srcDurableLblCount := loadAllTableLabels(t, srcDB, "labels")
	dstDurableLabels, dstDurableLblCount := loadAllTableLabels(t, dstDB, "labels")
	if srcDurableLblCount != dstDurableLblCount {
		t.Fatalf("durable label count mismatch: src=%d dst=%d", srcDurableLblCount, dstDurableLblCount)
	}
	for _, id := range srcDurableIDs {
		if !reflect.DeepEqual(srcDurableLabels[id], dstDurableLabels[id]) {
			t.Fatalf("durable record %s labels after restore = %v, want %v", id, dstDurableLabels[id], srcDurableLabels[id])
		}
	}
	if len(srcDurableLabels) != len(dstDurableLabels) {
		t.Fatalf("labeled durable record count mismatch: src=%d dst=%d", len(srcDurableLabels), len(dstDurableLabels))
	}

	srcWispLabels, srcWispLblCount := loadAllTableLabels(t, srcDB, "wisp_labels")
	dstWispLabels, dstWispLblCount := loadAllTableLabels(t, dstDB, "wisp_labels")
	if srcWispLblCount != dstWispLblCount {
		t.Fatalf("wisp label count mismatch: src=%d dst=%d", srcWispLblCount, dstWispLblCount)
	}
	for _, id := range srcWispIDs {
		if !reflect.DeepEqual(srcWispLabels[id], dstWispLabels[id]) {
			t.Fatalf("wisp record %s labels after restore = %v, want %v", id, dstWispLabels[id], srcWispLabels[id])
		}
	}
	if len(srcWispLabels) != len(dstWispLabels) {
		t.Fatalf("labeled wisp record count mismatch: src=%d dst=%d", len(srcWispLabels), len(dstWispLabels))
	}

	// Re-export the restored store and confirm byte-for-byte identity with the original export.
	reexportPath := filepath.Join(t.TempDir(), "reexport.jsonl")
	if _, stderr, err := bdProxiedRunBuffers(t, bdBin, dstProj.dir, "export", "--all", "-o", reexportPath); err != nil {
		t.Fatalf("restored bd export --all failed: %v\nstderr:\n%s", err, stderr)
	}
	dstExportBytes, err := os.ReadFile(reexportPath)
	if err != nil {
		t.Fatalf("read re-exported file: %v", err)
	}
	if !bytes.Equal(srcExportBytes, dstExportBytes) {
		t.Fatalf("re-export after restore differs from source export:\n%s",
			firstStreamDiff(string(srcExportBytes), string(dstExportBytes)))
	}

	t.Logf("RESTORE-PROOF durable_issues=%d wisps=%d total_records=%d durable_labels=%d wisp_labels=%d total_labels=%d labeled_durable=%d labeled_wisps=%d reexport_sha256=%s",
		len(dstDurableIDs), len(dstWispIDs), len(dstDurableIDs)+len(dstWispIDs),
		dstDurableLblCount, dstWispLblCount, dstDurableLblCount+dstWispLblCount,
		len(dstDurableLabels), len(dstWispLabels), sha256Hex(dstExportBytes),
	)
}
