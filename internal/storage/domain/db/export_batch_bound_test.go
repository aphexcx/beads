package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/steveyegge/beads/internal/storage/doltutil"
	"github.com/steveyegge/beads/internal/storage/domain"
	"github.com/steveyegge/beads/internal/storage/schema"
	"github.com/steveyegge/beads/internal/testutil"
	"github.com/steveyegge/beads/internal/types"
)

var inClausePlaceholderPattern = regexp.MustCompile(`(?i)\bIN\s*\(\s*\?(?:\s*,\s*\?)*\s*\)`)

type recordedQuery struct {
	sql               string
	argCount          int
	maxInPlaceholders int
}

type recordingRunner struct {
	inner Runner

	mu      sync.Mutex
	queries []recordedQuery
	onQuery func(q string, inCount int)
}

func (r *recordingRunner) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	r.record(query, len(args))
	return r.inner.ExecContext(ctx, query, args...)
}

func (r *recordingRunner) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	inMax := r.record(query, len(args))
	rows, err := r.inner.QueryContext(ctx, query, args...)
	if r.onQuery != nil {
		r.onQuery(query, inMax)
	}
	return rows, err
}

func (r *recordingRunner) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	r.record(query, len(args))
	return r.inner.QueryRowContext(ctx, query, args...)
}

func (r *recordingRunner) record(query string, argCount int) int {
	inMax := maxINPlaceholderCount(query)
	r.mu.Lock()
	r.queries = append(r.queries, recordedQuery{
		sql:               query,
		argCount:          argCount,
		maxInPlaceholders: inMax,
	})
	r.mu.Unlock()
	return inMax
}

func (r *recordingRunner) reset() {
	r.mu.Lock()
	r.queries = nil
	r.mu.Unlock()
}

func (r *recordingRunner) snapshot() []recordedQuery {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]recordedQuery, len(r.queries))
	copy(out, r.queries)
	return out
}

func maxINPlaceholderCount(query string) int {
	matches := inClausePlaceholderPattern.FindAllString(query, -1)
	maxCount := 0
	for _, m := range matches {
		if n := strings.Count(m, "?"); n > maxCount {
			maxCount = n
		}
	}
	return maxCount
}

func startLocalDoltForBatchTest(t *testing.T) *sql.DB {
	t.Helper()
	testutil.RequireDoltBinary(t)
	doltBin, err := exec.LookPath("dolt")
	require.NoError(t, err)

	dataDir := t.TempDir()
	initCmd := exec.Command(doltBin, "init", "--name", "test", "--email", "test@example.com")
	initCmd.Dir = dataDir
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("dolt init: %v\n%s", err, out)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())

	srvCtx, stopSrv := context.WithCancel(context.Background())
	cmd := exec.CommandContext(srvCtx, doltBin, "sql-server",
		"--host", "127.0.0.1",
		"--port", strconv.Itoa(port),
		"--data-dir", dataDir,
		"--loglevel", "warning",
	)
	cmd.Dir = dataDir
	require.NoError(t, cmd.Start())
	t.Cleanup(func() {
		stopSrv()
		_ = cmd.Wait()
	})

	addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		c, dialErr := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if dialErr == nil {
			_ = c.Close()
			break
		}
	}

	ctx := context.Background()
	rootDB, err := sql.Open("mysql", doltutil.ServerDSN{Host: "127.0.0.1", Port: port, User: "root"}.String())
	require.NoError(t, err)
	defer rootDB.Close()

	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if err := rootDB.PingContext(ctx); err == nil {
			break
		}
	}
	require.NoError(t, rootDB.PingContext(ctx))

	const dbName = "beads_batch_bound_test"
	_, err = rootDB.ExecContext(ctx, "CREATE DATABASE `"+dbName+"`")
	require.NoError(t, err)

	sqlDB, err := sql.Open("mysql", doltutil.ServerDSN{Host: "127.0.0.1", Port: port, User: "root", Database: dbName}.String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = sqlDB.Close() })
	require.NoError(t, sqlDB.PingContext(ctx))

	_, err = schema.MigrateUp(ctx, sqlDB)
	require.NoError(t, err)
	return sqlDB
}

func seedBatchBoundCorpus(t *testing.T, sqlDB *sql.DB, nDurable, nWisps int) (durableIDs, wispIDs []string, wantLabels map[string][]string) {
	t.Helper()
	ctx := context.Background()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	wantLabels = make(map[string][]string, nDurable+nWisps)

	insertBatch := func(table string, ids []string, ephemeral bool) {
		for start := 0; start < len(ids); start += 100 {
			end := min(start+100, len(ids))
			var b strings.Builder
			args := make([]any, 0, (end-start)*8)
			fmt.Fprintf(&b, "INSERT INTO %s (id, title, description, design, acceptance_criteria, notes, status, priority, issue_type, ephemeral, created_at, updated_at) VALUES ", table)
			for i, id := range ids[start:end] {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteString("(?, ?, '', '', '', '', 'open', 2, 'task', ?, ?, ?)")
				args = append(args, id, "Item "+id, ephemeral, now, now)
			}
			_, err := sqlDB.ExecContext(ctx, b.String(), args...)
			require.NoError(t, err)
		}
	}

	durableIDs = make([]string, nDurable)
	for i := range nDurable {
		durableIDs[i] = fmt.Sprintf("bb-d-%04d", i)
	}
	wispIDs = make([]string, nWisps)
	for i := range nWisps {
		wispIDs[i] = fmt.Sprintf("bb-w-%04d", i)
	}

	insertBatch("issues", durableIDs, false)
	insertBatch("wisps", wispIDs, true)

	// Seed labels: index 0 has no labels, index 1 has 10 labels inserted out of order,
	// boundary records around 200 and 400 have distinct labels, and every 5th record has labels.
	insertLabelRows := func(table string, pairs [][2]string) {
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
			_, err := sqlDB.ExecContext(ctx, b.String(), args...)
			require.NoError(t, err)
		}
	}

	var durableLbls, wispLbls [][2]string
	for i, id := range durableIDs {
		switch {
		case i == 0:
			// Intentionally no labels.
		case i == 1:
			for k := 9; k >= 0; k-- {
				lbl := fmt.Sprintf("many-%02d", k)
				durableLbls = append(durableLbls, [2]string{id, lbl})
			}
			for k := 0; k < 10; k++ {
				wantLabels[id] = append(wantLabels[id], fmt.Sprintf("many-%02d", k))
			}
		case i == 198 || i == 199 || i == 200 || i == 201 || i == 399 || i == 400 || i == 401 || i == nDurable-1 || i%5 == 0:
			l1 := fmt.Sprintf("b-%04d-a", i)
			l2 := fmt.Sprintf("b-%04d-z", i)
			durableLbls = append(durableLbls, [2]string{id, l2}, [2]string{id, l1})
			wantLabels[id] = []string{l1, l2}
		}
	}
	for i, id := range wispIDs {
		if i == 0 || i == 198 || i == 199 || i == 200 || i == 201 || i == nWisps-1 || i%7 == 0 {
			l1 := fmt.Sprintf("w-%04d-a", i)
			l2 := fmt.Sprintf("w-%04d-z", i)
			wispLbls = append(wispLbls, [2]string{id, l2}, [2]string{id, l1})
			wantLabels[id] = []string{l1, l2}
		}
	}
	insertLabelRows("labels", durableLbls)
	insertLabelRows("wisp_labels", wispLbls)

	// Seed comments across batch boundaries.
	for _, idx := range []int{0, 199, 200, 400} {
		_, err := sqlDB.ExecContext(ctx,
			"INSERT INTO comments (id, issue_id, author, text, created_at) VALUES (?, ?, 'tester', ?, ?)",
			fmt.Sprintf("c-d-%04d", idx), durableIDs[idx], fmt.Sprintf("comment-%d", idx), now)
		require.NoError(t, err)
	}
	for _, idx := range []int{0, 199, 200} {
		_, err := sqlDB.ExecContext(ctx,
			"INSERT INTO wisp_comments (id, issue_id, author, text, created_at) VALUES (?, ?, 'tester', ?, ?)",
			fmt.Sprintf("c-w-%04d", idx), wispIDs[idx], fmt.Sprintf("wcomment-%d", idx), now)
		require.NoError(t, err)
	}

	// Seed blocking dependencies across batch boundaries.
	depRepo := NewDependencySQLRepository(sqlDB)
	require.NoError(t, depRepo.Insert(ctx, &types.Dependency{
		IssueID:     durableIDs[200],
		DependsOnID: durableIDs[199],
		Type:        types.DepBlocks,
		CreatedAt:   now,
		CreatedBy:   "tester",
	}, "tester", domain.DepInsertOpts{UseWispsTable: false}))
	require.NoError(t, depRepo.Insert(ctx, &types.Dependency{
		IssueID:     wispIDs[200],
		DependsOnID: wispIDs[199],
		Type:        types.DepBlocks,
		CreatedAt:   now,
		CreatedBy:   "tester",
	}, "tester", domain.DepInsertOpts{UseWispsTable: true}))

	return durableIDs, wispIDs, wantLabels
}

func assertAllQueriesBounded(t *testing.T, label string, queries []recordedQuery, bound int) {
	t.Helper()
	var violations []string
	maxSeen := 0
	for _, q := range queries {
		if q.maxInPlaceholders > maxSeen {
			maxSeen = q.maxInPlaceholders
		}
		if q.maxInPlaceholders > bound {
			snippet := strings.Join(strings.Fields(q.sql), " ")
			if len(snippet) > 120 {
				snippet = snippet[:120] + "..."
			}
			violations = append(violations, fmt.Sprintf("IN(%d > %d): %s", q.maxInPlaceholders, bound, snippet))
		}
	}
	t.Logf("%s: queries=%d max_in_placeholders=%d bound=%d", label, len(queries), maxSeen, bound)
	require.Empty(t, violations, "%s exceeded IN-clause ID bound %d:\n%s", label, bound, strings.Join(violations, "\n"))
}

func TestBulkLookupsBoundINClauseSize(t *testing.T) {
	sqlDB := startLocalDoltForBatchTest(t)
	const (
		nDurable = 450
		nWisps   = 250
		bound    = queryBatchSize // 200
	)
	durableIDs, wispIDs, wantLabels := seedBatchBoundCorpus(t, sqlDB, nDurable, nWisps)
	allIDs := make([]string, 0, nDurable+nWisps)
	allIDs = append(allIDs, durableIDs...)
	allIDs = append(allIDs, wispIDs...)

	ctx := context.Background()
	rec := &recordingRunner{inner: sqlDB}

	t.Run("labels_ListByIssueIDs_durable", func(t *testing.T) {
		rec.reset()
		// Include duplicate IDs spanning batches to verify labels are never doubled.
		withDups := append(append([]string{}, allIDs...), durableIDs[1], durableIDs[199], durableIDs[200])
		got, err := NewLabelSQLRepository(rec).ListByIssueIDs(ctx, withDups, domain.LabelOpts{UseWispsTable: false})
		require.NoError(t, err)
		assertAllQueriesBounded(t, "labels.ListByIssueIDs", rec.snapshot(), bound)
		for _, id := range durableIDs {
			require.Equal(t, wantLabels[id], got[id], "durable labels mismatch for %s", id)
		}
	})

	t.Run("labels_ListByIssueIDs_wisps", func(t *testing.T) {
		rec.reset()
		withDups := append(append([]string{}, allIDs...), wispIDs[0], wispIDs[199], wispIDs[200])
		got, err := NewLabelSQLRepository(rec).ListByIssueIDs(ctx, withDups, domain.LabelOpts{UseWispsTable: true})
		require.NoError(t, err)
		assertAllQueriesBounded(t, "wisp_labels.ListByIssueIDs", rec.snapshot(), bound)
		for _, id := range wispIDs {
			require.Equal(t, wantLabels[id], got[id], "wisp labels mismatch for %s", id)
		}
	})

	t.Run("comments_ListByIssueIDs_and_CountsByIssueIDs", func(t *testing.T) {
		repo := NewCommentSQLRepository(rec)
		for _, useWisps := range []bool{false, true} {
			rec.reset()
			comments, err := repo.ListByIssueIDs(ctx, allIDs, domain.CommentOpts{UseWispsTable: useWisps})
			require.NoError(t, err)
			counts, err := repo.CountsByIssueIDs(ctx, allIDs, domain.CommentOpts{UseWispsTable: useWisps})
			require.NoError(t, err)
			name := "comments"
			if useWisps {
				name = "wisp_comments"
			}
			assertAllQueriesBounded(t, name, rec.snapshot(), bound)
			if !useWisps {
				require.Len(t, comments[durableIDs[200]], 1)
				require.Equal(t, 1, counts[durableIDs[200]])
			} else {
				require.Len(t, comments[wispIDs[200]], 1)
				require.Equal(t, 1, counts[wispIDs[200]])
			}
		}
	})

	t.Run("dependencies_Counts_List_BlockingInfo", func(t *testing.T) {
		repo := NewDependencySQLRepository(rec)
		for _, useWisps := range []bool{false, true} {
			rec.reset()
			counts, err := repo.CountsByIssueIDs(ctx, allIDs, domain.DepCountsOpts{UseWispsTable: useWisps})
			require.NoError(t, err)
			_, err = repo.ListByIssueIDs(ctx, allIDs, domain.DepListOpts{
				Direction:     domain.DepDirectionBoth,
				UseWispsTable: useWisps,
			})
			require.NoError(t, err)
			_, err = repo.GetBlockingInfo(ctx, allIDs, domain.DepListOpts{UseWispsTable: useWisps})
			require.NoError(t, err)
			name := "dependencies"
			if useWisps {
				name = "wisp_dependencies"
			}
			assertAllQueriesBounded(t, name, rec.snapshot(), bound)
			if !useWisps {
				require.Equal(t, 1, counts[durableIDs[200]].DependencyCount)
				require.Equal(t, 1, counts[durableIDs[199]].DependentCount)
			} else {
				require.Equal(t, 1, counts[wispIDs[200]].DependencyCount)
				require.Equal(t, 1, counts[wispIDs[199]].DependentCount)
			}
		}
	})

	t.Run("issues_and_wisps_GetByIDs", func(t *testing.T) {
		repo := NewIssueSQLRepository(rec)
		rec.reset()
		gotDurable, err := repo.GetByIDs(ctx, durableIDs, domain.IssueTableOpts{UseWispsTable: false})
		require.NoError(t, err)
		gotWisps, err := repo.GetByIDs(ctx, wispIDs, domain.IssueTableOpts{UseWispsTable: true})
		require.NoError(t, err)
		assertAllQueriesBounded(t, "issues/wisps.GetByIDs", rec.snapshot(), bound)
		require.Len(t, gotDurable, nDurable)
		require.Len(t, gotWisps, nWisps)
	})

	t.Run("searchUnion_fetchIssuesByIDs", func(t *testing.T) {
		repo := NewIssueSQLRepository(rec)
		rec.reset()
		page, err := repo.SearchAcrossIssuesAndWisps(ctx, "", types.IssueFilter{Limit: 0, MaxRows: 0, SkipLabels: true})
		require.NoError(t, err)
		assertAllQueriesBounded(t, "searchUnion", rec.snapshot(), bound)
		require.Len(t, page.Items, nDurable+nWisps)
	})
}

func TestBulkLookupsStopOnCanceledContext(t *testing.T) {
	sqlDB := startLocalDoltForBatchTest(t)
	durableIDs, wispIDs, _ := seedBatchBoundCorpus(t, sqlDB, 450, 250)

	for _, tc := range []struct {
		name     string
		ids      []string
		useWisps bool
	}{
		{name: "labels", ids: durableIDs, useWisps: false},
		{name: "wisp_labels", ids: wispIDs, useWisps: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			rec := &recordingRunner{
				inner: sqlDB,
				onQuery: func(q string, inCount int) {
					if inCount > 0 {
						cancel()
					}
				},
			}

			_, err := NewLabelSQLRepository(rec).ListByIssueIDs(ctx, tc.ids, domain.LabelOpts{UseWispsTable: tc.useWisps})
			require.Error(t, err, "canceled context between batches must abort ListByIssueIDs")
			require.True(t, errors.Is(err, context.Canceled), "expected context.Canceled, got: %v", err)

			queries := rec.snapshot()
			require.Len(t, queries, 1, "must stop after the first batch once context is canceled")
			require.LessOrEqual(t, queries[0].maxInPlaceholders, queryBatchSize,
				"first batch must still respect the %d-ID bound", queryBatchSize)
		})
	}
}
