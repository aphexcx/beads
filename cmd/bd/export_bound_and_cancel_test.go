//go:build cgo

package main

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/steveyegge/beads/internal/configfile"
	"github.com/steveyegge/beads/internal/storage/dbproxy/proxy"
	"github.com/steveyegge/beads/internal/storage/doltutil"
	"github.com/steveyegge/beads/internal/storage/domain"
	domaindb "github.com/steveyegge/beads/internal/storage/domain/db"
	"github.com/steveyegge/beads/internal/storage/schema"
	"github.com/steveyegge/beads/internal/storage/uow"
	"github.com/steveyegge/beads/internal/testutil"
	"github.com/steveyegge/beads/internal/types"
)

const exportLookupIDBound = 200

var exportINPlaceholderRE = regexp.MustCompile(`(?i)\bIN\s*\(\s*\?(?:\s*,\s*\?)*\s*\)`)

func maxExportINPlaceholders(query string) int {
	matches := exportINPlaceholderRE.FindAllString(query, -1)
	maxCount := 0
	for _, m := range matches {
		if n := strings.Count(m, "?"); n > maxCount {
			maxCount = n
		}
	}
	return maxCount
}

// startLocalExportDoltServer starts a throwaway dolt sql-server in t.TempDir()
// without requiring Docker. Never touches any live store or production port.
func startLocalExportDoltServer(t *testing.T) (int, *sql.DB) {
	t.Helper()
	testutil.RequireDoltBinary(t)
	doltBin, err := exec.LookPath("dolt")
	if err != nil {
		t.Fatalf("look up dolt binary: %v", err)
	}

	dataDir := t.TempDir()
	initCmd := exec.Command(doltBin, "init", "--name", "test", "--email", "test@example.com")
	initCmd.Dir = dataDir
	if out, err := initCmd.CombinedOutput(); err != nil {
		t.Fatalf("dolt init: %v\n%s", err, out)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pick free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()

	srvCtx, stopSrv := context.WithCancel(context.Background())
	cmd := exec.CommandContext(srvCtx, doltBin, "sql-server",
		"--host", "127.0.0.1",
		"--port", strconv.Itoa(port),
		"--data-dir", dataDir,
		"--loglevel", "warning",
	)
	cmd.Dir = dataDir
	if err := cmd.Start(); err != nil {
		t.Fatalf("start dolt sql-server: %v", err)
	}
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

	adminDB, err := sql.Open("mysql", doltutil.ServerDSN{Host: "127.0.0.1", Port: port, User: "root"}.String())
	if err != nil {
		t.Fatalf("open admin db: %v", err)
	}
	t.Cleanup(func() { _ = adminDB.Close() })

	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if err := adminDB.PingContext(context.Background()); err == nil {
			break
		}
	}
	if err := adminDB.PingContext(context.Background()); err != nil {
		t.Fatalf("dolt sql-server not ready on %s: %v", addr, err)
	}
	return port, adminDB
}

func saveAndResetExportFlags(t *testing.T) {
	t.Helper()
	origOut := exportOutput
	origAll := exportAll
	origInfra := exportIncludeInfra
	origScrub := exportScrub
	origNoMem := exportNoMemories
	origIncMem := exportIncludeMemories
	origExcl := exportExcludeOwners
	origVerb := exportVerbose
	origProxied := proxiedServerMode
	origUOW := uowProvider
	origCtx := rootCtx
	origJSON := jsonOutput

	exportOutput = ""
	exportAll = false
	exportIncludeInfra = false
	exportScrub = false
	exportNoMemories = false
	exportIncludeMemories = false
	exportExcludeOwners = nil
	exportVerbose = false
	jsonOutput = false

	t.Cleanup(func() {
		exportOutput = origOut
		exportAll = origAll
		exportIncludeInfra = origInfra
		exportScrub = origScrub
		exportNoMemories = origNoMem
		exportIncludeMemories = origIncMem
		exportExcludeOwners = origExcl
		exportVerbose = origVerb
		proxiedServerMode = origProxied
		uowProvider = origUOW
		rootCtx = origCtx
		jsonOutput = origJSON
	})
}

type recordedExportQuery struct {
	sql   string
	inMax int
}

type exportRecordingRunner struct {
	inner domaindb.Runner

	mu      sync.Mutex
	queries []recordedExportQuery
}

func (r *exportRecordingRunner) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	r.record(query)
	return r.inner.ExecContext(ctx, query, args...)
}

func (r *exportRecordingRunner) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	r.record(query)
	return r.inner.QueryContext(ctx, query, args...)
}

func (r *exportRecordingRunner) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	r.record(query)
	return r.inner.QueryRowContext(ctx, query, args...)
}

func (r *exportRecordingRunner) record(query string) {
	r.mu.Lock()
	r.queries = append(r.queries, recordedExportQuery{
		sql:   query,
		inMax: maxExportINPlaceholders(query),
	})
	r.mu.Unlock()
}

func (r *exportRecordingRunner) reset() {
	r.mu.Lock()
	r.queries = nil
	r.mu.Unlock()
}

func (r *exportRecordingRunner) snapshot() []recordedExportQuery {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]recordedExportQuery, len(r.queries))
	copy(out, r.queries)
	return out
}

type recordingTx struct {
	runner domaindb.Runner
}

func (t *recordingTx) Runner() domaindb.Runner                 { return t.runner }
func (t *recordingTx) Commit(context.Context, string) error    { return nil }
func (t *recordingTx) Rollback(context.Context) error          { return nil }
func (t *recordingTx) RollbackUnlessCommitted(context.Context) {}

type recordingTxProvider struct {
	runner domaindb.Runner
}

func (p *recordingTxProvider) BeginTx(context.Context) (uow.Tx, error) {
	return &recordingTx{runner: p.runner}, nil
}

// TestExportProxiedSQLStatementIDBound proves that no SQL statement emitted
// during a full proxied-server export (default or --all) carries more than 200
// IDs in an IN (...) clause, while still exporting every durable and wisp
// record with every one of its labels intact.
func TestExportProxiedSQLStatementIDBound(t *testing.T) {
	saveAndResetExportFlags(t)

	port, adminDB := startLocalExportDoltServer(t)
	ctx := context.Background()

	const dbName = "beads_export_bound_test"
	if _, err := adminDB.ExecContext(ctx, "CREATE DATABASE `"+dbName+"`"); err != nil {
		t.Fatalf("create db: %v", err)
	}
	sqlDB, err := sql.Open("mysql", doltutil.ServerDSN{Host: "127.0.0.1", Port: port, User: "root", Database: dbName}.String())
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	if _, err := schema.MigrateUp(ctx, sqlDB); err != nil {
		t.Fatalf("migrate schema: %v", err)
	}

	const (
		nDurable   = 450
		nWisps     = 220
		nNoHistory = 210
	)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	seedRows := func(table string, ids []string, ephemeral, noHistory bool) {
		for start := 0; start < len(ids); start += 100 {
			end := min(start+100, len(ids))
			var b strings.Builder
			args := make([]any, 0, (end-start)*6)
			fmt.Fprintf(&b, "INSERT INTO %s (id, title, description, design, acceptance_criteria, notes, status, priority, issue_type, ephemeral, no_history, created_at, updated_at) VALUES ", table)
			for i, id := range ids[start:end] {
				if i > 0 {
					b.WriteByte(',')
				}
				b.WriteString("(?, ?, '', '', '', '', 'open', 2, 'task', ?, ?, ?, ?)")
				args = append(args, id, "Title "+id, ephemeral, noHistory, now, now)
			}
			if _, err := sqlDB.ExecContext(ctx, b.String(), args...); err != nil {
				t.Fatalf("insert %s: %v", table, err)
			}
		}
	}

	durableIDs := make([]string, nDurable)
	for i := range nDurable {
		durableIDs[i] = fmt.Sprintf("exb-d-%04d", i)
	}
	wispIDs := make([]string, nWisps)
	for i := range nWisps {
		wispIDs[i] = fmt.Sprintf("exb-w-%04d", i)
	}
	noHistWispIDs := make([]string, nNoHistory)
	for i := range nNoHistory {
		noHistWispIDs[i] = fmt.Sprintf("exb-nh-%04d", i)
	}

	seedRows("issues", durableIDs, false, false)
	seedRows("wisps", wispIDs, true, false)
	seedRows("wisps", noHistWispIDs, false, true)

	wantLabels := make(map[string][]string)
	seedLabels := func(table string, pairs [][2]string) {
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
			if _, err := sqlDB.ExecContext(ctx, b.String(), args...); err != nil {
				t.Fatalf("insert %s: %v", table, err)
			}
		}
	}

	var dPairs, wPairs [][2]string
	for i, id := range durableIDs {
		if i == 0 {
			continue // no labels
		}
		if i == 1 {
			for k := 14; k >= 0; k-- {
				dPairs = append(dPairs, [2]string{id, fmt.Sprintf("multi-%02d", k)})
			}
			for k := 0; k < 15; k++ {
				wantLabels[id] = append(wantLabels[id], fmt.Sprintf("multi-%02d", k))
			}
			continue
		}
		if i == 198 || i == 199 || i == 200 || i == 201 || i == 399 || i == 400 || i == 401 || i == nDurable-1 || i%10 == 0 {
			l1 := fmt.Sprintf("dl-%04d-a", i)
			l2 := fmt.Sprintf("dl-%04d-b", i)
			dPairs = append(dPairs, [2]string{id, l2}, [2]string{id, l1})
			wantLabels[id] = []string{l1, l2}
		}
	}
	for i, id := range wispIDs {
		if i == 0 || i == 199 || i == 200 || i == 201 || i == nWisps-1 {
			l := fmt.Sprintf("wl-%04d", i)
			wPairs = append(wPairs, [2]string{id, l})
			wantLabels[id] = []string{l}
		}
	}
	for i, id := range noHistWispIDs {
		if i == 0 || i == 199 || i == 200 {
			l := fmt.Sprintf("nhl-%04d", i)
			wPairs = append(wPairs, [2]string{id, l})
			wantLabels[id] = []string{l}
		}
	}
	seedLabels("labels", dPairs)
	seedLabels("wisp_labels", wPairs)

	// Add a blocking dependency and a comment so those readers execute on non-empty tables too.
	depRepo := domaindb.NewDependencySQLRepository(sqlDB)
	if err := depRepo.Insert(ctx, &types.Dependency{
		IssueID:     durableIDs[200],
		DependsOnID: durableIDs[199],
		Type:        types.DepBlocks,
		CreatedAt:   now,
		CreatedBy:   "tester",
	}, "tester", domain.DepInsertOpts{}); err != nil {
		t.Fatalf("insert dep: %v", err)
	}
	if _, err := sqlDB.ExecContext(ctx,
		"INSERT INTO comments (id, issue_id, author, text, created_at) VALUES ('c-1', ?, 'tester', 'hi', ?)",
		durableIDs[200], now); err != nil {
		t.Fatalf("insert comment: %v", err)
	}

	conn, err := sqlDB.Conn(ctx)
	if err != nil {
		t.Fatalf("pin conn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	rec := &exportRecordingRunner{inner: conn}

	for _, tc := range []struct {
		name      string
		all       bool
		wantCount int
	}{
		{name: "default_export", all: false, wantCount: nDurable + nNoHistory},
		{name: "all_export", all: true, wantCount: nDurable + nWisps + nNoHistory},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec.reset()
			outPath := filepath.Join(t.TempDir(), tc.name+".jsonl")
			exportOutput = outPath
			exportAll = tc.all

			uw, err := uow.NewUOW(ctx, &recordingTxProvider{runner: rec})
			if err != nil {
				t.Fatalf("NewUOW: %v", err)
			}
			if err := runExportFromSource(ctx, &uowExportSource{uw: uw}); err != nil {
				t.Fatalf("runExportFromSource: %v", err)
			}

			queries := rec.snapshot()
			maxSeen := 0
			var violations []string
			for _, q := range queries {
				if q.inMax > maxSeen {
					maxSeen = q.inMax
				}
				if q.inMax > exportLookupIDBound {
					snippet := strings.Join(strings.Fields(q.sql), " ")
					if len(snippet) > 120 {
						snippet = snippet[:120] + "..."
					}
					violations = append(violations, fmt.Sprintf("IN(%d > %d): %s", q.inMax, exportLookupIDBound, snippet))
				}
			}
			t.Logf("%s: total_queries=%d max_in_ids=%d bound=%d", tc.name, len(queries), maxSeen, exportLookupIDBound)
			if len(violations) > 0 {
				t.Fatalf("%s emitted unbounded IN statements (> %d IDs):\n%s",
					tc.name, exportLookupIDBound, strings.Join(violations, "\n"))
			}

			raw, err := os.ReadFile(outPath)
			if err != nil {
				t.Fatalf("read output: %v", err)
			}
			records := exportLines(t, string(raw))
			if len(records) != tc.wantCount {
				t.Fatalf("%s exported %d records, want %d", tc.name, len(records), tc.wantCount)
			}
			for id, want := range wantLabels {
				if !tc.all && strings.HasPrefix(id, "exb-w-") {
					continue
				}
				rec := exportIssueRecordByID(records, id)
				if rec == nil {
					t.Fatalf("%s missing expected record %s", tc.name, id)
				}
				got := exportStrings(rec["labels"])
				if strings.Join(got, ",") != strings.Join(want, ",") {
					t.Fatalf("%s labels for %s = %v, want %v", tc.name, id, got, want)
				}
			}
		})
	}
}

// exportWireSpyProxy records MySQL COM_QUERY packets between dbproxy and the
// throwaway dolt sql-server so tests can verify explicit KILL QUERY commands.
type exportWireSpyProxy struct {
	targetAddr string
	ln         net.Listener

	mu      sync.Mutex
	queries []string

	wg sync.WaitGroup
}

func startExportWireSpyProxy(t *testing.T, targetAddr string) *exportWireSpyProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen spy proxy: %v", err)
	}
	p := &exportWireSpyProxy{targetAddr: targetAddr, ln: ln}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			p.wg.Add(1)
			go func(client net.Conn) {
				defer p.wg.Done()
				p.handleConn(client)
			}(c)
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		p.wg.Wait()
	})
	return p
}

func (p *exportWireSpyProxy) port() int {
	return p.ln.Addr().(*net.TCPAddr).Port
}

func (p *exportWireSpyProxy) handleConn(client net.Conn) {
	defer func() { _ = client.Close() }()
	backend, err := net.DialTimeout("tcp", p.targetAddr, 5*time.Second)
	if err != nil {
		return
	}
	defer func() { _ = backend.Close() }()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = io.Copy(client, backend)
		_ = client.Close()
	}()
	go func() {
		defer wg.Done()
		hdr := make([]byte, 4)
		for {
			if _, err := io.ReadFull(client, hdr); err != nil {
				_ = backend.Close()
				return
			}
			n := int(hdr[0]) | int(hdr[1])<<8 | int(hdr[2])<<16
			seq := hdr[3]
			payload := make([]byte, n)
			if n > 0 {
				if _, err := io.ReadFull(client, payload); err != nil {
					_ = backend.Close()
					return
				}
			}
			if seq == 0 && n > 1 && payload[0] == 0x03 {
				q := string(payload[1:])
				p.mu.Lock()
				p.queries = append(p.queries, q)
				p.mu.Unlock()
			}
			if _, err := backend.Write(hdr); err != nil {
				return
			}
			if n > 0 {
				if _, err := backend.Write(payload); err != nil {
					return
				}
			}
		}
	}()
	wg.Wait()
}

func (p *exportWireSpyProxy) reset() {
	p.mu.Lock()
	p.queries = nil
	p.mu.Unlock()
}

func (p *exportWireSpyProxy) killQueries() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, q := range p.queries {
		trimmed := strings.TrimSpace(q)
		if strings.HasPrefix(strings.ToUpper(trimmed), "KILL ") {
			out = append(out, trimmed)
		}
	}
	return out
}

func activeExportProcessIDs(ctx context.Context, adminDB *sql.DB, marker string) ([]uint64, error) {
	rows, err := adminDB.QueryContext(ctx, "SHOW PROCESSLIST")
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	idIdx, infoIdx := -1, -1
	for i, c := range cols {
		switch strings.ToLower(c) {
		case "id":
			idIdx = i
		case "info":
			infoIdx = i
		}
	}
	vals := make([]sql.NullString, len(cols))
	ptrs := make([]any, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}

	var ids []uint64
	for rows.Next() {
		for i := range vals {
			vals[i] = sql.NullString{}
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		if infoIdx >= 0 && vals[infoIdx].Valid && strings.Contains(vals[infoIdx].String, marker) {
			if idIdx >= 0 && vals[idIdx].Valid {
				id, _ := strconv.ParseUint(vals[idIdx].String, 10, 64)
				ids = append(ids, id)
			}
		}
	}
	return ids, rows.Err()
}

// slowLabelExportProvider wraps a real UnitOfWorkProvider so that the export's
// GetLabelsForIssues call runs a slow server-side statement on the exact pinned
// export transaction before delegating, letting tests deterministically cancel
// an in-flight export query and inspect SHOW PROCESSLIST.
type slowLabelExportProvider struct {
	inner  uow.UnitOfWorkProvider
	marker string
}

func (p *slowLabelExportProvider) NewUOW(ctx context.Context) (uow.UnitOfWork, error) {
	uw, err := p.inner.NewUOW(ctx)
	if err != nil {
		return nil, err
	}
	return &slowLabelExportUOW{UnitOfWork: uw, marker: p.marker}, nil
}

func (p *slowLabelExportProvider) Close(ctx context.Context) error {
	return p.inner.Close(ctx)
}

type slowLabelExportUOW struct {
	uow.UnitOfWork
	marker string
}

func (u *slowLabelExportUOW) LabelUseCase() domain.LabelUseCase {
	return &slowLabelExportUseCase{
		LabelUseCase: u.UnitOfWork.LabelUseCase(),
		raw:          u.UnitOfWork.RawSQLUseCase(),
		marker:       u.marker,
	}
}

type slowLabelExportUseCase struct {
	domain.LabelUseCase
	raw    domain.RawSQLUseCase
	marker string
}

func (u *slowLabelExportUseCase) GetLabelsForIssues(ctx context.Context, issueIDs []string) (map[string][]string, error) {
	if _, err := u.raw.Query(ctx, fmt.Sprintf("SELECT /* %s */ SLEEP(15)", u.marker)); err != nil {
		return nil, err
	}
	return u.LabelUseCase.GetLabelsForIssues(ctx, issueIDs)
}

// TestExportCancelStopsServerStatement proves that when bd export is canceled
// (either because its stdout client disconnected before writing or because its
// context was cut at a limit/signal), the running SQL statement is explicitly
// canceled on the server (KILL QUERY) and leaves no statement running in
// SHOW PROCESSLIST.
func TestExportCancelStopsServerStatement(t *testing.T) {
	doltPort, adminDB := startLocalExportDoltServer(t)
	spy := startExportWireSpyProxy(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(doltPort)))

	bdBin := buildEmbeddedBD(t)
	prevResolve := proxy.ResolveExecutable
	proxy.ResolveExecutable = func() (string, error) { return bdBin, nil }
	t.Cleanup(func() { proxy.ResolveExecutable = prevResolve })

	t.Setenv("HOME", t.TempDir())

	proxyRoot := t.TempDir()
	t.Cleanup(func() { _ = proxy.Shutdown(proxyRoot) })

	const dbName = "beads_export_cancel_test"
	realProvider, err := uow.NewExternalDoltServerUOWProvider(
		context.Background(),
		proxyRoot,
		dbName,
		filepath.Join(t.TempDir(), "server.log"),
		configfile.ExternalDoltConfig{Host: "127.0.0.1", Port: spy.port()},
		"root",
		"",
		0,
		0,
		false,
		"",
		uow.WithReadOnly(),
		uow.WithProxiedServerMode(),
	)
	if err != nil {
		t.Fatalf("NewExternalDoltServerUOWProvider: %v", err)
	}
	t.Cleanup(func() { _ = realProvider.Close(context.Background()) })

	// Seed one issue so export reaches LoadExportRelations -> GetLabelsForIssues.
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	if _, err := adminDB.ExecContext(context.Background(),
		"INSERT INTO "+dbName+".issues (id, title, description, design, acceptance_criteria, notes, status, priority, issue_type, created_at, updated_at) VALUES ('exc-1', 'Cancel probe', '', '', '', '', 'open', 2, 'task', ?, ?)",
		now, now); err != nil {
		t.Fatalf("seed issue: %v", err)
	}

	t.Run("disconnected_stdout_client", func(t *testing.T) {
		saveAndResetExportFlags(t)
		spy.reset()

		pipeR, pipeW, err := os.Pipe()
		if err != nil {
			t.Fatalf("os.Pipe: %v", err)
		}
		origStdout := os.Stdout
		os.Stdout = pipeW
		t.Cleanup(func() {
			os.Stdout = origStdout
			_ = pipeW.Close()
			_ = pipeR.Close()
		})

		const marker = "bd_export_disconnect_probe"
		proxiedServerMode = true
		uowProvider = &slowLabelExportProvider{inner: realProvider, marker: marker}
		exportOutput = ""
		exportAll = true
		rootCtx = context.Background()

		errCh := make(chan error, 1)
		go func() {
			errCh <- runExport(exportCmd, nil)
		}()

		var active []uint64
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
			select {
			case earlyErr := <-errCh:
				t.Fatalf("runExport returned before client disconnect: %v", earlyErr)
			default:
			}
			active, err = activeExportProcessIDs(context.Background(), adminDB, marker)
			if err != nil {
				t.Fatalf("SHOW PROCESSLIST: %v", err)
			}
			if len(active) > 0 {
				break
			}
		}
		if len(active) == 0 {
			t.Fatalf("statement %q never appeared in SHOW PROCESSLIST", marker)
		}
		targetConnID := active[0]
		t.Logf("observed running export query on conn=%d; closing stdout reader", targetConnID)

		// Downstream client disconnects before any output byte is written.
		if err := pipeR.Close(); err != nil {
			t.Fatalf("close stdout reader: %v", err)
		}

		select {
		case runErr := <-errCh:
			if runErr == nil {
				t.Fatal("expected runExport to fail when stdout client disconnected")
			}
			t.Logf("runExport exited on stdout disconnect: %v", runErr)
		case <-time.After(3 * time.Second):
			// Clean up the stuck SLEEP so teardown stays fast.
			_, _ = adminDB.ExecContext(context.Background(), fmt.Sprintf("KILL QUERY %d", targetConnID))
			<-errCh
			t.Fatal("runExport did not stop within 3s after stdout client disconnected")
		}

		wantKill := fmt.Sprintf("KILL QUERY %d", targetConnID)
		kills := spy.killQueries()
		foundKill := false
		for _, k := range kills {
			if k == wantKill {
				foundKill = true
				break
			}
		}
		if !foundKill {
			t.Fatalf("expected %q to be sent on stdout disconnect, got kills=%v", wantKill, kills)
		}

		for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
			active, err = activeExportProcessIDs(context.Background(), adminDB, marker)
			if err != nil {
				t.Fatalf("SHOW PROCESSLIST: %v", err)
			}
			if len(active) == 0 {
				return
			}
		}
		t.Fatalf("statement %q still running on server after stdout disconnect: conns=%v", marker, active)
	})

	t.Run("context_canceled_at_limit", func(t *testing.T) {
		saveAndResetExportFlags(t)
		spy.reset()

		outPath := filepath.Join(t.TempDir(), "cut-at-limit.jsonl")
		const marker = "bd_export_limit_probe"
		runCtx, cancelRun := context.WithCancel(context.Background())
		defer cancelRun()

		proxiedServerMode = true
		uowProvider = &slowLabelExportProvider{inner: realProvider, marker: marker}
		exportOutput = outPath
		exportAll = true
		rootCtx = runCtx

		errCh := make(chan error, 1)
		go func() {
			errCh <- runExport(exportCmd, nil)
		}()

		var active []uint64
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
			select {
			case earlyErr := <-errCh:
				t.Fatalf("runExport returned before cancel: %v", earlyErr)
			default:
			}
			active, err = activeExportProcessIDs(context.Background(), adminDB, marker)
			if err != nil {
				t.Fatalf("SHOW PROCESSLIST: %v", err)
			}
			if len(active) > 0 {
				break
			}
		}
		if len(active) == 0 {
			t.Fatalf("statement %q never appeared in SHOW PROCESSLIST", marker)
		}
		targetConnID := active[0]
		t.Logf("observed running export query on conn=%d; canceling context", targetConnID)

		cancelRun()

		select {
		case runErr := <-errCh:
			if runErr == nil {
				t.Fatal("expected runExport to fail when context canceled")
			}
			t.Logf("runExport exited on context cancel: %v", runErr)
		case <-time.After(3 * time.Second):
			_, _ = adminDB.ExecContext(context.Background(), fmt.Sprintf("KILL QUERY %d", targetConnID))
			<-errCh
			t.Fatal("runExport did not stop within 3s after context cancel")
		}

		wantKill := fmt.Sprintf("KILL QUERY %d", targetConnID)
		kills := spy.killQueries()
		foundKill := false
		for _, k := range kills {
			if k == wantKill {
				foundKill = true
				break
			}
		}
		if !foundKill {
			t.Fatalf("expected %q to be sent on context cancel, got kills=%v", wantKill, kills)
		}

		if _, statErr := os.Stat(outPath); !os.IsNotExist(statErr) {
			t.Fatalf("canceled atomic export must not publish %s (stat err=%v)", outPath, statErr)
		}

		for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
			active, err = activeExportProcessIDs(context.Background(), adminDB, marker)
			if err != nil {
				t.Fatalf("SHOW PROCESSLIST: %v", err)
			}
			if len(active) == 0 {
				return
			}
		}
		t.Fatalf("statement %q still running on server after context cancel: conns=%v", marker, active)
	})
}
