package uow

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/steveyegge/beads/internal/storage/dbproxy/proxy"
	"github.com/steveyegge/beads/internal/testutil"
)

// mysqlQuerySpyProxy transparently forwards MySQL wire traffic to a throwaway
// dolt sql-server while recording client COM_QUERY statements (including
// KILL QUERY <id>).
type mysqlQuerySpyProxy struct {
	targetAddr string
	ln         net.Listener

	mu      sync.Mutex
	queries []string

	wg sync.WaitGroup
}

func startMySQLQuerySpyProxy(t *testing.T, targetAddr string) *mysqlQuerySpyProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	p := &mysqlQuerySpyProxy{
		targetAddr: targetAddr,
		ln:         ln,
	}
	p.wg.Add(1)
	go p.acceptLoop()

	t.Cleanup(func() {
		_ = ln.Close()
		p.wg.Wait()
	})
	return p
}

func (p *mysqlQuerySpyProxy) port() int {
	return p.ln.Addr().(*net.TCPAddr).Port
}

func (p *mysqlQuerySpyProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.wg.Add(1)
		go func(c net.Conn) {
			defer p.wg.Done()
			p.handleConn(c)
		}(client)
	}
}

func (p *mysqlQuerySpyProxy) handleConn(client net.Conn) {
	defer func() { _ = client.Close() }()
	backend, err := net.DialTimeout("tcp", p.targetAddr, 5*time.Second)
	if err != nil {
		return
	}
	defer func() { _ = backend.Close() }()

	var connWG sync.WaitGroup
	connWG.Add(2)

	// backend -> client (raw pass-through)
	go func() {
		defer connWG.Done()
		_, _ = io.Copy(client, backend)
		_ = client.Close()
	}()

	// client -> backend (frame-aware COM_QUERY spy, exact byte pass-through)
	go func() {
		defer connWG.Done()
		header := make([]byte, 4)
		for {
			if _, err := io.ReadFull(client, header); err != nil {
				_ = backend.Close()
				return
			}
			payloadLen := int(header[0]) | int(header[1])<<8 | int(header[2])<<16
			seq := header[3]
			payload := make([]byte, payloadLen)
			if payloadLen > 0 {
				if _, err := io.ReadFull(client, payload); err != nil {
					_ = backend.Close()
					return
				}
			}
			// Command phase packets start at sequence 0; 0x03 is COM_QUERY.
			if seq == 0 && payloadLen > 1 && payload[0] == 0x03 {
				q := string(payload[1:])
				p.mu.Lock()
				p.queries = append(p.queries, q)
				p.mu.Unlock()
			}
			if _, err := backend.Write(header); err != nil {
				return
			}
			if payloadLen > 0 {
				if _, err := backend.Write(payload); err != nil {
					return
				}
			}
		}
	}()

	connWG.Wait()
}

func (p *mysqlQuerySpyProxy) reset() {
	p.mu.Lock()
	p.queries = nil
	p.mu.Unlock()
}

func (p *mysqlQuerySpyProxy) killQueries() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []string
	for _, q := range p.queries {
		if strings.HasPrefix(strings.ToUpper(strings.TrimSpace(q)), "KILL ") {
			out = append(out, strings.TrimSpace(q))
		}
	}
	return out
}

func startThrowawayDoltForCancelTest(t *testing.T) (int, *sql.DB) {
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

	port, err := proxy.PickFreePort()
	require.NoError(t, err)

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
		conn, dialErr := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			break
		}
	}

	dsn := fmt.Sprintf("root@tcp(%s)/?parseTime=true&multiStatements=false", addr)
	adminDB, err := sql.Open("mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = adminDB.Close() })

	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if err := adminDB.PingContext(context.Background()); err == nil {
			break
		}
	}
	require.NoError(t, adminDB.PingContext(context.Background()))

	return port, adminDB
}

type processEntry struct {
	id   uint64
	info string
}

func activeProcessesMatching(ctx context.Context, adminDB *sql.DB, marker string) ([]processEntry, error) {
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

	var out []processEntry
	for rows.Next() {
		for i := range vals {
			vals[i] = sql.NullString{}
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		if infoIdx >= 0 && vals[infoIdx].Valid && strings.Contains(vals[infoIdx].String, marker) {
			var id uint64
			if idIdx >= 0 && vals[idIdx].Valid {
				id, _ = strconv.ParseUint(vals[idIdx].String, 10, 64)
			}
			out = append(out, processEntry{id: id, info: vals[infoIdx].String})
		}
	}
	return out, rows.Err()
}

func TestRunTxReadCancelIssuesKillQueryAndStopsServerStatement(t *testing.T) {
	doltPort, adminDB := startThrowawayDoltForCancelTest(t)
	spy := startMySQLQuerySpyProxy(t, net.JoinHostPort("127.0.0.1", strconv.Itoa(doltPort)))

	const dbName = "beads_uow_cancel_test"
	provider, err := openAndInitSchema(
		context.Background(),
		proxy.Endpoint{Host: "127.0.0.1", Port: spy.port()},
		dbName,
		"root",
		"",
		"",
		false,
		"",
		providerOptions{readOnly: true},
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = provider.Close(context.Background()) })

	// Seed a small table for the CPU-bound cross-join probe.
	_, err = adminDB.ExecContext(context.Background(), "CREATE TABLE IF NOT EXISTS "+dbName+".cancel_nums (n INT PRIMARY KEY)")
	require.NoError(t, err)
	var insertSQL strings.Builder
	insertSQL.WriteString("INSERT IGNORE INTO " + dbName + ".cancel_nums (n) VALUES ")
	for i := range 400 {
		if i > 0 {
			insertSQL.WriteByte(',')
		}
		fmt.Fprintf(&insertSQL, "(%d)", i)
	}
	_, err = adminDB.ExecContext(context.Background(), insertSQL.String())
	require.NoError(t, err)

	for _, tc := range []struct {
		name   string
		marker string
		query  string
	}{
		{
			name:   "sleep_statement",
			marker: "uow_cancel_sleep",
			query:  "SELECT /* uow_cancel_sleep */ SLEEP(15)",
		},
		{
			name:   "cpu_cross_join",
			marker: "uow_cancel_cpu",
			query:  "SELECT /* uow_cancel_cpu */ COUNT(*) FROM cancel_nums a JOIN cancel_nums b JOIN cancel_nums c WHERE SHA2(CONCAT(a.n, '-', b.n, '-', c.n), 256) = 'never'",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy.reset()
			runCtx, cancelRun := context.WithCancel(context.Background())
			defer cancelRun()

			errCh := make(chan error, 1)
			go func() {
				_, runErr := RunTxRead(runCtx, provider, func(ctx context.Context, uw UnitOfWork) (struct{}, error) {
					_, qErr := uw.RawSQLUseCase().Query(ctx, tc.query)
					return struct{}{}, qErr
				})
				errCh <- runErr
			}()

			var running []processEntry
			for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(25 * time.Millisecond) {
				select {
				case earlyErr := <-errCh:
					t.Fatalf("query ended before cancel: %v", earlyErr)
				default:
				}
				running, err = activeProcessesMatching(context.Background(), adminDB, tc.marker)
				require.NoError(t, err)
				if len(running) > 0 {
					break
				}
			}
			require.NotEmpty(t, running, "statement %q never appeared in SHOW PROCESSLIST", tc.marker)
			targetConnID := running[0].id
			require.NotZero(t, targetConnID, "SHOW PROCESSLIST returned zero connection ID")
			t.Logf("observed active statement on server conn=%d", targetConnID)

			cancelRun()

			select {
			case runErr := <-errCh:
				require.Error(t, runErr)
			case <-time.After(5 * time.Second):
				t.Fatal("RunTxRead did not return promptly after context cancellation")
			}

			kills := spy.killQueries()
			wantKill := fmt.Sprintf("KILL QUERY %d", targetConnID)
			require.Contains(t, kills, wantKill,
				"canceling RunTxRead must explicitly send %q to stop server-side execution", wantKill)

			// Verify no matching statement remains active on the server.
			clearDeadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(clearDeadline) {
				running, err = activeProcessesMatching(context.Background(), adminDB, tc.marker)
				require.NoError(t, err)
				if len(running) == 0 {
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
			require.Empty(t, running, "statement %q still running on server after cancellation: %+v", tc.marker, running)
		})
	}

	t.Run("normal_completion_sends_no_kill", func(t *testing.T) {
		spy.reset()
		_, err := RunTxRead(context.Background(), provider, func(ctx context.Context, uw UnitOfWork) (struct{}, error) {
			_, qErr := uw.RawSQLUseCase().Query(ctx, "SELECT 1")
			return struct{}{}, qErr
		})
		require.NoError(t, err)
		require.Empty(t, spy.killQueries(), "normal read completion must not issue KILL QUERY")
	})
}
