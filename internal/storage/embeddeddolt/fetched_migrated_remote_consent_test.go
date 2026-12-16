//go:build cgo

package embeddeddolt_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steveyegge/beads/internal/storage/embeddeddolt"
	"github.com/steveyegge/beads/internal/storage/schema"
)

// A clone at the fork's schema 73 whose fetched remote is already migrated.
//
// The smart remote-migrate gate can adopt such a remote without loss: the
// clone is a strict ancestor of it with a clean working set, so a
// fast-forward lands it on the migrated schema. That fast-forward is also
// this clone's one-way move from 73 to 78: every bd built for schema 73
// refuses the store afterwards. The v1.4.0 upmerge made it reachable across
// the fork's renumbered rows 70-73, and a plain `bd list` then moved a store
// nobody had asked to move. These tests pin the rule for every way the
// embedded store is opened: only a pull, `bd migrate schema` or the consent
// variable may run the fast-forward; anything else is refused with nothing
// written.

const fetchedRemoteDatabase = "forkdb"

// fetchedRemoteState is everything a refused open must leave as it found it.
type fetchedRemoteState struct {
	main, ignored string
	head          string
	status        string
}

func (s fetchedRemoteState) String() string {
	return fmt.Sprintf("schema_migrations %s\nignored_schema_migrations %s\nHEAD %s\ndolt_status [%s]", s.main, s.ignored, s.head, s.status)
}

func withEmbeddedSQL(t *testing.T, ctx context.Context, beadsDir string, fn func(conn *sql.Conn)) {
	t.Helper()
	db, cleanup, err := embeddeddolt.OpenSQL(ctx, filepath.Join(beadsDir, "embeddeddolt"), fetchedRemoteDatabase, "main")
	if err != nil {
		t.Fatalf("OpenSQL %s: %v", beadsDir, err)
	}
	defer func() { _ = cleanup() }()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatalf("pin connection: %v", err)
	}
	defer conn.Close()
	fn(conn)
}

func queryStrings(t *testing.T, ctx context.Context, conn *sql.Conn, query string) string {
	t.Helper()
	rows, err := conn.QueryContext(ctx, query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return strings.Join(out, " ")
}

func readFetchedRemoteState(t *testing.T, ctx context.Context, beadsDir string) fetchedRemoteState {
	t.Helper()
	var s fetchedRemoteState
	withEmbeddedSQL(t, ctx, beadsDir, func(conn *sql.Conn) {
		s.main = queryStrings(t, ctx, conn, "SELECT CAST(version AS CHAR) FROM schema_migrations ORDER BY version")
		s.ignored = queryStrings(t, ctx, conn, "SELECT CAST(version AS CHAR) FROM ignored_schema_migrations ORDER BY version")
		s.head = queryStrings(t, ctx, conn, "SELECT HASHOF('HEAD')")
		s.status = queryStrings(t, ctx, conn, "SELECT CONCAT(table_name, ':', status) FROM dolt_status ORDER BY table_name")
	})
	return s
}

// buildEmbeddedForkV73Store builds, under beadsDir, the database a v1.3.1
// fork build leaves: main 1-66 plus the fork's four files recorded as 70-73,
// the clone-local chain in the fork's numbering through 29, and the
// clone-local tables outside every commit, as on a real clone. It differs
// from openForkV73Fixture in that last point alone, which matters here: a
// fast-forward replaces the committed tables and must leave the clone-local
// ones where they are.
func buildEmbeddedForkV73Store(t *testing.T, ctx context.Context, beadsDir string) {
	t.Helper()
	// The ignore patterns of a real store, read from one this build creates.
	// `events` is left for the migration that moves that table onto the
	// ignored plane (main 0062) to register itself.
	latestDir := filepath.Join(t.TempDir(), ".beads")
	latest, err := embeddeddolt.Open(ctx, latestDir, fetchedRemoteDatabase, "main")
	if err != nil {
		t.Fatalf("Open (a store at latest, for its ignore patterns): %v", err)
	}
	if err := latest.Close(); err != nil {
		t.Fatalf("close the store at latest: %v", err)
	}
	var patterns []string
	withEmbeddedSQL(t, ctx, latestDir, func(conn *sql.Conn) {
		patterns = strings.Fields(queryStrings(t, ctx, conn, "SELECT pattern FROM dolt_ignore WHERE ignored = true ORDER BY pattern"))
	})
	if len(patterns) == 0 {
		t.Fatal("a store at latest has no dolt_ignore patterns to copy")
	}

	dataDir := filepath.Join(beadsDir, "embeddeddolt")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	adminDB, adminCleanup, err := embeddeddolt.OpenSQL(ctx, dataDir, "", "")
	if err != nil {
		t.Fatalf("OpenSQL (admin): %v", err)
	}
	if _, err := adminDB.ExecContext(ctx, "CREATE DATABASE IF NOT EXISTS `"+fetchedRemoteDatabase+"`"); err != nil {
		t.Fatalf("create database: %v", err)
	}
	if err := adminCleanup(); err != nil {
		t.Fatalf("close admin connection: %v", err)
	}

	withEmbeddedSQL(t, ctx, beadsDir, func(conn *sql.Conn) {
		f := v14Fixture{conn: conn}
		f.exec = func(query string, args ...any) {
			t.Helper()
			if _, err := conn.ExecContext(ctx, query, args...); err != nil {
				t.Fatalf("exec %.80q: %v", query, err)
			}
		}
		f.execFile = func(rel string) []byte {
			t.Helper()
			data, err := os.ReadFile(filepath.Join(migrationsDir, rel))
			if err != nil {
				t.Fatalf("read %s: %v", rel, err)
			}
			if _, err := conn.ExecContext(ctx, string(data)); err != nil {
				t.Fatalf("apply %s: %v", rel, err)
			}
			return data
		}
		for _, pattern := range patterns {
			if pattern == "events" {
				continue
			}
			f.exec("INSERT IGNORE INTO dolt_ignore VALUES (?, true)", pattern)
		}
		if _, err := schema.MigrateUpTo(ctx, conn, 66); err != nil {
			t.Fatalf("MigrateUpTo(66): %v", err)
		}
		for _, v := range []int{70, 71, 72, 73} {
			data := f.execFile(v14ForkMainRows[v])
			sum := sha256.Sum256(data)
			f.exec("INSERT INTO schema_migrations (version, content_hash) VALUES (?, ?)", v, hex.EncodeToString(sum[:]))
		}
		commitV14Fixture(t, ctx, f, "fixture: the fork's v73 main chain")
		applyForkIgnoredChain(t, ctx, f, 29)
		commitV14Fixture(t, ctx, f, "fixture: what the clone-local chain did to committed tables")
		f.exec(`INSERT INTO issues (id, title, description, design, acceptance_criteria, notes, status, priority, issue_type)
			VALUES ('fx-1', 'written at v73', '', '', '', '', 'open', 2, 'task')`)
		commitV14Fixture(t, ctx, f, "fixture: a bead written at v73")

		// The fixture is what it claims: both cursors where the fork build
		// left them, nothing uncommitted, and the clone-local cursor in no
		// commit.
		assertScalar(t, ctx, conn, "SELECT COALESCE(MAX(version),0) FROM schema_migrations", 73)
		assertScalar(t, ctx, conn, "SELECT COUNT(*) FROM schema_migrations WHERE version BETWEEN 67 AND 69", 0)
		assertScalar(t, ctx, conn, "SELECT COALESCE(MAX(version),0) FROM ignored_schema_migrations", 29)
		assertScalar(t, ctx, conn, "SELECT COUNT(*) FROM dolt_status", 0)
		if tracked := queryStrings(t, ctx, conn, "SHOW TABLES AS OF 'HEAD' LIKE 'ignored_schema_migrations'"); tracked != "" {
			t.Fatalf("the clone-local cursor table is committed at HEAD (%q); a real clone keeps it outside every commit", tracked)
		}
	})
}

// buildFetchedMigratedRemoteClone returns the .beads directory of a fork v73
// clone (main 73, ignored 29, clean working set) whose fetched remote ref is
// at this build's latest. It is built the way the state arises: two
// synchronized clones of one remote; the first migrates with consent and
// pushes; the second fetches and does not merge.
func buildFetchedMigratedRemoteClone(t *testing.T, ctx context.Context) string {
	t.Helper()
	root := t.TempDir()
	first := filepath.Join(root, "first", ".beads")
	second := filepath.Join(root, "second", ".beads")
	buildEmbeddedForkV73Store(t, ctx, first)
	remote := "file://" + filepath.Join(root, "remote")
	withEmbeddedSQL(t, ctx, first, func(conn *sql.Conn) {
		mustExecConn(t, ctx, conn, "CALL DOLT_REMOTE('add', 'origin', ?)", remote)
		mustExecConn(t, ctx, conn, "CALL DOLT_PUSH('origin', 'main')")
	})
	// The second clone: the same history, the same remote, its own
	// clone-local tables.
	copyBeadsDir(t, first, second)

	withEmbeddedSQL(t, ctx, first, func(conn *sql.Conn) {
		schema.SetLocalMigrateConsent(true)
		if _, err := schema.MigrateUp(ctx, conn); err != nil {
			t.Fatalf("MigrateUp on the first clone: %v", err)
		}
		assertScalar(t, ctx, conn, "SELECT COALESCE(MAX(version),0) FROM schema_migrations", schema.LatestVersion())
		mustExecConn(t, ctx, conn, "CALL DOLT_PUSH('origin', 'main')")
	})
	withEmbeddedSQL(t, ctx, second, func(conn *sql.Conn) {
		mustExecConn(t, ctx, conn, "CALL DOLT_FETCH('origin')")
		assertScalar(t, ctx, conn, "SELECT MAX(version) FROM schema_migrations AS OF 'remotes/origin/main'", schema.LatestVersion())
		assertScalar(t, ctx, conn, "SELECT COALESCE(MAX(version),0) FROM schema_migrations", 73)
		assertScalar(t, ctx, conn, "SELECT COALESCE(MAX(version),0) FROM ignored_schema_migrations", 29)
		assertScalar(t, ctx, conn, "SELECT COUNT(*) FROM dolt_status", 0)
	})
	return second
}

func copyBeadsDir(t *testing.T, from, to string) {
	t.Helper()
	if err := os.MkdirAll(to, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", to, err)
	}
	if err := os.CopyFS(to, os.DirFS(from)); err != nil {
		t.Fatalf("copy %s to %s: %v", from, to, err)
	}
}

type embeddedOpener func(context.Context, string, string, string) (*embeddeddolt.EmbeddedDoltStore, error)

// TestEmbeddedFetchedMigratedRemoteAsksBeforeFastForward opens the fetched
// clone under each intent the embedded store has.
func TestEmbeddedFetchedMigratedRemoteAsksBeforeFastForward(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt tests")
	}
	ctx := t.Context()
	t.Setenv(schema.SmartGateEnv, "1")
	fetched := buildFetchedMigratedRemoteClone(t, ctx)

	// Every case opens its own copy of the fetched clone.
	fresh := func(t *testing.T) string {
		t.Helper()
		dir := filepath.Join(t.TempDir(), ".beads")
		copyBeadsDir(t, fetched, dir)
		return dir
	}
	noConsent := func(t *testing.T) {
		t.Helper()
		schema.SetLocalMigrateConsent(false)
		schema.SetForceAllowRemoteMigrate(false)
		t.Cleanup(func() { schema.SetLocalMigrateConsent(true) })
		t.Setenv(schema.AllowMigrateEnv, "")
		t.Setenv(schema.AllowRemoteMigrateEnv, "")
	}
	requireUntouched := func(t *testing.T, dir string, before fetchedRemoteState) {
		t.Helper()
		after := readFetchedRemoteState(t, ctx, dir)
		if after != before {
			t.Errorf("the open wrote to a clone nobody consented to move:\nbefore:\n%s\nafter:\n%s", before, after)
		}
		// The rule a bd built for schema 73 opens the store by.
		if max, err := schemaVersion(ctx, filepath.Join(dir, "embeddeddolt"), fetchedRemoteDatabase); err != nil || max != 73 {
			t.Errorf("MAX(schema_migrations.version) = %d, %v; want 73: a bd built for schema 73 no longer opens this store", max, err)
		}
	}
	requireAdopted := func(t *testing.T, dir string) {
		t.Helper()
		withEmbeddedSQL(t, ctx, dir, func(conn *sql.Conn) {
			assertScalar(t, ctx, conn, "SELECT COALESCE(MAX(version),0) FROM schema_migrations", schema.LatestVersion())
			assertScalar(t, ctx, conn, "SELECT COUNT(*) FROM schema_migrations", schema.LatestVersion())
			assertScalar(t, ctx, conn, "SELECT COALESCE(MAX(version),0) FROM ignored_schema_migrations", schema.LatestIgnoredVersion())
			assertScalar(t, ctx, conn, `SELECT COUNT(*) FROM dolt_log AS OF 'remotes/origin/main' WHERE commit_hash NOT IN (SELECT commit_hash FROM dolt_log)`, 0)
			assertScalar(t, ctx, conn, "SELECT COUNT(*) FROM issues WHERE id = 'fx-1' AND title = 'written at v73'", 1)
			assertColumn(t, ctx, v14Fixture{conn: conn}, "wisps", "current_revision", 1)
		})
	}

	// A command that is neither a pull nor a migrate, with no consent given:
	// refused, with the refusal that names `bd migrate schema`, and nothing
	// written.
	for _, tc := range []struct {
		name string
		open embeddedOpener
	}{
		{"a read-only command (bd list, bd show) is refused and writes nothing", embeddeddolt.OpenForReadOnlyCommand},
		{"an ordinary write (bd create) is refused and writes nothing", embeddeddolt.Open},
	} {
		t.Run(tc.name, func(t *testing.T) {
			noConsent(t)
			dir := fresh(t)
			before := readFetchedRemoteState(t, ctx, dir)
			store, err := tc.open(ctx, dir, fetchedRemoteDatabase, "main")
			if err == nil {
				_ = store.Close()
			}
			requireUntouched(t, dir, before)
			var consentErr *schema.MigrateConsentError
			if !errors.As(err, &consentErr) {
				t.Fatalf("open = %T (%v), want *schema.MigrateConsentError", err, err)
			}
			if consentErr.CurrentVersion != 73 || consentErr.LatestVersion != schema.LatestVersion() || consentErr.Pending != 12 {
				t.Errorf("refusal = v%d -> v%d, %d pending; want v73 -> v%d, 12 pending",
					consentErr.CurrentVersion, consentErr.LatestVersion, consentErr.Pending, schema.LatestVersion())
			}
			if !strings.Contains(consentErr.UserMessage(), "bd migrate schema") {
				t.Errorf("refusal does not name the command to run:\n%s", consentErr.UserMessage())
			}
		})
	}

	// bd dolt commit and bd vc commit keep their documented exception: they
	// commit the working set at the current schema and migrate nothing.
	t.Run("a working-set commit (bd dolt commit) opens at schema 73 and writes nothing", func(t *testing.T) {
		noConsent(t)
		dir := fresh(t)
		before := readFetchedRemoteState(t, ctx, dir)
		var store *embeddeddolt.EmbeddedDoltStore
		var err error
		warning := captureStderr(t, func() {
			store, err = embeddeddolt.OpenForWorkingSetReconcile(ctx, dir, fetchedRemoteDatabase, "main")
		})
		if err != nil {
			requireUntouched(t, dir, before)
			t.Fatalf("OpenForWorkingSetReconcile = %v, want it to warn and continue on schema 73", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		requireUntouched(t, dir, before)
		if want := "continuing on schema v73 without"; !strings.Contains(warning, want) {
			t.Errorf("warning is missing %q; got:\n%s", want, warning)
		}
	})

	// The commands that do adopt the remote's migrated schema.
	t.Run("a pull (bd dolt pull) adopts the migrated remote with no other consent", func(t *testing.T) {
		noConsent(t)
		dir := fresh(t)
		store, err := embeddeddolt.OpenForRemoteSync(ctx, dir, fetchedRemoteDatabase, "main")
		if err != nil {
			t.Fatalf("OpenForRemoteSync = %v, want the remote's migrated schema adopted", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		requireAdopted(t, dir)
	})
	t.Run("bd migrate schema adopts the migrated remote", func(t *testing.T) {
		noConsent(t)
		schema.SetLocalMigrateConsent(true) // what the root command records for `bd migrate schema`
		dir := fresh(t)
		store, err := embeddeddolt.Open(ctx, dir, fetchedRemoteDatabase, "main")
		if err != nil {
			t.Fatalf("Open with the consent bd migrate schema records = %v, want the remote adopted", err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		requireAdopted(t, dir)
	})
	t.Run("BD_ALLOW_MIGRATE=1 lets a read-only command adopt the migrated remote", func(t *testing.T) {
		noConsent(t)
		t.Setenv(schema.AllowMigrateEnv, "1")
		dir := fresh(t)
		store, err := embeddeddolt.OpenForReadOnlyCommand(ctx, dir, fetchedRemoteDatabase, "main")
		if err != nil {
			t.Fatalf("OpenForReadOnlyCommand with %s=1 = %v, want the remote adopted", schema.AllowMigrateEnv, err)
		}
		if err := store.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		requireAdopted(t, dir)
	})
}
