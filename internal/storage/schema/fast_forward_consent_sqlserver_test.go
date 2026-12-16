package schema

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// Real-Dolt tests of the consent a schema-changing fast-forward needs, on the
// store every clone of this lineage holds (buildForkV73Store: main 73 by the
// fork's own numbering, clone-local chain at 29). They run against a
// throwaway `dolt sql-server` (startScratchDoltServer), over one pinned
// connection per clone, and open a clone the way the store that owns its
// server does: the remote-migrate gate with the fast-forward wired, then
// MigrateUp (internal/storage/dolt's initSchema).

// sqlFastForwardAdopter wires the fast-forward callbacks to the statements
// internal/storage/versioncontrolops issues for them (LocalAheadBehind,
// LocalIsStrictAncestorOf, WorkingSetClean, FastForwardAdopt). That package
// imports this one, so its functions cannot be called from here; the stores'
// own wiring is exercised in internal/storage/embeddeddolt.
func sqlFastForwardAdopter() *FastForwardAdopter {
	aheadBehind := func(ctx context.Context, db DBConn, ref string) (int, int, error) {
		var ahead, behind int
		//nolint:gosec // test-only; ref is a remote-tracking ref this test names.
		err := db.QueryRowContext(ctx, fmt.Sprintf(`
			SELECT
				(SELECT COUNT(*) FROM dolt_log WHERE commit_hash NOT IN
					(SELECT commit_hash FROM dolt_log AS OF '%s')) AS ahead,
				(SELECT COUNT(*) FROM dolt_log AS OF '%s' WHERE commit_hash NOT IN
					(SELECT commit_hash FROM dolt_log)) AS behind`, ref, ref)).Scan(&ahead, &behind)
		return ahead, behind, err
	}
	return &FastForwardAdopter{
		AheadBehind: aheadBehind,
		IsStrictAncestor: func(ctx context.Context, db DBConn, ref string) (bool, error) {
			ahead, behind, err := aheadBehind(ctx, db, ref)
			return ahead == 0 && behind >= 1, err
		},
		WorkingSetClean: func(ctx context.Context, db DBConn) (bool, error) {
			rows, err := db.QueryContext(ctx, "SELECT table_name FROM dolt_status")
			if err != nil {
				return false, err
			}
			defer rows.Close()
			clean := true
			for rows.Next() {
				var table string
				if err := rows.Scan(&table); err != nil {
					return false, err
				}
				if table == "wisps" || strings.HasPrefix(table, "wisp_") {
					continue
				}
				clean = false
			}
			return clean, rows.Err()
		},
		FastForward: func(ctx context.Context, db DBConn, ref string) error {
			_, err := db.ExecContext(ctx, "CALL DOLT_MERGE('--ff-only', ?)", ref)
			return err
		},
	}
}

// forkV73CloneState is what a refused open must leave exactly as it found it:
// both cursors row by row, HEAD, and the working set.
type forkV73CloneState struct {
	main, ignored []int
	head          string
	status        []string
}

func readForkV73CloneState(t *testing.T, ctx context.Context, db DBConn) forkV73CloneState {
	t.Helper()
	return forkV73CloneState{
		main:    cursorVersions(t, ctx, db, mainSource.cursorTable),
		ignored: cursorVersions(t, ctx, db, ignoredSource.cursorTable),
		head:    headHash(t, ctx, db),
		status:  doltStatusRows(t, ctx, db),
	}
}

func (s forkV73CloneState) String() string {
	return fmt.Sprintf("main %v\nignored %v\nHEAD %s\nstatus %v", s.main, s.ignored, s.head, s.status)
}

// forkV73Federation is one fork v73 store ("origin's" first clone) pushed to
// a file remote, and further clones of that remote, each with its own
// clone-local chain in the fork's numbering: synchronized clones at main 73
// and ignored 29 with clean working sets.
type forkV73Federation struct {
	t      *testing.T
	ctx    context.Context
	port   int
	remote string
	first  *sql.Conn
}

func newForkV73Federation(t *testing.T, ctx context.Context) *forkV73Federation {
	t.Helper()
	f := &forkV73Federation{t: t, ctx: ctx, port: startScratchDoltServer(t)}
	f.first = pinConn(t, ctx, openScratchDatabase(t, ctx, f.port, "firstclone"))
	buildForkV73Store(t, ctx, f.first)
	if _, err := f.first.ExecContext(ctx,
		"INSERT INTO issues (id, title, description, design, acceptance_criteria, notes, status, priority, issue_type) VALUES ('fx-1', 'written at v73', '', '', '', '', 'open', 2, 'task')"); err != nil {
		t.Fatalf("seed an issue: %v", err)
	}
	commitAll(t, ctx, f.first, "fixture: a bead written at v73")
	f.remote = "file://" + filepath.Join(t.TempDir(), "remote")
	f.exec(f.first, "CALL DOLT_REMOTE('add', 'origin', ?)", f.remote)
	f.exec(f.first, "CALL DOLT_PUSH('origin', 'main')")
	return f
}

func (f *forkV73Federation) exec(db DBConn, query string, args ...any) {
	f.t.Helper()
	if err := DrainCall(f.ctx, db, query, args...); err != nil {
		f.t.Fatalf("%s: %v", query, err)
	}
}

// clone makes a real clone of the remote on the same server and gives it the
// clone-local chain a v1.3.1 fork build leaves (the remote carries none of
// it). It must be taken while the remote is still at v73.
func (f *forkV73Federation) clone(name string) *sql.Conn {
	f.t.Helper()
	f.exec(f.first, "CALL DOLT_CLONE(?, ?)", f.remote, name)
	db, err := sql.Open("mysql", fmt.Sprintf("root@tcp(127.0.0.1:%d)/%s?parseTime=true&multiStatements=true", f.port, name))
	if err != nil {
		f.t.Fatalf("open clone %s: %v", name, err)
	}
	f.t.Cleanup(func() { _ = db.Close() })
	conn := pinConn(f.t, f.ctx, db)
	buildForkNumberedIgnoredChain(f.t, f.ctx, conn)
	requireVersions(f.t, name+" schema_migrations",
		cursorVersions(f.t, f.ctx, conn, mainSource.cursorTable), append(versionRange(1, 66), 70, 71, 72, 73))
	requireForkNumberedIgnoredChain(f.t, f.ctx, conn)
	if dirty, err := dirtyTables(f.ctx, conn, true); err != nil {
		f.t.Fatalf("dirtyTables on clone %s: %v", name, err)
	} else if len(dirty) != 0 {
		f.t.Fatalf("clone %s has committable tables dirty: %v", name, sortedDirtyTableNames(dirty))
	}
	return conn
}

// firstCloneMigratesAndPushes is the first mover: it runs the upgrade with
// consent and publishes it. The other clones then fetch, without merging.
func (f *forkV73Federation) firstCloneMigratesAndPushes(fetchers ...*sql.Conn) {
	f.t.Helper()
	SetLocalMigrateConsent(true)
	if _, err := MigrateUp(f.ctx, f.first); err != nil {
		f.t.Fatalf("MigrateUp on the first clone: %v", err)
	}
	requireVersions(f.t, "first clone schema_migrations after its migration",
		cursorVersions(f.t, f.ctx, f.first, mainSource.cursorTable), embeddedVersions(mainSource))
	f.exec(f.first, "CALL DOLT_PUSH('origin', 'main')")
	for _, conn := range fetchers {
		f.exec(conn, "CALL DOLT_FETCH('origin')")
		var remoteMax int
		if err := conn.QueryRowContext(f.ctx,
			"SELECT MAX(version) FROM schema_migrations AS OF 'remotes/origin/main'").Scan(&remoteMax); err != nil || remoteMax != LatestVersion() {
			f.t.Fatalf("fetched remote ref MAX(version) = %d, %v; want %d", remoteMax, err, LatestVersion())
		}
	}
}

// openLikeTheOwningStore is a writable open of a clone on a server this
// workspace owns: the gate with the fast-forward wired, then MigrateUp.
func openLikeTheOwningStore(ctx context.Context, conn *sql.Conn, adopt *FastForwardAdopter) error {
	if err := CheckRemoteMigrateGateForRemoteWithRemoteCheckAndAdopt(ctx, conn, "origin", nil, adopt); err != nil {
		return err
	}
	_, err := MigrateUp(ctx, conn)
	return err
}

func requireAdopted(t *testing.T, ctx context.Context, conn *sql.Conn, how string) {
	t.Helper()
	requireVersions(t, how+": schema_migrations",
		cursorVersions(t, ctx, conn, mainSource.cursorTable), embeddedVersions(mainSource))
	requireVersions(t, how+": ignored_schema_migrations",
		cursorVersions(t, ctx, conn, ignoredSource.cursorTable), embeddedVersions(ignoredSource))
	var behind int
	if err := conn.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM dolt_log AS OF 'remotes/origin/main' WHERE commit_hash NOT IN
			(SELECT commit_hash FROM dolt_log)`).Scan(&behind); err != nil || behind != 0 {
		t.Fatalf("%s: clone is %d commits behind the remote, %v; want the remote's history adopted", how, behind, err)
	}
	var kept int
	if err := conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM issues WHERE id = 'fx-1'").Scan(&kept); err != nil || kept != 1 {
		t.Fatalf("%s: the bead written at v73 = %d, %v; want it kept", how, kept, err)
	}
}

// TestForkV73FetchedMigratedRemoteAsksBeforeFastForwardOnSQLServer is the
// sequence the review of the v1.4.0 upmerge found: two synchronized clones at
// main 73 and ignored 29; one migrates and pushes; the other fetches without
// merging and then runs an ordinary command with no consent given. The
// fetched clone used to be fast-forwarded to 78 and its clone-local chain
// moved to 34 by that command, locking out every bd built for schema 73. It
// must be refused with nothing written, and adopt only once consent is given.
func TestForkV73FetchedMigratedRemoteAsksBeforeFastForwardOnSQLServer(t *testing.T) {
	ctx := context.Background()
	t.Setenv(SmartGateEnv, "1")
	fed := newForkV73Federation(t, ctx)
	asked := fed.clone("askedclone")
	scripted := fed.clone("scriptedclone")
	fed.firstCloneMigratesAndPushes(asked, scripted)

	resetConsentState(t)
	before := readForkV73CloneState(t, ctx, asked)

	err := openLikeTheOwningStore(ctx, asked, sqlFastForwardAdopter())
	after := readForkV73CloneState(t, ctx, asked)
	if after.String() != before.String() {
		t.Errorf("an open with no consent wrote to the clone:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	// The rule a bd built for schema 73 opens the store by: the recorded
	// MAX(version) is not above the 73 it knows.
	if max := after.main[len(after.main)-1]; max != 73 {
		t.Errorf("MAX(schema_migrations.version) = %d after an open with no consent, want 73: a bd built for schema 73 no longer opens this store", max)
	}
	var consentErr *MigrateConsentError
	if !errors.As(err, &consentErr) {
		t.Fatalf("open with no consent = %T (%v), want *MigrateConsentError", err, err)
	}
	if consentErr.CurrentVersion != 73 || consentErr.LatestVersion != LatestVersion() || consentErr.Pending != 12 {
		t.Errorf("refusal = v%d -> v%d, %d pending; want v73 -> v%d, 12 pending (67-78)",
			consentErr.CurrentVersion, consentErr.LatestVersion, consentErr.Pending, LatestVersion())
	}
	if !strings.Contains(consentErr.Error(), "bd migrate schema") {
		t.Errorf("refusal does not name the command to run: %q", consentErr.Error())
	}

	// `bd migrate schema` records the consent, and the same open then adopts
	// the remote's migrated schema and moves the clone-local chain.
	SetLocalMigrateConsent(true)
	if err := openLikeTheOwningStore(ctx, asked, sqlFastForwardAdopter()); err != nil {
		t.Fatalf("open with the consent bd migrate schema records = %v, want the remote adopted", err)
	}
	requireAdopted(t, ctx, asked, "bd migrate schema")

	// The scripted form of the same consent.
	resetConsentState(t)
	t.Setenv(AllowMigrateEnv, "1")
	if err := openLikeTheOwningStore(ctx, scripted, sqlFastForwardAdopter()); err != nil {
		t.Fatalf("open with %s=1 = %v, want the remote adopted", AllowMigrateEnv, err)
	}
	requireAdopted(t, ctx, scripted, AllowMigrateEnv+"=1")
}

// TestForkV73MigrateConsentCountsWhatThePassApplies: on a fork v73 store the
// upgrade applies twelve main migrations (67-78: the reconcile takes rows
// 70-73 back out first), not the five a count from MAX(version) gives. The
// consent refusal, the working-set warning built from it and the remote gate
// must all tell the operator the same number.
func TestForkV73MigrateConsentCountsWhatThePassApplies(t *testing.T) {
	ctx := context.Background()
	port := startScratchDoltServer(t)
	conn := pinConn(t, ctx, openScratchDatabase(t, ctx, port, "forkv73"))
	buildForkV73Store(t, ctx, conn)
	resetConsentState(t)

	pending, err := PendingVersions(ctx, conn)
	if err != nil {
		t.Fatalf("PendingVersions: %v", err)
	}
	requireVersions(t, "what the pass will apply", pending, versionRange(67, 78))

	before := readForkV73CloneState(t, ctx, conn)
	_, err = MigrateUp(ctx, conn)
	var consentErr *MigrateConsentError
	if !errors.As(err, &consentErr) {
		t.Fatalf("MigrateUp with no consent = %T (%v), want *MigrateConsentError", err, err)
	}
	if consentErr.Pending != len(pending) {
		t.Errorf("consent refusal counts %d pending migration(s), want %d", consentErr.Pending, len(pending))
	}
	for name, text := range map[string]string{
		"refusal":             consentErr.Error(),
		"working-set warning": consentErr.WorkingSetWarning(),
	} {
		if want := "(12 pending migration(s))"; !strings.Contains(text, want) {
			t.Errorf("%s does not say %q:\n%s", name, want, text)
		}
	}
	if after := readForkV73CloneState(t, ctx, conn); after.String() != before.String() {
		t.Errorf("the refused pass wrote to the store:\nbefore:\n%s\nafter:\n%s", before, after)
	}

	// The remote gate's own report, on the same store once it has a remote
	// (the blunt stop: the smart router is off, so nothing is resolved).
	t.Setenv(SmartGateEnv, "0")
	remote := "file://" + filepath.Join(t.TempDir(), "remote")
	if err := DrainCall(ctx, conn, "CALL DOLT_REMOTE('add', 'origin', ?)", remote); err != nil {
		t.Fatalf("add remote: %v", err)
	}
	var gateErr *RemoteMigrateGateError
	if err := CheckRemoteMigrateGate(ctx, conn); !errors.As(err, &gateErr) {
		t.Fatalf("remote gate = %T (%v), want *RemoteMigrateGateError", err, err)
	}
	if gateErr.Pending != len(pending) {
		t.Errorf("remote gate counts %d pending migration(s), want %d", gateErr.Pending, len(pending))
	}
}

// TestForkV73RefusedCursorStillGetsTheConsentRefusal: a fork v73 store whose
// cursor the reconcile would refuse (a fork table its rows 70-73 record is
// gone) has no projection to count from. With no consent it must still get
// the consent refusal, with nothing written, as it did before the count
// became fork-aware: `bd dolt commit` continues past that refusal and not
// past any other. The diagnosis belongs to the consented pass, which refuses
// before any write (TestForkReconcile_ForkV73MissingMainEffectOnSQLServer).
func TestForkV73RefusedCursorStillGetsTheConsentRefusal(t *testing.T) {
	ctx := context.Background()
	port := startScratchDoltServer(t)
	conn := pinConn(t, ctx, openScratchDatabase(t, ctx, port, "forkv73_refused_cursor"))
	buildForkV73Store(t, ctx, conn)
	if _, err := conn.ExecContext(ctx, "DROP TABLE attachments"); err != nil {
		t.Fatal(err)
	}
	commitAll(t, ctx, conn, "fixture: the fork's attachments table lost")
	if _, err := PendingVersions(ctx, conn); !errors.Is(err, errRefusedRewrite) {
		t.Fatalf("PendingVersions = %v; want the fixture to be a cursor the reconcile refuses", err)
	}

	resetConsentState(t)
	before := readForkV73CloneState(t, ctx, conn)
	_, err := MigrateUp(ctx, conn)
	var consentErr *MigrateConsentError
	if !errors.As(err, &consentErr) {
		t.Fatalf("MigrateUp with no consent = %T (%v), want *MigrateConsentError", err, err)
	}
	// Counted from the cursor: 74-78.
	if consentErr.CurrentVersion != 73 || consentErr.Pending != LatestVersion()-73 {
		t.Errorf("refusal = v%d, %d pending; want v73, %d pending", consentErr.CurrentVersion, consentErr.Pending, LatestVersion()-73)
	}
	if after := readForkV73CloneState(t, ctx, conn); after.String() != before.String() {
		t.Errorf("the refused pass wrote to the store:\nbefore:\n%s\nafter:\n%s", before, after)
	}
}
