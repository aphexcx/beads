//go:build cgo

package main

import (
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steveyegge/beads/internal/storage/schema"
)

// TestEmbeddedRefusedMigrateLeavesLocalVersion: a refused migrate leaves the
// store as it found it, and must leave .beads/.local_version as it found it
// too. The file names the bd version this workspace last ran, and it is the
// one-shot signal of an upgrade that still has to be finished: rewritten by a
// command that then refuses, it names a version whose schema the store never
// reached, and the next command no longer sees the upgrade.
func TestEmbeddedRefusedMigrateLeavesLocalVersion(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt integration tests")
	}
	t.Parallel()

	bd := buildEmbeddedBD(t)
	dir, beadsDir, _ := bdInit(t, bd, "--prefix", "rmv")
	bdCreate(t, bd, dir, "Committed issue")

	// Pending migrations whose SQL alters issues, and an uncommitted change in
	// issues: the shape the dirty-table guard refuses (#4566). Only the cursor
	// rows go, so the recovery below replays them over their own columns.
	const issuesMigration = 73 // 0073_add_arrival_seq
	withEmbeddedMigrateSQL(t, beadsDir, "rmv", func(db *sql.DB) error {
		db.SetMaxOpenConns(1)
		if _, err := db.ExecContext(t.Context(),
			"DELETE FROM schema_migrations WHERE version >= ?", issuesMigration); err != nil {
			return err
		}
		if err := schema.DrainCall(t.Context(), db,
			"CALL DOLT_COMMIT('-Am', 'test: a cursor behind this binary')"); err != nil {
			return err
		}
		_, err := db.ExecContext(t.Context(),
			"UPDATE issues SET title = 'uncommitted title' WHERE title = 'Committed issue'")
		return err
	})

	type state struct {
		head, status string
		cursor       int
		localVersion string
	}
	const noFile = "(no file)"
	localVersionPath := filepath.Join(beadsDir, localVersionFile)
	read := func() state {
		t.Helper()
		var s state
		withEmbeddedMigrateSQL(t, beadsDir, "rmv", func(db *sql.DB) error {
			if err := db.QueryRowContext(t.Context(), "SELECT HASHOF('HEAD')").Scan(&s.head); err != nil {
				return err
			}
			if err := db.QueryRowContext(t.Context(),
				"SELECT COALESCE(GROUP_CONCAT(CONCAT(table_name, ':', staged) ORDER BY table_name), '') FROM dolt_status").Scan(&s.status); err != nil {
				return err
			}
			return db.QueryRowContext(t.Context(),
				"SELECT COALESCE(MAX(version), 0) FROM schema_migrations").Scan(&s.cursor)
		})
		raw, err := os.ReadFile(localVersionPath)
		switch {
		case errors.Is(err, os.ErrNotExist):
			s.localVersion = noFile
		case err != nil:
			t.Fatalf("read %s: %v", localVersionFile, err)
		default:
			s.localVersion = string(raw)
		}
		return s
	}
	run := func(args ...string) (string, int) {
		t.Helper()
		cmd := exec.Command(bd, args...)
		cmd.Dir = dir
		cmd.Env = bdEnv(dir)
		stdout, stderr, err := runCommandBuffers(t, cmd)
		code := 0
		if err != nil {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) {
				t.Fatalf("running bd %v: %v", args, err)
			}
			code = exitErr.ExitCode()
		}
		return "stdout:\n" + stdout.String() + "\nstderr:\n" + stderr.String(), code
	}
	setLocalVersion := func(content string) {
		t.Helper()
		if err := os.WriteFile(localVersionPath, []byte(content), 0o600); err != nil {
			t.Fatalf("write %s: %v", localVersionFile, err)
		}
	}

	const older = "1.0.0\n"
	setLocalVersion(older)
	before := read()
	if before.cursor != issuesMigration-1 || !strings.Contains(before.status, "issues:") {
		t.Fatalf("precondition failed: cursor %d, dolt_status %q", before.cursor, before.status)
	}

	for _, refused := range []struct {
		args []string
		want string
	}{
		{[]string{"migrate", "schema"}, "alter pre-existing dirty tables: issues"},
		{[]string{"migrate", "schema", "--json"}, "alter pre-existing dirty tables: issues"},
		// Bare `bd migrate` carries no consent, so its open is refused too.
		{[]string{"migrate"}, "bd migrate schema"},
		// Forced, it migrates at the open and meets the dirty-table guard.
		{[]string{"migrate", "--force"}, "alter pre-existing dirty tables: issues"},
	} {
		out, code := run(refused.args...)
		if code == 0 || !strings.Contains(out, refused.want) {
			t.Fatalf("bd %v exit = %d, want a refusal saying %q\n%s", refused.args, code, refused.want, out)
		}
		if after := read(); after != before {
			t.Errorf("the refused bd %v changed the workspace:\nbefore %+v\nafter  %+v", refused.args, before, after)
			setLocalVersion(older)
		}
	}

	// No file before a refused migrate, no file after it.
	if err := os.Remove(localVersionPath); err != nil {
		t.Fatalf("remove %s: %v", localVersionFile, err)
	}
	if out, code := run("migrate", "schema"); code == 0 {
		t.Fatalf("bd migrate schema exit = 0, want the dirty-table refusal\n%s", out)
	}
	if got := read().localVersion; got != noFile {
		t.Errorf("the refused bd migrate schema created %s: %q", localVersionFile, got)
	}

	// The refusal's own advice, then the migrate again. A migrate that goes
	// through records the version: the store is at this binary's schema now.
	if out, code := run("dolt", "commit"); code != 0 {
		t.Fatalf("bd dolt commit exit = %d\n%s", code, out)
	}
	setLocalVersion(older)
	if out, code := run("migrate", "schema"); code != 0 {
		t.Fatalf("bd migrate schema after the commit: exit = %d\n%s", code, out)
	}
	after := read()
	if after.cursor != schema.LatestVersion() {
		t.Errorf("schema cursor after the migrate = %d, want %d", after.cursor, schema.LatestVersion())
	}
	if got := strings.TrimSpace(after.localVersion); got != Version {
		t.Errorf("%s after a migrate that went through = %q, want %q", localVersionFile, got, Version)
	}
}
