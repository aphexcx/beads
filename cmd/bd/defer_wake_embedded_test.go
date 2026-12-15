//go:build cgo

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steveyegge/beads"
	"github.com/steveyegge/beads/internal/types"
)

// showDeferState returns (status, defer_until) for an issue via bd show --json.
func showDeferState(t *testing.T, bd, dir, id string) (string, interface{}) {
	t.Helper()
	cmd := exec.Command(bd, "show", id, "--json")
	cmd.Dir = dir
	cmd.Env = bdEnv(dir)
	stdout, stderr, err := runCommandBuffers(t, cmd)
	if err != nil {
		t.Fatalf("bd show %s --json failed: %v\nstdout:\n%s\nstderr:\n%s", id, err, stdout.String(), stderr.String())
	}
	s := strings.TrimSpace(stdout.String())
	start := strings.IndexAny(s, "[{")
	if start < 0 {
		t.Fatalf("no JSON in show output: %s", s)
	}
	var m map[string]interface{}
	if s[start] == '[' {
		var arr []map[string]interface{}
		if err := json.Unmarshal([]byte(s[start:]), &arr); err != nil {
			t.Fatalf("parse show JSON array: %v\n%s", err, s)
		}
		if len(arr) == 0 {
			t.Fatalf("empty JSON array in show output")
		}
		m = arr[0]
	} else {
		if err := json.Unmarshal([]byte(s[start:]), &m); err != nil {
			t.Fatalf("parse show JSON: %v\n%s", err, s)
		}
	}
	status, _ := m["status"].(string)
	return status, m["defer_until"]
}

// wakeReadyIDs runs bd ready --json (plus extra args) and returns the listed ids.
func wakeReadyIDs(t *testing.T, bd, dir string, args ...string) map[string]bool {
	t.Helper()
	return wakeReadyIDsWithEnv(t, bd, dir, nil, args...)
}

// wakeReadyIDsWithEnv is wakeReadyIDs with extra environment variables for
// this one invocation.
func wakeReadyIDsWithEnv(t *testing.T, bd, dir string, extraEnv []string, args ...string) map[string]bool {
	t.Helper()
	ids, _ := wakeReadyIDsEnvStderr(t, bd, dir, extraEnv, args...)
	return ids
}

// wakeReadyIDsStderr is wakeReadyIDs plus the run's stderr, where the wake
// sweep reports the rows its owner scope declined.
func wakeReadyIDsStderr(t *testing.T, bd, dir string, args ...string) (map[string]bool, string) {
	t.Helper()
	return wakeReadyIDsEnvStderr(t, bd, dir, nil, args...)
}

// wakeReadyIDsEnvStderr is the one run behind the three helpers above: bd
// ready --json with extra environment variables, returning the listed ids and
// the run's stderr.
func wakeReadyIDsEnvStderr(t *testing.T, bd, dir string, extraEnv []string, args ...string) (map[string]bool, string) {
	t.Helper()
	fullArgs := append([]string{"ready", "--json"}, args...)
	cmd := exec.Command(bd, fullArgs...)
	cmd.Dir = dir
	cmd.Env = append(bdEnv(dir), extraEnv...)
	stdout, stderr, err := runCommandBuffers(t, cmd)
	if err != nil {
		t.Fatalf("bd ready --json failed: %v\nstdout:\n%s\nstderr:\n%s", err, stdout.String(), stderr.String())
	}
	s := strings.TrimSpace(stdout.String())
	start := strings.Index(s, "[")
	if start < 0 {
		return map[string]bool{}, stderr.String()
	}
	var arr []map[string]interface{}
	if err := json.Unmarshal([]byte(s[start:]), &arr); err != nil {
		t.Fatalf("parse ready JSON: %v\n%s", err, s)
	}
	ids := map[string]bool{}
	for _, row := range arr {
		if id, ok := row["id"].(string); ok {
			ids[id] = true
		}
	}
	return ids, stderr.String()
}

// TestEmbeddedDeferAutoWake documents the defer contract: a DATED defer is a
// snooze — once defer_until passes, the next ready-front read returns the
// issue to open (status open, defer_until cleared, same shape bd undefer
// writes). A DATELESS defer is the indefinite icebox and never auto-wakes.
func TestEmbeddedDeferAutoWake(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt integration tests")
	}
	t.Parallel()

	bd := buildEmbeddedBD(t)
	dir, _, _ := bdInit(t, bd, "--prefix", "dw")

	t.Run("expired_dated_defer_wakes_on_ready", func(t *testing.T) {
		issue := bdCreate(t, bd, dir, "Expired snooze", "--type", "task")
		// defer.go warns about a past date but proceeds: status=deferred with
		// an already-expired defer_until — exactly the tomb state a defer that
		// expired while nobody was looking leaves behind.
		bdDefer(t, bd, dir, issue.ID, "--until", "2020-01-01")
		status, _ := showDeferState(t, bd, dir, issue.ID)
		if status != "deferred" {
			t.Fatalf("precondition: expected status=deferred, got %q", status)
		}

		ids := wakeReadyIDs(t, bd, dir)
		if !ids[issue.ID] {
			t.Errorf("expected %s in bd ready after its defer date passed", issue.ID)
		}
		status, deferUntil := showDeferState(t, bd, dir, issue.ID)
		if status != "open" {
			t.Errorf("expected status=open after wake, got %q", status)
		}
		if deferUntil != nil {
			t.Errorf("expected defer_until cleared after wake (undefer's shape), got %v", deferUntil)
		}
	})

	t.Run("dateless_defer_never_wakes", func(t *testing.T) {
		issue := bdCreate(t, bd, dir, "Indefinite icebox", "--type", "task")
		bdDefer(t, bd, dir, issue.ID)

		ids := wakeReadyIDs(t, bd, dir)
		if ids[issue.ID] {
			t.Errorf("dateless defer %s must not appear in bd ready", issue.ID)
		}
		status, _ := showDeferState(t, bd, dir, issue.ID)
		if status != "deferred" {
			t.Errorf("dateless defer must stay deferred, got %q", status)
		}
	})

	t.Run("future_dated_defer_stays_hidden", func(t *testing.T) {
		issue := bdCreate(t, bd, dir, "Future snooze", "--type", "task")
		bdDefer(t, bd, dir, issue.ID, "--until", "+8760h")

		ids := wakeReadyIDs(t, bd, dir)
		if ids[issue.ID] {
			t.Errorf("future defer %s must not appear in bd ready", issue.ID)
		}
		status, _ := showDeferState(t, bd, dir, issue.ID)
		if status != "deferred" {
			t.Errorf("future defer must stay deferred, got %q", status)
		}
	})

	t.Run("expired_dated_defer_wakes_wisp", func(t *testing.T) {
		// Wisps ride the same defer/wake contract through dolt_ignored tables,
		// which take a different persistence path (SQL commit, no version
		// commit) — the seam where the uow stack once rolled wisp wakes back.
		issue := bdCreate(t, bd, dir, "Wisp snooze", "--type", "task", "--ephemeral", "--wisp-type", "heartbeat")
		bdDefer(t, bd, dir, issue.ID, "--until", "2020-01-01")
		status, _ := showDeferState(t, bd, dir, issue.ID)
		if status != "deferred" {
			t.Fatalf("precondition: expected status=deferred, got %q", status)
		}

		_ = wakeReadyIDs(t, bd, dir) // trigger the sweep

		status, deferUntil := showDeferState(t, bd, dir, issue.ID)
		if status != "open" {
			t.Errorf("expected wisp status=open after wake, got %q", status)
		}
		if deferUntil != nil {
			t.Errorf("expected wisp defer_until cleared after wake, got %v", deferUntil)
		}
	})

	t.Run("expired_dated_defer_claimable", func(t *testing.T) {
		issue := bdCreate(t, bd, dir, "Claimable after snooze", "--type", "task", "--labels", "wake-claim-test")
		bdDefer(t, bd, dir, issue.ID, "--until", "2020-01-01")

		// The claim path wakes before selecting, so the freshly-expired bead
		// is claimable without any listing having run first.
		cmd := exec.Command(bd, "ready", "--claim", "--json", "-l", "wake-claim-test")
		cmd.Dir = dir
		cmd.Env = bdEnv(dir)
		stdout, stderr, err := runCommandBuffers(t, cmd)
		if err != nil {
			t.Fatalf("bd ready --claim failed: %v\nstdout:\n%s\nstderr:\n%s", err, stdout.String(), stderr.String())
		}
		if !strings.Contains(stdout.String(), issue.ID) {
			t.Errorf("expected claim to win %s, got:\n%s", issue.ID, stdout.String())
		}
		status, _ := showDeferState(t, bd, dir, issue.ID)
		if status != "in_progress" {
			t.Errorf("expected status=in_progress after claim, got %q", status)
		}
	})
}

// federatedDeferStores is the topology pc_7778c4ee1b4e was filed against: two
// stores of the same prefix over one dolt hub, each a different node. The
// citadel store creates and defers the row, commits and pushes; the jadegate
// store clones the hub. Both declare the same federation.prefix_home.hw, the
// way a git-tracked .beads/config.yaml carries one answer to every clone.
type federatedDeferStores struct {
	citadelDir, jadegateDir, issueID string
}

func setupFederatedDeferStores(t *testing.T, bd, prefixHome string, createArgs ...string) federatedDeferStores {
	t.Helper()
	hubURL := "file://" + filepath.Join(t.TempDir(), "hub")

	citadelDir, _, _ := bdInit(t, bd, "--prefix", "hw", "--skip-hooks", "--skip-agents")
	bdCommand(t, bd, citadelDir, "config", "set", "node_id", "citadel")
	bdCommand(t, bd, citadelDir, "config", "set", "federation.prefix_home.hw", prefixHome)
	issue := bdCreate(t, bd, citadelDir, append([]string{"Federated snooze", "--type", "task"}, createArgs...)...)
	bdDefer(t, bd, citadelDir, issue.ID, "--until", "2020-01-01")
	bdDolt(t, bd, citadelDir, "commit")
	bdDolt(t, bd, citadelDir, "remote", "add", "origin", hubURL)
	bdDolt(t, bd, citadelDir, "push", "--force")

	jadegateDir := t.TempDir()
	initGitRepoAt(t, jadegateDir)
	cmd := exec.Command(bd, "init", "--quiet", "--prefix", "hw", "--remote", hubURL, "--skip-hooks", "--skip-agents")
	cmd.Dir = jadegateDir
	cmd.Env = bdEnv(jadegateDir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("bd init --remote %s failed: %v\n%s", hubURL, err, out)
	}
	bdCommand(t, bd, jadegateDir, "config", "set", "node_id", "jadegate")
	bdCommand(t, bd, jadegateDir, "config", "set", "federation.prefix_home.hw", prefixHome)

	for _, dir := range []string{citadelDir, jadegateDir} {
		if status, _ := showDeferState(t, bd, dir, issue.ID); status != "deferred" {
			t.Fatalf("precondition: %s in %s: status=%q, want deferred", issue.ID, dir, status)
		}
	}
	return federatedDeferStores{citadelDir: citadelDir, jadegateDir: jadegateDir, issueID: issue.ID}
}

// TestEmbeddedDeferAutoWakeOwnerScoped is the 9/28 sighting of pc_7778c4ee1b4e
// as a test: both stores hold the same citadel-owned dated defer past its date.
// Only the node the owner:<node> label names wakes it; the peer reports the row
// skipped and writes nothing, so its next pull is a fast-forward, not the
// 25-conflict rollback the incident ended in.
func TestEmbeddedDeferAutoWakeOwnerScoped(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt integration tests")
	}
	t.Parallel()

	bd := buildEmbeddedBD(t)
	f := setupFederatedDeferStores(t, bd, "citadel", "--labels", "owner:citadel")

	// The peer sweeps first. The row is citadel's: untouched, and said so.
	ids, stderr := wakeReadyIDsStderr(t, bd, f.jadegateDir)
	if ids[f.issueID] {
		t.Errorf("jadegate store woke %s, which owner:citadel reserves for the citadel node", f.issueID)
	}
	if !strings.Contains(stderr, "defer-wake: skipped 1 ") || !strings.Contains(stderr, `"citadel"`) {
		t.Errorf("jadegate store did not report the skipped row on stderr:\n%s", stderr)
	}
	status, deferUntil := showDeferState(t, bd, f.jadegateDir, f.issueID)
	if status != "deferred" || deferUntil == nil {
		t.Errorf("jadegate store changed the row: status=%q defer_until=%v, want deferred with its date", status, deferUntil)
	}

	// The owner sweeps: the row wakes, nothing is reported skipped.
	ids, stderr = wakeReadyIDsStderr(t, bd, f.citadelDir)
	if !ids[f.issueID] {
		t.Errorf("citadel store did not list %s in bd ready after its defer date passed", f.issueID)
	}
	if strings.Contains(stderr, "defer-wake: skipped") {
		t.Errorf("citadel store reported a skip on its own row:\n%s", stderr)
	}
	status, deferUntil = showDeferState(t, bd, f.citadelDir, f.issueID)
	if status != "open" || deferUntil != nil {
		t.Errorf("citadel store after wake: status=%q defer_until=%v, want open with defer_until cleared", status, deferUntil)
	}

	// One node wrote the wake, so the hub round-trip is a clean fast-forward.
	bdDolt(t, bd, f.citadelDir, "push")
	bdDolt(t, bd, f.jadegateDir, "pull")
	status, deferUntil = showDeferState(t, bd, f.jadegateDir, f.issueID)
	if status != "open" || deferUntil != nil {
		t.Errorf("jadegate store after pull: status=%q defer_until=%v, want the owner's wake", status, deferUntil)
	}
}

// TestEmbeddedDeferAutoWakeUnownedRowHomePrefix covers the row with no
// owner:<node> label: it belongs to the prefix's declared home, here the PEER
// (federation.prefix_home.hw = jadegate). The creating store skips it and the
// home node wakes it.
func TestEmbeddedDeferAutoWakeUnownedRowHomePrefix(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt integration tests")
	}
	t.Parallel()

	bd := buildEmbeddedBD(t)
	f := setupFederatedDeferStores(t, bd, "jadegate")

	// citadel created the row but is not hw's home: skipped, untouched.
	ids, stderr := wakeReadyIDsStderr(t, bd, f.citadelDir)
	if ids[f.issueID] {
		t.Errorf("citadel store woke unlabelled %s, whose prefix home is jadegate", f.issueID)
	}
	if !strings.Contains(stderr, "defer-wake: skipped 1 ") || !strings.Contains(stderr, `"jadegate"`) {
		t.Errorf("citadel store did not report the skipped row on stderr:\n%s", stderr)
	}
	status, deferUntil := showDeferState(t, bd, f.citadelDir, f.issueID)
	if status != "deferred" || deferUntil == nil {
		t.Errorf("citadel store changed the row: status=%q defer_until=%v, want deferred with its date", status, deferUntil)
	}

	// jadegate is hw's declared home: it wakes the row.
	ids, stderr = wakeReadyIDsStderr(t, bd, f.jadegateDir)
	if !ids[f.issueID] {
		t.Errorf("jadegate store did not list %s in bd ready after its defer date passed", f.issueID)
	}
	if strings.Contains(stderr, "defer-wake: skipped") {
		t.Errorf("jadegate store reported a skip on a row it is home for:\n%s", stderr)
	}
	status, deferUntil = showDeferState(t, bd, f.jadegateDir, f.issueID)
	if status != "open" || deferUntil != nil {
		t.Errorf("jadegate store after wake: status=%q defer_until=%v, want open with defer_until cleared", status, deferUntil)
	}

	bdDolt(t, bd, f.jadegateDir, "push")
	bdDolt(t, bd, f.citadelDir, "pull")
	status, deferUntil = showDeferState(t, bd, f.citadelDir, f.issueID)
	if status != "open" || deferUntil != nil {
		t.Errorf("citadel store after pull: status=%q defer_until=%v, want the home node's wake", status, deferUntil)
	}

	// A wisp never federates (dolt_ignored), so the owner scope must leave it
	// alone: citadel is not hw's home, yet its own expired wisp still wakes.
	wisp := bdCreate(t, bd, f.citadelDir, "Local wisp snooze", "--type", "task", "--ephemeral", "--wisp-type", "heartbeat")
	bdDefer(t, bd, f.citadelDir, wisp.ID, "--until", "2020-01-01")
	_, stderr = wakeReadyIDsStderr(t, bd, f.citadelDir)
	if strings.Contains(stderr, "defer-wake: skipped") {
		t.Errorf("citadel store reported its own wisp skipped:\n%s", stderr)
	}
	status, deferUntil = showDeferState(t, bd, f.citadelDir, wisp.ID)
	if status != "open" || deferUntil != nil {
		t.Errorf("citadel store left its local wisp %s deferred: status=%q defer_until=%v, want open", wisp.ID, status, deferUntil)
	}
}

// userGlobalBDConfig finds the per-machine bd config.yaml under a store's
// HOME (bdEnv sets HOME to the store dir), whichever of bd's two locations
// `bd config set node_id` wrote.
func userGlobalBDConfig(t *testing.T, home string) string {
	t.Helper()
	for _, rel := range [][]string{{".config", "bd", "config.yaml"}, {"Library", "Application Support", "bd", "config.yaml"}} {
		path := filepath.Join(append([]string{home}, rel...)...)
		if _, err := os.Stat(path); err == nil {
			return path
		}
	}
	t.Fatalf("no user-global bd config.yaml under %s", home)
	return ""
}

// TestEmbeddedDeferAutoWakeScopeIsPerStore pins the round-2 Major: node_id is
// user-global (~/.config/bd/config.yaml), so it sits under every store on the
// machine. The owner scope must arm only in a store whose own config declares
// federation.prefix_home; a plain project on the same machine, same node_id,
// no federation key, keeps waking its expired defers as before.
func TestEmbeddedDeferAutoWakeScopeIsPerStore(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt integration tests")
	}
	t.Parallel()

	bd := buildEmbeddedBD(t)
	f := setupFederatedDeferStores(t, bd, "citadel", "--labels", "owner:citadel")

	// The plain project reads the same per-machine config the citadel store
	// wrote node_id into: HOME is per store dir in this harness, so the file
	// is copied byte for byte to the plain project's HOME.
	plainDir, _, _ := bdInit(t, bd, "--prefix", "pl", "--skip-hooks", "--skip-agents")
	src := userGlobalBDConfig(t, f.citadelDir)
	dst := filepath.Join(plainDir, strings.TrimPrefix(src, f.citadelDir))
	if err := os.MkdirAll(filepath.Dir(dst), 0o750); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dst, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if got := bdCommand(t, bd, plainDir, "config", "get", "node_id"); !strings.Contains(got, "citadel") {
		t.Fatalf("precondition: plain project does not see node_id=citadel: %q", got)
	}

	plain := bdCreate(t, bd, plainDir, "Plain snooze", "--type", "task")
	bdDefer(t, bd, plainDir, plain.ID, "--until", "2020-01-01")
	ids, stderr := wakeReadyIDsStderr(t, bd, plainDir)
	if !ids[plain.ID] {
		t.Errorf("plain project did not wake %s: node_id alone must not arm the owner scope", plain.ID)
	}
	if strings.Contains(stderr, "defer-wake: skipped") {
		t.Errorf("plain project reported a skip:\n%s", stderr)
	}
	status, deferUntil := showDeferState(t, bd, plainDir, plain.ID)
	if status != "open" || deferUntil != nil {
		t.Errorf("plain project after ready: status=%q defer_until=%v, want open with defer_until cleared", status, deferUntil)
	}

	// The federated pair on the same node_id still scopes: the peer skips,
	// the owner wakes.
	ids, stderr = wakeReadyIDsStderr(t, bd, f.jadegateDir)
	if ids[f.issueID] {
		t.Errorf("jadegate store woke %s, which owner:citadel reserves for the citadel node", f.issueID)
	}
	if !strings.Contains(stderr, "defer-wake: skipped 1 ") {
		t.Errorf("jadegate store did not report the skipped row on stderr:\n%s", stderr)
	}
	ids, _ = wakeReadyIDsStderr(t, bd, f.citadelDir)
	if !ids[f.issueID] {
		t.Errorf("citadel store did not wake its own %s", f.issueID)
	}
}

// isolateProcessEnv strips every BEADS_* and BD_* variable from THIS
// process's environment for the rest of the test (bdEnv does the same for
// subprocesses), so an in-process store open reads only the workspace it is
// given and can never be steered at a live dolt server by the shell it runs
// in. Restored on cleanup; the caller must not be parallel.
func isolateProcessEnv(t *testing.T) {
	t.Helper()
	for _, entry := range os.Environ() {
		if !strings.HasPrefix(entry, "BEADS_") && !strings.HasPrefix(entry, "BD_") {
			continue
		}
		name, value, _ := strings.Cut(entry, "=")
		os.Unsetenv(name)
		t.Cleanup(func() { os.Setenv(name, value) })
	}
}

// openEmbeddedSDK opens the workspace through the public SDK entry point,
// the way a library client does, without bd's process config, and refuses to
// go on unless the store it got is the embedded one.
func openEmbeddedSDK(t *testing.T, ctx context.Context, beadsDir string) beads.Storage {
	t.Helper()
	store, err := beads.OpenBestAvailable(ctx, beadsDir)
	if err != nil {
		t.Fatalf("beads.OpenBestAvailable(%s): %v", beadsDir, err)
	}
	if kind := fmt.Sprintf("%T", store); !strings.Contains(kind, "EmbeddedDoltStore") {
		_ = store.Close()
		t.Fatalf("SDK open returned %s, want the embedded store (refusing to touch a server)", kind)
	}
	return store
}

// TestEmbeddedDeferAutoWakeOwnerScopedSDKRead covers a library client: it
// opens the workspace through the public beads.OpenBestAvailable and reads
// ready work. The wake resolves both its scope and its node from the store's
// own files, the user files and the environment, never from bd's process
// config, so this holds whether or not another test in this binary left that
// config initialized: a non-owning node's SDK read skips the row and only
// the owner's wakes it. The prefix home is declared in
// .beads/config.local.yaml, the untracked override file bd merges over
// config.yaml. Not parallel: it sets this process's environment, and points
// HOME at an empty directory so the runner's own user config cannot name a
// node.
func TestEmbeddedDeferAutoWakeOwnerScopedSDKRead(t *testing.T) {
	if os.Getenv("BEADS_TEST_EMBEDDED_DOLT") != "1" {
		t.Skip("set BEADS_TEST_EMBEDDED_DOLT=1 to run embedded dolt integration tests")
	}

	bd := buildEmbeddedBD(t)
	dir, beadsDir, _ := bdInit(t, bd, "--prefix", "hw", "--skip-hooks", "--skip-agents")
	if err := os.WriteFile(filepath.Join(beadsDir, "config.local.yaml"), []byte("federation.prefix_home.hw: citadel\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	issue := bdCreate(t, bd, dir, "SDK snooze", "--type", "task", "--labels", "owner:citadel")
	bdDefer(t, bd, dir, issue.ID, "--until", "2020-01-01")
	// A jadegate-owned row that will also carry a whitespace-only owner label,
	// which the SDK accepts: the blank one must not outrank the real owner.
	blank := bdCreate(t, bd, dir, "SDK snooze, blank owner label too", "--type", "task", "--labels", "owner:jadegate")
	bdDefer(t, bd, dir, blank.ID, "--until", "2020-01-01")

	isolateProcessEnv(t)
	t.Setenv("HOME", t.TempDir())
	ctx := context.Background()

	// jadegate reads through the SDK: the row is citadel's, so it stays put.
	t.Setenv("BEADS_NODE_ID", "jadegate")
	store := openEmbeddedSDK(t, ctx, beadsDir)
	if err := store.AddLabel(ctx, blank.ID, "owner: ", "test"); err != nil {
		t.Fatalf("AddLabel: %v", err)
	}
	if _, err := store.GetReadyWork(ctx, types.WorkFilter{}); err != nil {
		t.Fatalf("GetReadyWork as jadegate: %v", err)
	}
	got, err := store.GetIssue(ctx, issue.ID)
	if err != nil {
		t.Fatalf("GetIssue as jadegate: %v", err)
	}
	if got == nil || got.Status != types.StatusDeferred || got.DeferUntil == nil {
		t.Errorf("SDK read on the jadegate node woke %s: got %+v, want deferred with its date", issue.ID, got)
	}
	// Its own row wakes: owner:jadegate decides, not the blank label beside
	// it (which would hand the row to the prefix home, citadel).
	gotBlank, err := store.GetIssue(ctx, blank.ID)
	if err != nil {
		t.Fatalf("GetIssue %s as jadegate: %v", blank.ID, err)
	}
	if gotBlank == nil || gotBlank.Status != types.StatusOpen {
		t.Errorf("SDK read on the jadegate node left its own %s deferred: labels %q, status %q", blank.ID, gotBlank.Labels, gotBlank.Status)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close as jadegate: %v", err)
	}

	// citadel reads through the SDK: the owner, so the row wakes.
	t.Setenv("BEADS_NODE_ID", "citadel")
	store = openEmbeddedSDK(t, ctx, beadsDir)
	if _, err := store.GetReadyWork(ctx, types.WorkFilter{}); err != nil {
		t.Fatalf("GetReadyWork as citadel: %v", err)
	}
	got, err = store.GetIssue(ctx, issue.ID)
	if err != nil {
		t.Fatalf("GetIssue as citadel: %v", err)
	}
	if got == nil || got.Status != types.StatusOpen || got.DeferUntil != nil {
		t.Errorf("SDK read on the citadel node did not wake %s: got %+v, want open with defer_until cleared", issue.ID, got)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close as citadel: %v", err)
	}
}
