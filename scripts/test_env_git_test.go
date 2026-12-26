package scripts_test

import (
	"crypto/sha256"
	"encoding/hex"
	"io/fs"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/steveyegge/beads/internal/testutil/gitrepoenv"
)

// Git exports the repository it is working on (GIT_DIR, GIT_INDEX_FILE,
// GIT_PREFIX, `-c` settings, ...) to every hook it runs, and those variables
// override the directory a child git runs in. A push whose pre-push hook ran
// the Go suite with them still set stacked the tests' fixture commits on the
// pushed branch and wrote their user.name, core.bare and core.fsmonitor into
// the config every worktree of that repository shares. These tests pin the two
// places that drop them: beads_test_env_enter in scripts/ci/lib/test-env.sh,
// and scripts/pre-push-suite.sh.

// gitHookEnvNames are the variables beads_test_env_enter must clear whatever
// git is installed, besides the ones that name a repository (gitrepoenv.Keys).
// The test adds what the installed git lists itself.
var gitHookEnvNames = []string{
	"GIT_CONFIG_COUNT",
	"GIT_CONFIG_PARAMETERS",
	"GIT_PREFIX",
	"GIT_QUARANTINE_PATH",
	"GIT_SUPER_PREFIX",
}

// fixtureGitWrites is what the Go tests' fixtures do in a t.TempDir(): it
// expects the fixture directory as its working directory.
const fixtureGitWrites = `
git init -q
git config user.name test
git config user.email test@example.com
git config test.value hello-world
echo fixture >fixture.txt
git add fixture.txt
git -c maintenance.auto=false -c gc.auto=0 commit -q -m test
git branch test-wt
`

// callerRepo is a repository standing in for the one a hook runs for: a main
// checkout with one commit and a linked worktree on branch topic.
type callerRepo struct {
	main, worktree string
	env            []string
}

func newCallerRepo(t *testing.T) callerRepo {
	t.Helper()
	requireHostTool(t, "git")
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r := callerRepo{main: filepath.Join(base, "main"), worktree: filepath.Join(base, "worktree")}
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "GIT_") {
			r.env = append(r.env, kv)
		}
	}
	r.env = append(r.env, "GIT_CONFIG_NOSYSTEM=1", "GIT_CONFIG_GLOBAL="+os.DevNull)
	if err := os.MkdirAll(r.main, 0o755); err != nil {
		t.Fatal(err)
	}
	r.git(t, r.main, "init", "-q", "-b", "main")
	r.git(t, r.main, "config", "user.name", "caller")
	r.git(t, r.main, "config", "user.email", "caller@example.com")
	r.git(t, r.main, "commit", "-q", "--allow-empty", "-m", "base")
	r.git(t, r.main, "worktree", "add", "-q", "-b", "topic", r.worktree)
	return r
}

func (r callerRepo) git(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-c", "maintenance.auto=false", "-c", "gc.auto=0"}, args...)...)
	cmd.Dir, cmd.Env = dir, r.env
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v in %s: %v\n%s", args, dir, err, out)
	}
	return strings.TrimSpace(string(out))
}

// snapshot hashes every file of both checkouts and of the .git directory they
// share: config, HEADs, indexes, refs, reflogs and objects.
func (r callerRepo) snapshot(t *testing.T) map[string]string {
	t.Helper()
	files := map[string]string{}
	for _, root := range []string{r.main, r.worktree} {
		err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
			if err != nil || !d.Type().IsRegular() {
				return err
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(data)
			files[path] = hex.EncodeToString(sum[:])
			return nil
		})
		if err != nil {
			t.Fatalf("snapshot %s: %v", root, err)
		}
	}
	return files
}

func (r callerRepo) requireUnchanged(t *testing.T, before map[string]string) {
	t.Helper()
	after := r.snapshot(t)
	names := maps.Clone(before)
	maps.Copy(names, after)
	for _, path := range slices.Sorted(maps.Keys(names)) {
		if before[path] != after[path] {
			t.Errorf("the caller's repository changed: %s", path)
		}
	}
	if t.Failed() {
		t.Logf("caller's branches and log now:\n%s", r.git(t, r.main, "log", "--all", "--oneline", "--decorate"))
	}
}

// requireFixtureWrites checks that fixtureGitWrites landed in dir itself, so a
// run whose git calls did nothing cannot pass.
func requireFixtureWrites(t *testing.T, r callerRepo, dir string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(dir, ".git", "HEAD")); err != nil {
		t.Fatalf("the fixture has no repository of its own: %v", err)
	}
	if got := r.git(t, dir, "config", "--local", "--get", "test.value"); got != "hello-world" {
		t.Errorf("fixture test.value = %q, want hello-world", got)
	}
	if got := r.git(t, dir, "log", "--format=%an %s", "test-wt"); got != "test test" {
		t.Errorf("fixture log = %q, want one commit by test", got)
	}
}

func testEnvLib(t *testing.T) string {
	t.Helper()
	return filepath.Join(sourceRepoRoot(t), "scripts", "ci", "lib", "test-env.sh")
}

// testEnvModes are the three ways through beads_test_env_enter. The last two
// return before it builds a hermetic environment; neither may let a test write
// into the caller's repository.
var testEnvModes = []struct {
	name string
	env  []string
}{
	{"entered", nil},
	{"isolation disabled", []string{"BEADS_TEST_ENV_DISABLE=1"}},
	{"already active", []string{"BEADS_TEST_ENV_ACTIVE=1"}},
}

// testEnvCallerEnv is r.env without the markers of a hermetic environment this
// test binary itself may run in.
func testEnvCallerEnv(r callerRepo) []string {
	return filterEnv(r.env, "BEADS_TEST_ENV_ACTIVE", "BEADS_TEST_ENV_ROOT", "BEADS_TEST_ENV_DISABLE", "BEADS_TEST_ENV_KEEP")
}

func TestTestEnvClearsGitRepositoryVariables(t *testing.T) {
	bash := requireHostTool(t, "bash")
	r := newCallerRepo(t)
	names := slices.Concat(gitrepoenv.Keys(), gitHookEnvNames, strings.Fields(r.git(t, r.main, "rev-parse", "--local-env-vars")))
	kept := []string{"GIT_CEILING_DIRECTORIES", "GIT_CONFIG_GLOBAL", "GIT_CONFIG_NOSYSTEM"}

	for _, mode := range testEnvModes {
		t.Run(mode.name, func(t *testing.T) {
			env := append(testEnvCallerEnv(r), mode.env...)
			env = append(env, "GIT_CEILING_DIRECTORIES="+filepath.Dir(r.main))
			for _, name := range names {
				env = append(env, name+"="+filepath.Join(r.main, ".git"))
			}
			cmd := exec.Command(bash, "-c", `set -euo pipefail
source "$1"
beads_test_env_enter
for name in "${@:2}"; do
    if [[ -n "${!name+set}" ]]; then echo "$name"; fi
done`, "test-env", testEnvLib(t))
			cmd.Args = append(cmd.Args, slices.Concat(names, kept)...)
			cmd.Dir, cmd.Env = r.main, env
			var stderr strings.Builder
			cmd.Stderr = &stderr
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("beads_test_env_enter: %v\n%s", err, stderr.String())
			}
			if got := strings.Fields(string(out)); !slices.Equal(got, kept) {
				t.Errorf("git variables left for the tests:\n got %q\nwant %q", got, kept)
			}
		})
	}
}

func TestTestEnvKeepsFixtureGitOutOfTheCallersRepository(t *testing.T) {
	bash := requireHostTool(t, "bash")
	for _, mode := range testEnvModes {
		t.Run(mode.name, func(t *testing.T) {
			r := newCallerRepo(t)
			gitDir := r.git(t, r.worktree, "rev-parse", "--absolute-git-dir")
			before := r.snapshot(t)
			fixture := t.TempDir()

			cmd := exec.Command(bash, "-c", `set -euo pipefail
source "$1"
beads_test_env_enter
cd "$2"
`+fixtureGitWrites, "test-env", testEnvLib(t), fixture)
			cmd.Dir = r.worktree
			cmd.Env = slices.Concat(testEnvCallerEnv(r), mode.env, []string{
				"GIT_DIR=" + gitDir,
				"GIT_WORK_TREE=" + r.worktree,
				"GIT_INDEX_FILE=" + filepath.Join(gitDir, "index"),
				"GIT_CONFIG_PARAMETERS='user.name=leaked'",
			})
			out, err := cmd.CombinedOutput()
			r.requireUnchanged(t, before)
			if err != nil {
				t.Fatalf("fixture git calls: %v\n%s", err, out)
			}
			requireFixtureWrites(t, r, fixture)
		})
	}
}

// TestPrePushSuiteKeepsTestsOutOfThePushedRepository pushes for real from a
// linked worktree, with the tracked pre-push hook and suite script, so the
// variables are the ones git itself hands a hook. A stand-in for make and
// bazel does what the Go tests' fixtures do.
func TestPrePushSuiteKeepsTestsOutOfThePushedRepository(t *testing.T) {
	bash := requireHostTool(t, "bash")
	source := sourceRepoRoot(t)
	for _, tc := range []struct{ mode, tool string }{
		{"go", "MAKE"},
		{"cache", "BAZEL"},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			r := newCallerRepo(t)
			remote := filepath.Join(t.TempDir(), "remote.git")
			r.git(t, r.main, "init", "-q", "--bare", remote)
			r.git(t, remote, "config", "receive.autogc", "false")
			for _, name := range []string{".githooks/pre-push", "scripts/pre-push-suite.sh", "scripts/ci/lib/test-env.sh"} {
				path := filepath.Join(r.worktree, filepath.FromSlash(name))
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(readPolicyFile(t, source, name)), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(r.worktree, "change.go"), []byte("package change\n"), 0o644); err != nil {
				t.Fatal(err)
			}
			r.git(t, r.worktree, "add", "-A")
			r.git(t, r.worktree, "commit", "-q", "-m", "a Go change")

			// A PATH without bd, so the hook's managed beads section is a no-op.
			bin := t.TempDir()
			for _, tool := range []string{"bash", "cat", "dirname", "git"} {
				if err := os.Symlink(requireHostTool(t, tool), filepath.Join(bin, tool)); err != nil {
					t.Fatal(err)
				}
			}
			// The hook as git runs it, after recording that git did export the
			// repository: without that the test would prove nothing.
			hooks, hookEnv := t.TempDir(), filepath.Join(t.TempDir(), "hook-git-dir")
			hook := "#!" + bash + "\nprintf '%s' \"${GIT_DIR:-}\" >'" + hookEnv + "'\n" +
				"exec '" + filepath.Join(r.worktree, ".githooks", "pre-push") + "' \"$@\"\n"
			if err := os.WriteFile(filepath.Join(hooks, "pre-push"), []byte(hook), 0o755); err != nil {
				t.Fatal(err)
			}
			fixture := t.TempDir()
			runner := filepath.Join(t.TempDir(), "runner")
			if err := os.WriteFile(runner, []byte("#!"+bash+"\nset -euo pipefail\ncd '"+fixture+"'\n"+fixtureGitWrites), 0o755); err != nil {
				t.Fatal(err)
			}
			before := r.snapshot(t)

			cmd := exec.Command(filepath.Join(bin, "git"), "-c", "core.hooksPath="+hooks,
				"push", "-q", remote, "HEAD:refs/heads/topic")
			cmd.Dir = r.worktree
			cmd.Env = append(filterEnv(testEnvCallerEnv(r), "PATH", "BD_PREPUSH_SUITE", "MAKE", "BAZEL"),
				"PATH="+bin, "BD_PREPUSH_SUITE="+tc.mode, tc.tool+"="+runner)
			out, err := cmd.CombinedOutput()
			r.requireUnchanged(t, before)
			if err != nil {
				t.Fatalf("git push: %v\n%s", err, out)
			}
			if exported, err := os.ReadFile(hookEnv); err != nil || len(exported) == 0 {
				t.Fatalf("git exported GIT_DIR=%q to the hook (%v): the push proves nothing", exported, err)
			}
			requireFixtureWrites(t, r, fixture)
		})
	}
}
