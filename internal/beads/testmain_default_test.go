//go:build !integration

package beads

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/steveyegge/beads/internal/testutil/bazeltest"
)

func setupIntegrationTestMain(_ string) (func(), error) {
	return func() {}, nil
}

// TestMainDropsInheritedGitRepository runs one of this suite's git fixture
// tests in a child process whose environment names another repository, as a git
// hook's does. The fixture must stay in its own temp directory: before TestMain
// dropped those variables, a pre-push hook that ran this suite got the
// fixtures' config values, branches and commits written into the pushed
// repository.
//
// It is out of the integration build only because the child would repeat that
// build's TestMain setup, a Dolt server and a bd binary; the scrub is the same.
func TestMainDropsInheritedGitRepository(t *testing.T) {
	const fixtureTest = "TestGitOutput"
	caller := t.TempDir()
	runGitInDir(t, caller, "init", "--quiet")
	config := filepath.Join(caller, ".git", "config")
	before, err := os.ReadFile(config)
	if err != nil {
		t.Fatal(err)
	}

	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(exe, "-test.run=^"+fixtureTest+"$", "-test.v")
	cmd.Env = append(bazeltest.ShardFreeEnv(os.Environ()),
		"GIT_DIR="+filepath.Join(caller, ".git"),
		"GIT_WORK_TREE="+caller,
		"GIT_INDEX_FILE="+filepath.Join(caller, ".git", "index"))
	out, runErr := cmd.CombinedOutput()

	after, err := os.ReadFile(config)
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(before) {
		t.Errorf("%s wrote into the inherited repository's config:\n%s", fixtureTest, after)
	}
	if runErr != nil || !strings.Contains(string(out), "--- PASS: "+fixtureTest) {
		t.Errorf("%s with an inherited GIT_DIR: %v\n%s", fixtureTest, runErr, out)
	}
}
