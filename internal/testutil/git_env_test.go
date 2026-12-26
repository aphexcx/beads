package testutil

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestForceRepoLocalHooksPathIgnoresLeakedGitDir pins the write target: with
// GIT_DIR and GIT_WORK_TREE naming another repository, or GIT_CONFIG naming
// another config file, the hooksPath write must still land in repoDir and leave
// the other config untouched.
func TestForceRepoLocalHooksPathIgnoresLeakedGitDir(t *testing.T) {
	decoy, target := t.TempDir(), t.TempDir()
	for _, dir := range []string{decoy, target} {
		cmd := exec.Command("git", "init", "--quiet", dir)
		cmd.Env = WithoutGitRepoLocationEnv(os.Environ())
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git init %s: %v\n%s", dir, err, out)
		}
	}
	decoyConfig := filepath.Join(decoy, ".git", "config")
	before, err := os.ReadFile(decoyConfig)
	if err != nil {
		t.Fatal(err)
	}
	decoyFile := filepath.Join(t.TempDir(), "leaked.gitconfig")
	const decoyFileBefore = "[user]\n\tname = decoy\n"
	if err := os.WriteFile(decoyFile, []byte(decoyFileBefore), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Setenv("GIT_DIR", filepath.Join(decoy, ".git"))
	t.Setenv("GIT_WORK_TREE", decoy)
	t.Setenv("GIT_CONFIG", decoyFile)
	if err := ForceRepoLocalHooksPath(target); err != nil {
		t.Fatal(err)
	}

	after, err := os.ReadFile(decoyConfig)
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(before) {
		t.Fatalf("leaked GIT_DIR routed the hooksPath write into %s:\n%s", decoyConfig, after)
	}
	if got, err := os.ReadFile(decoyFile); err != nil || string(got) != decoyFileBefore {
		t.Fatalf("leaked GIT_CONFIG routed the hooksPath write into %s (err %v):\n%s", decoyFile, err, got)
	}
	get := exec.Command("git", "config", "--file", filepath.Join(target, ".git", "config"), "--get", "core.hooksPath")
	out, err := get.CombinedOutput()
	if err != nil {
		t.Fatalf("read target core.hooksPath: %v\n%s", err, out)
	}
	if got := strings.TrimSpace(string(out)); got != ".git/hooks" {
		t.Fatalf("target core.hooksPath=%q, want %q", got, ".git/hooks")
	}
}
