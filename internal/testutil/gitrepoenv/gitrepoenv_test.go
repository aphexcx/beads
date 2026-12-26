package gitrepoenv

import (
	"os"
	"slices"
	"strings"
	"testing"
)

// wrapperGitEnv is what tools/bazel/test_env.sh and scripts/ci/lib/test-env.sh
// export for every test. The location scrub must leave all of it in place.
var wrapperGitEnv = []string{
	"GIT_CEILING_DIRECTORIES=/sandbox/srcdir:/sandbox/tmp",
	"GIT_CONFIG_GLOBAL=/sandbox/gitconfig",
	"GIT_CONFIG_NOSYSTEM=1",
}

func TestWithoutKeepsWrapperGitControls(t *testing.T) {
	env := append([]string{
		"GIT_DIR=/host/.git/worktrees/wt",
		"GIT_WORK_TREE=/host",
		"GIT_COMMON_DIR=/host/.git",
		"GIT_INDEX_FILE=/host/.git/worktrees/wt/index",
		"GIT_OBJECT_DIRECTORY=/host/.git/objects",
		"GIT_ALTERNATE_OBJECT_DIRECTORIES=/host/.git/objects",
		"GIT_NAMESPACE=host",
		"GIT_CONFIG=/host/.git/config",
		"HOME=/sandbox/home",
	}, wrapperGitEnv...)

	got := Without(env)
	want := append([]string{"HOME=/sandbox/home"}, wrapperGitEnv...)
	if !slices.Equal(got, want) {
		t.Fatalf("Without:\n got %q\nwant %q", got, want)
	}
}

func TestUnsetKeepsWrapperGitControls(t *testing.T) {
	for _, key := range Keys() {
		t.Setenv(key, "/host/"+key)
	}
	for _, entry := range wrapperGitEnv {
		key, value, _ := strings.Cut(entry, "=")
		t.Setenv(key, value)
	}

	if err := Unset(); err != nil {
		t.Fatal(err)
	}
	for _, key := range Keys() {
		if value, ok := os.LookupEnv(key); ok {
			t.Errorf("%s=%q survived Unset", key, value)
		}
	}
	for _, entry := range wrapperGitEnv {
		key, want, _ := strings.Cut(entry, "=")
		if got := os.Getenv(key); got != want {
			t.Errorf("%s=%q after Unset, want %q kept", key, got, want)
		}
	}
}
