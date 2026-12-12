package main

import (
	"strings"
	"testing"

	"github.com/steveyegge/beads/issueops"
)

// TestEmitSweepConfirmSuggestsTheLimit drives the confirmation itself: the
// hint on stderr names the limit the caller gave. The table of hints it
// complements, TestSweepConfirmHintCarriesEverySelector, came in from
// upstream v1.3.2 and lives in purge_test.go.
func TestEmitSweepConfirmSuggestsTheLimit(t *testing.T) {
	scope := purgeScope{cmdName: "purge", subjectNoun: "closed wisps-plane bead", tier: issueops.SweepWispsPlane}
	result := issueops.SweepResult{Swept: 1, Remaining: 1}
	var err error
	stderr := captureStderr(t, func() {
		err = emitSweepConfirm(scope, "168h", "", 1, result)
	})
	if err == nil {
		t.Fatal("emitSweepConfirm returned nil, want the exit error that asks for --force")
	}
	if !strings.Contains(stderr, "bd purge --force --wisps-plane --older-than 168h --limit 1") {
		t.Errorf("the confirmation's suggested command dropped --limit 1:\n%s", stderr)
	}
}
