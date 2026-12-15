package main

import (
	"strings"
	"testing"

	"github.com/steveyegge/beads/issueops"
)

// The fork carried its own patch for the confirmation's suggested command
// dropping --limit (gf-c7n finding 2i). Upstream ships that fix
// (gastownhall/beads#7534, #7540) and its own table test of the hint
// (TestSweepConfirmHintCarriesEverySelector in purge_test.go, the same rows
// the fork's copy had), so the patch and the copy are gone. What upstream has
// no test for is the confirmation itself; this one stays.

// TestEmitSweepConfirmSuggestsTheLimit drives the confirmation itself: the
// hint on stderr names the limit the caller gave.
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
