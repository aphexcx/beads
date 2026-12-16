package externaldeps

import (
	"testing"

	"github.com/steveyegge/beads/internal/storage/uow"
)

// workspaceNamingUOWProvider is the fake provider plus a workspace name, the
// way the concrete Dolt provider names the .beads directory it serves.
type workspaceNamingUOWProvider struct {
	fakeUOWProvider
	dir string
}

func (p *workspaceNamingUOWProvider) WorkspaceDir() string { return p.dir }

// TestWrapUOWProviderDoesNotHideTheWorkspace pins the seam between this
// policy layer and the dated-defer wake. The wake sweep reads its store's
// owner scope from the provider's workspace (uow.WorkspaceDirOf) and does not
// sweep at all for a provider that names none. WrapUOWProvider embeds the bare
// provider interface, so the method is not in its own method set; every
// proxied command is wired through it. The sweep must still find the
// workspace, or expired dated defers never wake on that path.
func TestWrapUOWProviderDoesNotHideTheWorkspace(t *testing.T) {
	inner := &workspaceNamingUOWProvider{dir: "/tmp/store/.beads"}
	wrapped := WrapUOWProvider(inner, nil, nil)
	if _, ok := wrapped.(uow.WorkspaceProvider); ok {
		t.Log("the policy layer forwards WorkspaceDir itself now; the unwrap walk is no longer what this pins")
	}
	if got := uow.WorkspaceDirOf(wrapped); got != "/tmp/store/.beads" {
		t.Fatalf("uow.WorkspaceDirOf(WrapUOWProvider(p)) = %q, want the inner provider's workspace; "+
			"the dated-defer wake skips a provider that names none", got)
	}
}
