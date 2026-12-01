// Package wsclient implements contracts.Workspace on the machine side using
// Git partial clone (--filter=blob:none), sparse-checkout (cone/path mode, no
// ProjFS virtualization in v1), automatic changeset commits carrying full
// SnapshotMeta trailers, and an offline WAL queue that flushes refs when
// connectivity to cloud/vcs returns.
//
// Owner: Workspace Agent (cloud/vcs + machine/wsclient).
// Conformance gate: contracts/contracttest.RunWorkspace.
package wsclient

import (
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

// Config configures the local workspace manager.
type Config struct {
	RemoteBaseURL string // e.g. https://mesh.example.com/git
	Token         string
	CacheDir      string
	WorktreesDir  string
}

// NewInMemory returns the in-memory reference Workspace for P0 tests.
// Workspace Agent adds NewGit(cfg) in P1.
func NewInMemory(clock c.Clock) c.Workspace {
	return fakes.NewWorkspace(clock)
}
