// Package wsclient implements contracts.Workspace on the machine side using
// Git partial clone (--filter=blob:none), sparse-checkout (--no-cone),
// automatic changeset commits carrying full SnapshotMeta trailers, and an
// offline WAL queue that flushes refs when connectivity to cloud/vcs returns.
//
// Owner: Workspace Agent (cloud/vcs + machine/wsclient).
// Conformance gate: contracts/contracttest.RunWorkspace.
package wsclient

import (
	"os"
	"path/filepath"
	"strings"
	"sync"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

// Config configures the local workspace manager.
type Config struct {
	RemoteBaseURL string // e.g. https://mesh.example.com/git
	Token         string
	CacheDir      string
	WorktreesDir  string
}

// NewInMemory returns the in-memory reference Workspace for P0 tests.
func NewInMemory(clock c.Clock) c.Workspace {
	return fakes.NewWorkspace(clock)
}

// NewGit constructs a Git-backed contracts.Workspace using partial clones,
// sparse-checkout, SnapshotMeta commit trailers, and an offline WAL queue.
func NewGit(cfg Config, clock c.Clock) (c.Workspace, error) {
	cfg.RemoteBaseURL = strings.TrimRight(strings.TrimSpace(cfg.RemoteBaseURL), "/")
	if cfg.RemoteBaseURL == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "RemoteBaseURL required")
	}
	if strings.TrimSpace(cfg.CacheDir) == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "CacheDir required")
	}
	if strings.TrimSpace(cfg.WorktreesDir) == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "WorktreesDir required")
	}
	if clock == nil {
		clock = c.SystemClock{}
	}
	absCache, err := filepath.Abs(cfg.CacheDir)
	if err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "invalid CacheDir: %v", err)
	}
	absWorktrees, err := filepath.Abs(cfg.WorktreesDir)
	if err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "invalid WorktreesDir: %v", err)
	}
	if err := os.MkdirAll(absCache, 0o755); err != nil {
		return nil, c.Errorf(c.CodeInternal, "create CacheDir: %v", err)
	}
	if err := os.MkdirAll(absWorktrees, 0o755); err != nil {
		return nil, c.Errorf(c.CodeInternal, "create WorktreesDir: %v", err)
	}
	cfg.CacheDir = absCache
	cfg.WorktreesDir = absWorktrees

	return &gitWorkspace{
		cfg:     cfg,
		clock:   clock,
		open:    make(map[c.WorkspaceID]*openWS),
		caches:  make(map[c.ProjectID]*opGate),
		pending: newOfflineQueue(filepath.Join(absCache, "pending.jsonl")),
	}, nil
}

type opGate struct {
	ch chan struct{}
}

func newOpGate() *opGate {
	return &opGate{ch: make(chan struct{}, 1)}
}

func (g *opGate) lock()   { g.ch <- struct{}{} }
func (g *opGate) unlock() { <-g.ch }

type openWS struct {
	handle c.WorkspaceHandle
	req    c.OpenRequest
	gate   *opGate
	closed bool
}

type gitWorkspace struct {
	cfg     Config
	clock   c.Clock
	pending *offlineQueue

	mu     sync.Mutex
	open   map[c.WorkspaceID]*openWS
	caches map[c.ProjectID]*opGate
}

var _ c.Workspace = (*gitWorkspace)(nil)
