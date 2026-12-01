// Package provider adapts vendor coding CLIs (Claude Code in v1, Codex-ready)
// into a uniform session lifecycle: spawn with injected MCP config + task
// brief, normalized event streaming, post-write workspace snapshot hooks, and
// deterministic process-tree termination (Windows Job Objects on Windows,
// process groups on Unix).
//
// Owner: Daemon Agent (machine/daemon + machine/provider + cli).
package provider

import (
	"context"

	c "github.com/machine-mesh/mesh/contracts"
)

// SpawnSpec describes one coding-agent CLI invocation.
type SpawnSpec struct {
	Task          c.TaskID
	Prompt        string
	Brief         string
	WorkspaceRoot string
	MCPConfigPath string
	Env           map[string]string
}

// Event is a normalized event emitted by a running coding CLI session.
type Event struct {
	Kind      string // "text" | "tool_write" | "tool_call" | "exit"
	Text      string
	ExitCode  int
	WroteFile bool // triggers automatic Workspace.Snapshot in daemon
}

// Session represents a running vendor CLI process tree.
type Session interface {
	ID() string
	Events() <-chan Event
	// Cancel terminates the entire process tree and waits until OS cleanup is
	// confirmed before returning.
	Cancel(ctx context.Context) error
}

// Provider launches coding CLI sessions.
type Provider interface {
	Name() string
	Spawn(ctx context.Context, spec SpawnSpec) (Session, error)
}
