// Package daemon runs on each registered machine under a dedicated OS user
// (no container/VM sandbox; recoverability via Scion-style changesets + tiered
// credentials). It maintains the outbound WebSocket control channel to meshd,
// renews task leases, hosts the local MCP server (contracts.ToolSpecs), and
// drives the authority agent via machine/provider.
//
// Owner: Daemon Agent (machine/daemon + machine/provider + cli).
package daemon

import (
	"context"

	c "github.com/machine-mesh/mesh/contracts"
)

// Config configures a machine daemon instance.
type Config struct {
	CloudURL  string
	Token     string
	WorkDir   string
	Provider  string // default "claude"
	MaxTasks  int
	ExtraCaps []string
}

// Daemon owns the control loop and local MCP server for one machine.
type Daemon struct {
	cfg Config
	ws  c.Workspace
}

func New(cfg Config, ws c.Workspace) *Daemon {
	if cfg.Provider == "" {
		cfg.Provider = "claude"
	}
	if cfg.MaxTasks <= 0 {
		cfg.MaxTasks = 2
	}
	return &Daemon{cfg: cfg, ws: ws}
}

// ToolSpecs returns the normative MCP tool surface exposed to the local
// authority agent.
func (d *Daemon) ToolSpecs() []c.ToolSpec {
	return c.ToolSpecs
}

// Run connects to meshd and processes offers, heartbeats, and remote calls
// until ctx is cancelled. P1 Daemon Agent fills in the WebSocket + MCP loop.
func (d *Daemon) Run(ctx context.Context) error {
	<-ctx.Done()
	return nil
}
