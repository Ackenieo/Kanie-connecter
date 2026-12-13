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
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/provider"
)

// Config configures a machine daemon instance.
type Config struct {
	CloudURL          string
	XferURL           string
	Token             string
	KeyFile           string
	WorkDir           string
	FSRoots           []string
	Provider          string // default "claude"
	AvailableCLIs     []string
	AvailableIDEs     []string
	MaxTasks          int
	ExtraCaps         []string
	AgentVersion      string
	MachineID         c.MachineID
	Clock             c.Clock
	ProviderImpl      provider.Provider
	ProviderResolver  func(name, bin string) provider.Provider
	ProviderBin       string
	HTTPClient        *http.Client
	ReconnectBase     time.Duration
	ReconnectMax      time.Duration
	HeartbeatInterval time.Duration
	MCPBinaryPath     string

	// Local permission & isolation controls.
	// AllowedTools limits local tools exposed and executable (nil = all contracts.LocalTools).
	AllowedTools     []string
	DenyRemoteCalls  bool
	RestrictCwd      bool
	AllowedWorkRoots []string
}

// Daemon owns the control loop and local MCP server for one machine.
type Daemon struct {
	cfg    Config
	ws     c.Workspace
	prov   provider.Provider
	clock  c.Clock
	mcpBin string
	keys   *KeyStore

	mu             sync.Mutex
	tasks          map[c.TaskID]*activeTask
	agents         map[string]*subAgent
	consoles       map[c.ConsoleID]*daemonConsole
	pendingCalls   map[c.ToolCallID]chan c.CallResponse
	pendingMesh    map[c.MessageID]chan c.MeshResponse
	pendingConfirm map[c.ConfirmID]chan c.ConfirmResult
	cachedProjs    map[c.ProjectID]bool
	conn           *wsSession
	mcpBaseURL     string
	localSecret    string
	killed         bool

	wg sync.WaitGroup
}

type activeTask struct {
	task     c.Task
	epoch    int64
	holder   c.MachineID
	wsHandle c.WorkspaceHandle
	cancel   context.CancelFunc
	done     chan struct{}
	seq      atomic.Int64

	mu      sync.Mutex
	head    c.ChangesetID
	session provider.Session
}

func (at *activeTask) nextSeq() int64 { return at.seq.Add(1) }

func (at *activeTask) getHead() c.ChangesetID {
	at.mu.Lock()
	defer at.mu.Unlock()
	return at.head
}

func (at *activeTask) setHead(id c.ChangesetID) {
	at.mu.Lock()
	at.head = id
	at.mu.Unlock()
}

func (at *activeTask) setSession(s provider.Session) {
	at.mu.Lock()
	at.session = s
	at.mu.Unlock()
}

func (at *activeTask) getSession() provider.Session {
	at.mu.Lock()
	defer at.mu.Unlock()
	return at.session
}

type subAgent struct {
	mu       sync.Mutex
	taskID   c.TaskID
	info     c.AgentSession
	session  provider.Session
	wsHandle c.WorkspaceHandle
	cancel   context.CancelFunc
	done     chan struct{}
}

// New constructs a Daemon with sane defaults for optional config fields.
func New(cfg Config, ws c.Workspace) *Daemon {
	if cfg.Provider == "" {
		cfg.Provider = "claude"
	}
	if cfg.MaxTasks <= 0 {
		cfg.MaxTasks = 2
	}
	if cfg.AgentVersion == "" {
		cfg.AgentVersion = "0.1.0"
	}
	if cfg.ReconnectBase <= 0 {
		cfg.ReconnectBase = time.Second
	}
	if cfg.ReconnectMax <= 0 {
		cfg.ReconnectMax = 30 * time.Second
	}
	clk := cfg.Clock
	if clk == nil {
		clk = c.SystemClock{}
	}
	prov := cfg.ProviderImpl
	if prov == nil {
		prov = resolveProvider(cfg.Provider, cfg.ProviderBin)
	}
	mcpBin := cfg.MCPBinaryPath
	if mcpBin == "" {
		if exe, err := os.Executable(); err == nil {
			mcpBin = exe
		}
	}
	return &Daemon{
		cfg:            cfg,
		ws:             ws,
		prov:           prov,
		clock:          clk,
		mcpBin:         mcpBin,
		keys:           NewKeyStore(cfg.WorkDir, cfg.KeyFile),
		tasks:          make(map[c.TaskID]*activeTask),
		agents:         make(map[string]*subAgent),
		consoles:       make(map[c.ConsoleID]*daemonConsole),
		pendingCalls:   make(map[c.ToolCallID]chan c.CallResponse),
		pendingMesh:    make(map[c.MessageID]chan c.MeshResponse),
		pendingConfirm: make(map[c.ConfirmID]chan c.ConfirmResult),
		cachedProjs:    make(map[c.ProjectID]bool),
	}
}

func (d *Daemon) providerByName(name string) provider.Provider {
	norm := strings.ToLower(strings.TrimSpace(name))
	if d.cfg.ProviderResolver != nil {
		return d.cfg.ProviderResolver(norm, d.cfg.ProviderBin)
	}
	return resolveProvider(norm, d.cfg.ProviderBin)
}

func resolveProvider(name, bin string) provider.Provider {
	switch name {
	case "agy":
		return provider.NewAgy(bin)
	case "codex":
		return provider.NewCodex(bin)
	case "opencode":
		return provider.NewOpenCode(bin)
	case "gemini":
		return provider.NewGemini(bin)
	case "script":
		return provider.NewScript()
	default:
		return provider.NewClaude(bin)
	}
}

// ToolSpecs returns the MCP tool surface exposed by this daemon (filtered by AllowedTools).
func (d *Daemon) ToolSpecs() []c.ToolSpec {
	if d.cfg.AllowedTools == nil {
		return c.ToolSpecs
	}
	out := make([]c.ToolSpec, 0, len(c.ToolSpecs))
	for _, spec := range c.ToolSpecs {
		if slices.Contains(c.LocalTools, spec.Name) && !d.isLocalToolAllowed(spec.Name) {
			continue
		}
		out = append(out, spec)
	}
	return out
}

func (d *Daemon) exposedLocalTools() []string {
	if d.cfg.AllowedTools == nil {
		return slices.Clone(c.LocalTools)
	}
	out := make([]string, 0, len(c.LocalTools))
	for _, t := range c.LocalTools {
		if d.isLocalToolAllowed(t) {
			out = append(out, t)
		}
	}
	return out
}

func (d *Daemon) isLocalToolAllowed(tool string) bool {
	if !slices.Contains(c.LocalTools, tool) {
		return false
	}
	if d.cfg.AllowedTools == nil {
		return true
	}
	for _, allowed := range d.cfg.AllowedTools {
		if strings.TrimSpace(allowed) == tool {
			return true
		}
	}
	return false
}
