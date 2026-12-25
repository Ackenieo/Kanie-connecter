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
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/provider"
	"github.com/machine-mesh/mesh/machine/tunnel"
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
	ClientCatalog     []c.ClientCapability
	MaxTasks          int
	ExtraCaps         []string
	AgentVersion      string
	MachineID         c.MachineID
	Owner             c.UserID
	IdentityCert      *tunnel.EphemeralCert
	Clock             c.Clock
	ProviderImpl      provider.Provider
	ProviderResolver  func(name, bin string) provider.Provider
	ProviderBin       string
	HTTPClient        *http.Client
	ReconnectBase     time.Duration
	ReconnectMax      time.Duration
	HeartbeatInterval time.Duration
	MCPBinaryPath     string
	HistoryPaths      provider.HistoryPaths
	DisableP2P        bool
	P2PListenPort     int
	P2PIdleTTL        time.Duration
	STUNServers       []string
	Metrics           *c.MetricsRegistry
	Logger            *slog.Logger
}

// Daemon owns the control loop and local MCP server for one machine.
type Daemon struct {
	cfg      Config
	ws       c.Workspace
	prov     provider.Provider
	clock    c.Clock
	mcpBin   string
	keys     *KeyStore
	connLog  *reconnectLogger
	identity tunnel.EphemeralCert

	mu                  sync.Mutex
	policyOpMu          sync.Mutex // serializes local read-modify-sign-write without holding mu
	machineID           c.MachineID
	ownerID             c.UserID
	localPolicy         *c.PeerPolicyManifest
	localPolicyTampered bool
	policyCache         map[c.MachineID]CachedPeerPolicy
	peerOwners          map[c.MachineID]c.UserID
	tasks               map[c.TaskID]*activeTask
	agents              map[string]*subAgent
	subagentMCP         map[string]subagentEntry
	consoles            map[c.ConsoleID]*daemonConsole
	pendingCalls        map[c.ToolCallID]chan c.CallResponse
	pendingMesh         map[c.MessageID]chan c.MeshResponse
	pendingConfirm      map[c.ConfirmID]chan c.ConfirmResult
	cachedProjs         map[c.ProjectID]bool
	conn                *wsSession
	tunnelMgr           *tunnel.Manager
	pendingInjections   []pendingInjection
	mcpBaseURL          string
	localSecret         string
	killed              bool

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

type subagentEntry struct {
	parent *activeTask
	hop    int
}

type subAgent struct {
	mu         sync.Mutex
	info       c.AgentSession
	mcpRouteID string
	session    provider.Session
	wsHandle   c.WorkspaceHandle
	cancel     context.CancelFunc
	done       chan struct{}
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
	d := &Daemon{
		cfg:            cfg,
		ws:             ws,
		prov:           prov,
		clock:          clk,
		mcpBin:         mcpBin,
		keys:           NewKeyStore(cfg.WorkDir, cfg.KeyFile),
		connLog:        newReconnectLogger(defaultReconnectLogInterval),
		identity:       loadOrCreateIdentity(cfg),
		machineID:      cfg.MachineID,
		ownerID:        cfg.Owner,
		policyCache:    make(map[c.MachineID]CachedPeerPolicy),
		peerOwners:     make(map[c.MachineID]c.UserID),
		tasks:          make(map[c.TaskID]*activeTask),
		agents:         make(map[string]*subAgent),
		subagentMCP:    make(map[string]subagentEntry),
		consoles:       make(map[c.ConsoleID]*daemonConsole),
		pendingCalls:   make(map[c.ToolCallID]chan c.CallResponse),
		pendingMesh:    make(map[c.MessageID]chan c.MeshResponse),
		pendingConfirm: make(map[c.ConfirmID]chan c.ConfirmResult),
		cachedProjs:    make(map[c.ProjectID]bool),
	}
	d.initPeerPolicyState()
	return d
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

// ToolSpecs returns the normative MCP tool surface exposed to the local
// authority agent.
func (d *Daemon) ToolSpecs() []c.ToolSpec {
	return c.ToolSpecs
}

func jitteredBackoff(base time.Duration) time.Duration {
	if base <= 0 {
		return time.Second
	}
	half := base / 2
	if half <= 0 {
		return base
	}
	return half + time.Duration(rand.Int64N(int64(base)))
}

func asContractErr(err error) *c.Error {
	if err == nil {
		return nil
	}
	var ce *c.Error
	if errors.As(err, &ce) {
		return ce
	}
	return c.Errorf(c.CodeInternal, "%v", err)
}
