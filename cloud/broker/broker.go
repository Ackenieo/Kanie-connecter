// Package broker manages outbound-only machine WebSocket sessions
// (GET /v1/machine/connect), heartbeats, task offer fan-out, authorized
// cross-machine tool routing (mesh_machine_call), and the emergency kill switch.
//
// Owner: Broker Agent (cloud/identity + cloud/broker).
// Memory budget on 2C2G: <= 50 MiB at 100 connected machines.
package broker

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/coder/websocket"
	c "github.com/machine-mesh/mesh/contracts"
)

const (
	outboundQueueCap = 64
	maxReadLimit     = 256 << 10
	handshakeTimeout = 10 * time.Second
	defaultCallTTL   = 60 * time.Second
)

// Deps bundles the collaborators injected by cmd/meshd.
type Deps struct {
	Dir            c.Directory
	Tasks          c.TaskService
	Mem            c.Memory
	Audit          c.AuditSink
	Clock          c.Clock
	Grants         c.GrantStore
	Confirm        c.ConfirmGate
	VCS            c.VCSAdmin
	BootKey        c.BootKeyService
	Xfer           c.TransferService
	Workflows      c.WorkflowService
	Snippets       c.SnippetStore
	Metrics        *c.MetricsRegistry
	STUNServers    []string
	TunnelIdleTTL  time.Duration
	OnTaskProgress func(ctx context.Context, taskID c.TaskID, text string)
	OnTaskTerminal func(ctx context.Context, task c.Task)
}

// Router implements contracts.Broker over active machine WebSocket sessions.
type Router struct {
	deps         Deps
	ticketSigner *ticketSigner

	mu            sync.RWMutex
	sessions      map[c.MachineID]*session
	pending       map[c.ToolCallID]*pendingCall
	pendingXfer   map[c.TransferID]*pendingXfer
	pendingOffers map[c.TunnelID]*pendingTunnelOffer
	natInfo       map[c.MachineID]c.TunnelNatReport
	activeTunnels map[c.TunnelID]*signaledTunnel
	waiters       map[c.TaskID][]chan struct{}
	consoles      map[c.ConsoleID]*consoleRelay
	closed        bool

	wg sync.WaitGroup
}

var _ c.Broker = (*Router)(nil)

// NewRouter constructs a real WebSocket-backed Broker router.
func NewRouter(deps Deps) *Router {
	if deps.Clock == nil {
		deps.Clock = c.SystemClock{}
	}
	return &Router{
		deps:          deps,
		ticketSigner:  newTicketSigner(),
		sessions:      make(map[c.MachineID]*session),
		pending:       make(map[c.ToolCallID]*pendingCall),
		pendingXfer:   make(map[c.TransferID]*pendingXfer),
		pendingOffers: make(map[c.TunnelID]*pendingTunnelOffer),
		natInfo:       make(map[c.MachineID]c.TunnelNatReport),
		activeTunnels: make(map[c.TunnelID]*signaledTunnel),
		waiters:       make(map[c.TaskID][]chan struct{}),
		consoles:      make(map[c.ConsoleID]*consoleRelay),
	}
}

// Online reports whether machine m currently has an active control session.
func (r *Router) Online(m c.MachineID) bool {
	r.mu.RLock()
	_, ok := r.sessions[m]
	r.mu.RUnlock()
	return ok
}

// Send delivers an envelope to machine m or returns CodeMachineOffline / CodeUnavailable.
func (r *Router) Send(ctx context.Context, m c.MachineID, env c.Envelope) error {
	r.mu.RLock()
	sess := r.sessions[m]
	r.mu.RUnlock()
	if sess == nil {
		return c.Errorf(c.CodeMachineOffline, "machine %s is offline", m)
	}
	return sess.enqueue(ctx, env)
}

// Revoke disconnects machine id immediately and pushes MsgKill on best effort.
func (r *Router) Revoke(id c.MachineID, reason string) {
	if reason == "" {
		reason = "machine revoked"
	}
	r.mu.Lock()
	sess := r.sessions[id]
	if sess != nil {
		delete(r.sessions, id)
	}
	r.mu.Unlock()

	if sess != nil {
		r.closeConsolesForMachine(id, "", reason)
		env, err := c.NewEnvelope(c.MsgKill, c.Kill{Reason: reason})
		if err == nil {
			sess.sendKill(env)
		} else {
			sess.close(websocket.StatusPolicyViolation, reason)
		}
		r.failPendingForSession(id, sess.sessionID)
	}
	r.closeTunnelsForMachine(id, reason)

	if r.deps.Audit != nil {
		_ = r.deps.Audit.Append(context.Background(), c.AuditEvent{
			Kind:    c.AuditMachineRevoked,
			Actor:   string(id),
			Machine: id,
			Allowed: true,
			Detail:  truncateString(reason, c.MaxAuditDetail),
		})
	}
}

// NotifyOffer pushes MsgTaskOffer to eligible online machines.
func (r *Router) NotifyOffer(ctx context.Context, task c.Task) {
	offer := c.TaskOffer{
		Task:    task.ID,
		Project: task.Project,
		Summary: taskOfferSummary(task),
	}
	env, err := c.NewEnvelope(c.MsgTaskOffer, offer)
	if err != nil {
		return
	}

	if task.TargetMachine != "" {
		_ = r.Send(ctx, task.TargetMachine, env)
		return
	}

	r.mu.RLock()
	candidates := make([]*session, 0, len(r.sessions))
	for _, s := range r.sessions {
		candidates = append(candidates, s)
	}
	r.mu.RUnlock()
	if len(candidates) == 0 || r.deps.Dir == nil {
		return
	}

	user, err := r.deps.Dir.User(ctx, task.CreatedBy)
	if err != nil {
		return
	}
	for _, sess := range candidates {
		m, err := r.deps.Dir.Machine(ctx, sess.machineID)
		if err != nil {
			continue
		}
		if !c.CanDispatch(user, m) {
			continue
		}
		caps := m.Capabilities
		if len(caps) == 0 {
			caps = sess.capabilities()
		}
		if !hasAllCaps(caps, task.RequiredCaps) {
			continue
		}
		if task.Client != "" && !c.MachineSupportsClient(m, task.Client) {
			continue
		}
		_ = sess.enqueue(ctx, env)
	}
}

// CancelTask sends MsgTaskCancel to machine for task.
func (r *Router) CancelTask(ctx context.Context, machine c.MachineID, task c.TaskID, reason string) error {
	env, err := c.NewEnvelope(c.MsgTaskCancel, c.TaskCancel{Task: task, Reason: reason})
	if err != nil {
		return c.Errorf(c.CodeInternal, "encode task cancel")
	}
	return r.Send(ctx, machine, env)
}

// Close terminates all active sessions and waits for background goroutines.
func (r *Router) Close() {
	r.mu.Lock()
	r.closed = true
	sessions := make([]*session, 0, len(r.sessions))
	for id, s := range r.sessions {
		sessions = append(sessions, s)
		delete(r.sessions, id)
	}
	consoles := make([]*consoleRelay, 0, len(r.consoles))
	for id, cr := range r.consoles {
		consoles = append(consoles, cr)
		delete(r.consoles, id)
	}
	r.mu.Unlock()

	for _, cr := range consoles {
		cr.close("server shutting down")
	}
	for _, s := range sessions {
		s.close(websocket.StatusGoingAway, "server shutting down")
	}
	r.wg.Wait()
}

// Server wraps a contracts.Broker and exposes GET /v1/machine/connect.
type Server struct {
	deps   Deps
	router c.Broker
	core   *Router
}

// NewServer constructs a broker HTTP server. If router is nil, an internal
// *Router is created from deps.
func NewServer(deps Deps, router c.Broker) *Server {
	if deps.Clock == nil {
		deps.Clock = c.SystemClock{}
	}
	var core *Router
	if router == nil {
		core = NewRouter(deps)
		router = core
	} else if r, ok := router.(*Router); ok {
		core = r
	} else {
		core = NewRouter(deps)
	}
	return &Server{deps: deps, router: router, core: core}
}

func (s *Server) Broker() c.Broker { return s.router }

// Revoke delegates machine revocation to the session router.
func (s *Server) Revoke(id c.MachineID, reason string) {
	s.core.Revoke(id, reason)
}

// NotifyOffer delegates task offer fan-out to the session router.
func (s *Server) NotifyOffer(ctx context.Context, task c.Task) {
	s.core.NotifyOffer(ctx, task)
}

// CancelTask sends a task cancel control frame to machine.
func (s *Server) CancelTask(ctx context.Context, machine c.MachineID, task c.TaskID, reason string) error {
	if s.router != s.core {
		env, err := c.NewEnvelope(c.MsgTaskCancel, c.TaskCancel{Task: task, Reason: reason})
		if err != nil {
			return c.Errorf(c.CodeInternal, "encode task cancel")
		}
		if s.core.Online(machine) {
			return s.core.CancelTask(ctx, machine, task, reason)
		}
		return s.router.Send(ctx, machine, env)
	}
	return s.core.CancelTask(ctx, machine, task, reason)
}

// BroadcastBootKey pushes a new startup private key to all online machines.
func (s *Server) BroadcastBootKey(ctx context.Context, bundle c.BootKeyBundle) int {
	return s.core.BroadcastBootKey(ctx, bundle)
}

// OnPeerRulesChanged re-evaluates active P2P tunnels after PeerRule updates.
func (s *Server) OnPeerRulesChanged(ctx context.Context) {
	s.core.OnPeerRulesChanged(ctx)
}

// RouterCore exposes read-only metrics/status hooks for cmd/meshd.
func (s *Server) RouterCore() *Router { return s.core }

// Close stops all active sessions managed by the server.
func (s *Server) Close() {
	s.core.Close()
}

// RegisterRoutes mounts GET /v1/machine/connect on mux.
func (s *Server) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/machine/connect", s.handleConnect)
}

func taskOfferSummary(task c.Task) string {
	return truncateString(task.Prompt, 256)
}

func hasAllCaps(have, req []string) bool {
	for _, need := range req {
		if !slices.Contains(have, need) {
			return false
		}
	}
	return true
}

func truncateString(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	return s[:maxBytes]
}

func toContractError(err error) *c.Error {
	if err == nil {
		return nil
	}
	var ce *c.Error
	if errors.As(err, &ce) {
		return ce
	}
	return c.Errorf(c.CodeInternal, "%s", err.Error())
}
