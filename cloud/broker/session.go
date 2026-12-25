package broker

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	c "github.com/machine-mesh/mesh/contracts"
)

type outboundMsg struct {
	env     c.Envelope
	written chan error
}

type session struct {
	machineID c.MachineID
	sessionID string
	conn      *websocket.Conn
	ctx       context.Context
	cancel    context.CancelFunc
	out       chan outboundMsg
	killCh    chan c.Envelope
	wg        sync.WaitGroup
	closeOnce sync.Once

	metaMu        sync.RWMutex
	caps          []string
	clientCatalog []c.ClientCapability
	tools         []string
	runningCount  int
}

func newSession(m c.Machine, hello c.Hello, conn *websocket.Conn) *session {
	ctx, cancel := context.WithCancel(context.Background())
	caps := slices.Clone(m.Capabilities)
	if hello.Capabilities != nil {
		caps = slices.Clone(hello.Capabilities)
	}
	catalog := c.BoundClientCatalog(m.ClientCatalog)
	if len(hello.ClientCatalog) > 0 {
		catalog = c.BoundClientCatalog(hello.ClientCatalog)
	}
	tools := slices.Clone(m.Tools)
	if hello.Tools != nil {
		tools = slices.Clone(hello.Tools)
	}
	return &session{
		machineID:     m.ID,
		sessionID:     string(c.NewMessageID()),
		conn:          conn,
		ctx:           ctx,
		cancel:        cancel,
		out:           make(chan outboundMsg, outboundQueueCap),
		killCh:        make(chan c.Envelope, 1),
		caps:          caps,
		clientCatalog: catalog,
		tools:         tools,
		runningCount:  len(hello.Running),
	}
}

func (s *session) capabilities() []string {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	return slices.Clone(s.caps)
}

func (s *session) setRunningCount(n int) {
	s.metaMu.Lock()
	s.runningCount = n
	s.metaMu.Unlock()
}

func (s *session) getRunningCount() int {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	return s.runningCount
}

func (s *session) close(code websocket.StatusCode, reason string) {
	s.closeOnce.Do(func() {
		s.cancel()
		_ = s.conn.Close(code, reason)
	})
}

func (s *session) enqueue(ctx context.Context, env c.Envelope) error {
	return s.enqueueMsg(ctx, outboundMsg{env: env})
}

func (s *session) enqueueWithConfirm(ctx context.Context, env c.Envelope, written chan error) error {
	return s.enqueueMsg(ctx, outboundMsg{env: env, written: written})
}

func (s *session) enqueueMsg(ctx context.Context, msg outboundMsg) error {
	if s.ctx.Err() != nil {
		return c.Errorf(c.CodeMachineOffline, "machine %s is offline", s.machineID)
	}
	select {
	case s.out <- msg:
		return nil
	case <-s.ctx.Done():
		return c.Errorf(c.CodeMachineOffline, "machine %s disconnected", s.machineID)
	case <-ctx.Done():
		return c.Errorf(c.CodeUnavailable, "machine %s outbound queue full or cancelled", s.machineID)
	}
}

func (s *session) sendKill(env c.Envelope) {
	select {
	case s.killCh <- env:
	default:
		s.close(websocket.StatusPolicyViolation, "revoked")
	}
}

func (s *session) writerLoop() {
	defer func() {
		s.close(websocket.StatusNormalClosure, "writer stopped")
		for {
			select {
			case msg := <-s.out:
				if msg.written != nil {
					msg.written <- net.ErrClosed
				}
			default:
				return
			}
		}
	}()

	for {
		select {
		case env := <-s.killCh:
			s.writeKillAndClose(env)
			return
		default:
		}

		select {
		case <-s.ctx.Done():
			return
		case env := <-s.killCh:
			s.writeKillAndClose(env)
			return
		case msg := <-s.out:
			wCtx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
			err := wsjson.Write(wCtx, s.conn, msg.env)
			cancel()
			if msg.written != nil {
				msg.written <- err
			}
			if err != nil {
				s.close(websocket.StatusAbnormalClosure, "write failed")
				return
			}
		}
	}
}

func (s *session) writeKillAndClose(env c.Envelope) {
	wCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	// Best-effort delivery of MsgKill before closing the socket.
	_ = wsjson.Write(wCtx, s.conn, env)
	cancel()
	s.close(websocket.StatusPolicyViolation, "revoked")
}

func (s *Server) handleConnect(w http.ResponseWriter, r *http.Request) {
	tok, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok {
		writeHTTPError(w, c.Errorf(c.CodeUnauthenticated, "missing bearer token"))
		return
	}
	if s.deps.Dir == nil {
		writeHTTPError(w, c.Errorf(c.CodeInternal, "directory not configured"))
		return
	}
	m, err := s.deps.Dir.AuthenticateMachine(r.Context(), tok)
	if err != nil {
		writeHTTPError(w, toContractError(err))
		return
	}
	if m.Revoked {
		writeHTTPError(w, c.Errorf(c.CodeUnauthenticated, "machine %s is revoked", m.ID))
		return
	}

	clientKeyID := strings.TrimSpace(r.Header.Get(c.HeaderMachineKeyID))
	if s.deps.BootKey != nil {
		w.Header().Set(c.HeaderAuthMode, c.AuthModeBootKey)
	}

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	conn.SetReadLimit(maxReadLimit)

	if !s.authenticateBootKey(r.Context(), conn, m, clientKeyID) {
		return
	}

	helloCtx, helloCancel := context.WithTimeout(r.Context(), handshakeTimeout)
	var helloEnv c.Envelope
	err = wsjson.Read(helloCtx, conn, &helloEnv)
	helloCancel()
	if err != nil || helloEnv.Type != c.MsgHello {
		_ = conn.Close(websocket.StatusPolicyViolation, "expected hello frame")
		return
	}
	var hello c.Hello
	if err := helloEnv.Decode(&hello); err != nil {
		_ = conn.Close(websocket.StatusPolicyViolation, "invalid hello payload")
		return
	}
	if hello.Machine != "" && hello.Machine != m.ID {
		_ = conn.Close(websocket.StatusPolicyViolation, "machine id mismatch")
		return
	}

	if err := s.syncMachineMeta(r.Context(), m, hello); err != nil {
		_ = conn.Close(websocket.StatusPolicyViolation, "machine revoked or unavailable")
		return
	}
	publishedPolicy, pErr := s.syncHelloIdentityAndPolicy(r.Context(), m, hello)
	if pErr != nil {
		_ = conn.Close(websocket.StatusPolicyViolation, "peer policy or identity key rejected")
		return
	}
	// Re-verify revocation immediately before publishing the session so a concurrent
	// admin revoke during handshake cannot be resurrected.
	if fresh, fErr := s.deps.Dir.Machine(r.Context(), m.ID); fErr != nil || fresh.Revoked {
		_ = conn.Close(websocket.StatusPolicyViolation, "machine revoked")
		return
	}
	abandon, offers := s.loadHandshakeState(r.Context(), m.ID, hello.Running)
	welcomePolicies, welcomeOwners := s.loadWelcomePeerPolicies(r.Context())

	sess := newSession(m, hello, conn)
	s.core.mu.Lock()
	if s.core.closed {
		s.core.mu.Unlock()
		_ = conn.Close(websocket.StatusGoingAway, "server shutting down")
		return
	}
	old := s.core.sessions[m.ID]
	s.core.sessions[m.ID] = sess
	s.core.mu.Unlock()

	if old != nil {
		old.close(websocket.StatusNormalClosure, "replaced by new session")
	}

	s.core.wg.Add(1)
	sess.wg.Add(1)
	go func() {
		defer s.core.wg.Done()
		defer sess.wg.Done()
		sess.writerLoop()
	}()

	welcome := c.Welcome{
		Session:           sess.sessionID,
		Machine:           m.ID,
		Owner:             m.Owner,
		ServerTime:        s.deps.Clock.Now(),
		HeartbeatSeconds:  int(c.HeartbeatInterval.Seconds()),
		LeaseSeconds:      int(c.LeaseDuration.Seconds()),
		PendingOffers:     offers,
		STUNServers:       slices.Clone(s.deps.STUNServers),
		TicketVerifyPub:   s.core.TicketVerifyPub(),
		TunnelIdleSeconds: int(s.core.tunnelIdleTTL().Seconds()),
		PeerPolicies:      welcomePolicies,
		MachineOwners:     welcomeOwners,
		Abandon:           abandon,
	}
	if wEnv, err := c.NewEnvelope(c.MsgWelcome, welcome); err == nil {
		_ = sess.enqueue(sess.ctx, wEnv)
	}
	if publishedPolicy != nil {
		s.core.broadcastPeerPolicy(*publishedPolicy, m.Owner, m.ID)
		s.core.OnPeerRulesChanged(sess.ctx)
	}
	if s.deps.Audit != nil {
		_ = s.deps.Audit.Append(sess.ctx, c.AuditEvent{
			Kind:    c.AuditMachineConnect,
			Actor:   string(m.ID),
			Machine: m.ID,
			Allowed: true,
		})
	}

	s.core.wg.Add(1)
	defer s.core.wg.Done()
	s.readLoop(sess)
}

type runtimeMetaSyncer interface {
	SyncMachineRuntimeMeta(ctx context.Context, id c.MachineID, caps, tools []string, catalog []c.ClientCapability) error
}

func (s *Server) syncMachineMeta(ctx context.Context, m c.Machine, hello c.Hello) error {
	var (
		caps    []string
		tools   []string
		catalog []c.ClientCapability
		changed bool
	)
	if hello.Capabilities != nil {
		caps = slices.Clone(hello.Capabilities)
		changed = true
	}
	if len(hello.ClientCatalog) > 0 {
		catalog = c.BoundClientCatalog(hello.ClientCatalog)
		changed = true
	}
	if hello.Tools != nil {
		tools = slices.Clone(hello.Tools)
		changed = true
	}
	if !changed {
		fresh, err := s.deps.Dir.Machine(ctx, m.ID)
		if err != nil {
			return err
		}
		if fresh.Revoked {
			return c.Errorf(c.CodeUnauthenticated, "machine %s is revoked", m.ID)
		}
		return nil
	}
	if syncer, ok := s.deps.Dir.(runtimeMetaSyncer); ok {
		return syncer.SyncMachineRuntimeMeta(ctx, m.ID, caps, tools, catalog)
	}
	admin, ok := s.deps.Dir.(c.DirectoryAdmin)
	if !ok {
		return nil
	}
	fresh, err := s.deps.Dir.Machine(ctx, m.ID)
	if err != nil {
		return err
	}
	if fresh.Revoked {
		return c.Errorf(c.CodeUnauthenticated, "machine %s is revoked", m.ID)
	}
	if caps != nil {
		fresh.Capabilities = caps
	}
	if len(catalog) > 0 {
		fresh.ClientCatalog = catalog
	}
	if tools != nil {
		fresh.Tools = tools
	}
	return admin.UpdateMachine(ctx, fresh)
}

func (s *Server) loadHandshakeState(ctx context.Context, mid c.MachineID, running []c.RunningTask) ([]c.TaskID, []c.TaskOffer) {
	if s.deps.Tasks == nil {
		return nil, nil
	}
	var abandon []c.TaskID
	if ack, err := s.deps.Tasks.Renew(ctx, mid, running); err == nil {
		abandon = ack.Abandon
	}
	var offers []c.TaskOffer
	if tasks, err := s.deps.Tasks.Offers(ctx, mid); err == nil && len(tasks) > 0 {
		offers = make([]c.TaskOffer, 0, len(tasks))
		for _, t := range tasks {
			offers = append(offers, c.TaskOffer{
				Task:    t.ID,
				Project: t.Project,
				Summary: taskOfferSummary(t),
			})
		}
	}
	return abandon, offers
}

func (s *Server) readLoop(sess *session) {
	defer func() {
		s.core.closeConsolesForMachine(sess.machineID, sess.sessionID, "machine disconnected")
		sess.close(websocket.StatusNormalClosure, "session closed")
		sess.wg.Wait()

		s.core.mu.Lock()
		if s.core.sessions[sess.machineID] == sess {
			delete(s.core.sessions, sess.machineID)
		}
		s.core.mu.Unlock()

		s.core.failPendingForSession(sess.machineID, sess.sessionID)
		s.core.failPendingXfersForSession(sess.machineID, sess.sessionID)
		if s.deps.Audit != nil {
			aCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = s.deps.Audit.Append(aCtx, c.AuditEvent{
				Kind:    c.AuditMachineDisconnect,
				Actor:   string(sess.machineID),
				Machine: sess.machineID,
				Allowed: true,
			})
			cancel()
		}
	}()

	for {
		var env c.Envelope
		if err := wsjson.Read(sess.ctx, sess.conn, &env); err != nil {
			return
		}
		if s.deps.Metrics != nil {
			s.deps.Metrics.ObserveThroughput("cloud", int64(len(env.Payload)+64), 0, 1, 0)
		}
		s.dispatchFrame(sess, env)
	}
}

func (s *Server) dispatchFrame(sess *session, env c.Envelope) {
	switch env.Type {
	case c.MsgHeartbeat:
		s.handleHeartbeat(sess, env)
	case c.MsgTaskClaim:
		s.handleTaskClaim(sess, env)
	case c.MsgTaskStart:
		s.handleTaskStart(sess, env)
	case c.MsgTaskEvent:
		s.handleTaskEvent(sess, env)
	case c.MsgTaskResult:
		s.handleTaskResult(sess, env)
	case c.MsgCallReply:
		s.handleCallReply(sess, env)
	case c.MsgCallRequest:
		s.spawnSessionWork(sess, func() { s.handleCallRequest(sess, env) })
	case c.MsgMeshRequest:
		s.spawnSessionWork(sess, func() { s.handleMeshRequest(sess, env) })
	case c.MsgConfirmRequest:
		s.spawnSessionWork(sess, func() { s.handleConfirmRequest(sess, env) })
	case c.MsgConsoleOpened, c.MsgConsoleData, c.MsgConsoleAck, c.MsgConsoleExit:
		s.core.routeConsoleFrame(sess.machineID, sess.ctx, env)
	case c.MsgXferDone:
		s.handleXferDone(env)
	case c.MsgTunnelNatReport:
		s.handleTunnelNatReport(sess, env)
	case c.MsgTunnelOpen:
		s.spawnSessionWork(sess, func() { s.handleTunnelOpen(sess, env) })
	case c.MsgTunnelAnswer:
		s.handleTunnelAnswer(sess, env)
	case c.MsgTunnelPunchResult:
		s.handleTunnelPunchResult(sess, env)
	case c.MsgTunnelClose:
		s.handleTunnelClose(sess, env)
	case c.MsgTunnelAudit:
		s.handleTunnelAudit(sess, env)
	case c.MsgPeerPolicyPublish:
		s.spawnSessionWork(sess, func() { s.handlePeerPolicyPublish(sess, env) })
	case c.MsgPeerPolicySyncReq:
		s.spawnSessionWork(sess, func() { s.handlePeerPolicySyncReq(sess, env) })
	default:
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInvalidArgument, "unsupported message type %q", env.Type))
	}
}

func (s *Server) spawnSessionWork(sess *session, fn func()) {
	s.core.wg.Add(1)
	sess.wg.Add(1)
	go func() {
		defer s.core.wg.Done()
		defer sess.wg.Done()
		fn()
	}()
}

func (s *Server) handleHeartbeat(sess *session, env c.Envelope) {
	var hb c.Heartbeat
	if err := env.Decode(&hb); err != nil {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInvalidArgument, "invalid heartbeat payload"))
		return
	}
	sess.setRunningCount(len(hb.Running))
	if s.deps.Tasks == nil {
		s.sendReply(sess, env.ID, c.MsgHeartbeatAck, c.HeartbeatAck{Leases: map[c.TaskID]time.Time{}})
		return
	}
	ack, err := s.deps.Tasks.Renew(sess.ctx, sess.machineID, hb.Running)
	if err != nil {
		s.sendReplyError(sess, env.ID, toContractError(err))
		return
	}
	s.sendReply(sess, env.ID, c.MsgHeartbeatAck, ack)
}

func (s *Server) sendReply(sess *session, replyTo c.MessageID, typ c.MsgType, payload any) {
	env, err := c.NewEnvelope(typ, payload)
	if err != nil {
		return
	}
	env.ReplyTo = replyTo
	if s.deps.Metrics != nil {
		s.deps.Metrics.ObserveThroughput("cloud", 0, int64(len(env.Payload)+64), 0, 1)
	}
	_ = sess.enqueue(sess.ctx, env)
}

func (s *Server) sendReplyError(sess *session, replyTo c.MessageID, ce *c.Error) {
	s.sendReply(sess, replyTo, c.MsgError, ce)
}

func bearerToken(hdr string) (string, bool) {
	parts := strings.Fields(hdr)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") || parts[1] == "" {
		return "", false
	}
	return parts[1], true
}

func writeHTTPError(w http.ResponseWriter, ce *c.Error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(c.HTTPStatus(ce.Code))
	_ = json.NewEncoder(w).Encode(ce)
}
