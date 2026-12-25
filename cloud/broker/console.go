package broker

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	c "github.com/machine-mesh/mesh/contracts"
)

const (
	maxConsolesPerMachine = 4
	maxConsolesGlobal     = 32
	consoleIdleTTL        = 10 * time.Minute
	consoleOpenTimeout    = 10 * time.Second
)

type consoleRelay struct {
	id           c.ConsoleID
	machine      c.MachineID
	targetSessID string
	openedCh     chan c.ConsoleOpened
	outCh        chan c.Envelope
	closedCh     chan struct{}
	closeOnce    sync.Once

	mu         sync.Mutex
	lastActive time.Time
	inBytes    int64
	outBytes   int64
}

func (cr *consoleRelay) touch(now time.Time) {
	cr.mu.Lock()
	cr.lastActive = now
	cr.mu.Unlock()
}

func (cr *consoleRelay) addBytes(in, out int64, now time.Time) {
	cr.mu.Lock()
	cr.inBytes += in
	cr.outBytes += out
	cr.lastActive = now
	cr.mu.Unlock()
}

func (cr *consoleRelay) byteTotals() (int64, int64) {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	return cr.inBytes, cr.outBytes
}

func (cr *consoleRelay) isIdle(now time.Time) bool {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	return now.Sub(cr.lastActive) >= consoleIdleTTL
}

func (cr *consoleRelay) close(exitReason string) {
	cr.closeOnce.Do(func() {
		if exitReason != "" {
			if env, err := c.NewEnvelope(c.MsgConsoleExit, c.ConsoleExit{
				Session:  cr.id,
				ExitCode: -1,
				Error:    exitReason,
			}); err == nil {
				select {
				case cr.outCh <- env:
				default:
				}
			}
		}
		close(cr.closedCh)
	})
}

func (r *Router) sweepIdleConsoles() {
	now := r.deps.Clock.Now()
	r.mu.Lock()
	var stale []*consoleRelay
	for id, cr := range r.consoles {
		if cr.isIdle(now) {
			stale = append(stale, cr)
			delete(r.consoles, id)
		}
	}
	r.mu.Unlock()

	for _, cr := range stale {
		cr.close("idle timeout")
	}
}

func (r *Router) closeConsolesForMachine(mid c.MachineID, sessID string, reason string) {
	r.mu.Lock()
	var victims []*consoleRelay
	for id, cr := range r.consoles {
		if cr.machine == mid && (sessID == "" || cr.targetSessID == sessID) {
			victims = append(victims, cr)
			delete(r.consoles, id)
		}
	}
	r.mu.Unlock()

	for _, cr := range victims {
		cr.close(reason)
	}
}

func (r *Router) unregisterConsole(id c.ConsoleID) {
	r.mu.Lock()
	cr := r.consoles[id]
	if cr != nil {
		delete(r.consoles, id)
	}
	r.mu.Unlock()
	if cr != nil {
		cr.close("")
	}
}

func (r *Router) routeConsoleFrame(from c.MachineID, sessCtx context.Context, env c.Envelope) {
	var sid c.ConsoleID
	switch env.Type {
	case c.MsgConsoleOpened:
		var msg c.ConsoleOpened
		if env.Decode(&msg) != nil {
			return
		}
		r.mu.RLock()
		cr := r.consoles[msg.Session]
		r.mu.RUnlock()
		if cr != nil && cr.machine == from {
			select {
			case cr.openedCh <- msg:
			default:
			}
		}
		return
	case c.MsgConsoleData:
		var msg c.ConsoleData
		if env.Decode(&msg) != nil || msg.Stream == "in" {
			return
		}
		sid = msg.Session
	case c.MsgConsoleAck:
		var msg c.ConsoleAck
		if env.Decode(&msg) != nil {
			return
		}
		sid = msg.Session
	case c.MsgConsoleExit:
		var msg c.ConsoleExit
		if env.Decode(&msg) != nil {
			return
		}
		sid = msg.Session
	default:
		return
	}

	r.mu.RLock()
	cr := r.consoles[sid]
	r.mu.RUnlock()
	if cr == nil || cr.machine != from {
		return
	}
	// Never block the machine readLoop on a slow console client (otherwise heartbeats
	// starve and running tasks expire into outcome_unknown). Drop slow console relays.
	select {
	case cr.outCh <- env:
	case <-cr.closedCh:
	case <-sessCtx.Done():
	default:
		r.unregisterConsole(sid)
		cr.close("console client too slow")
	}
}

// ServeConsoleAttach authenticates, authorizes, opens, and relays a full-duplex
// WebSocket console stream to target machine on actor's behalf.
func (s *Server) ServeConsoleAttach(w http.ResponseWriter, r *http.Request, actor c.User) {
	ctx := r.Context()
	q := r.URL.Query()
	targetID := c.MachineID(strings.TrimSpace(q.Get("machine")))
	if targetID == "" {
		writeHTTPError(w, c.Errorf(c.CodeInvalidArgument, "machine query param required"))
		return
	}
	cols, _ := strconv.Atoi(q.Get("cols"))
	rows, _ := strconv.Atoi(q.Get("rows"))

	if s.deps.Dir == nil {
		writeHTTPError(w, c.Errorf(c.CodeInternal, "directory not configured"))
		return
	}
	target, err := s.deps.Dir.Machine(ctx, targetID)
	if err != nil {
		writeHTTPError(w, toContractError(err))
		return
	}
	if target.Revoked || !c.CanDispatch(actor, target) {
		s.auditConsoleAuthDenied(actor, target.ID, "machine access denied")
		writeHTTPError(w, c.Errorf(c.CodeDenied, "user %s may not attach console on %s", actor.ID, target.ID))
		return
	}
	if actor.ID != target.Owner && actor.Role != c.RoleAdmin {
		s.auditConsoleAuthDenied(actor, target.ID, "only machine owner or admin may attach interactive console")
		writeHTTPError(w, c.Errorf(c.CodeDenied, "only machine owner or admin may attach interactive console"))
		return
	}
	if actor.ID != target.Owner && s.deps.Confirm != nil {
		res, cErr := s.deps.Confirm.RequestConfirm(ctx, c.ConfirmRequest{
			Confirm: c.NewConfirmID(),
			Tool:    "console_attach",
			Summary: fmt.Sprintf("Allow %s to attach interactive console on %s?", actor.Name, target.Name),
		}, c.Task{CreatedBy: actor.ID}, target)
		if cErr != nil || !res.Approved {
			s.auditConsoleAuthDenied(actor, target.ID, "console attach confirmation denied")
			writeHTTPError(w, c.Errorf(c.CodeDenied, "console attach confirmation denied"))
			return
		}
	}

	s.core.sweepIdleConsoles()
	sid := c.NewConsoleID()
	targetSess, relay, regErr := s.core.reserveConsoleRelay(sid, targetID)
	if regErr != nil {
		writeHTTPError(w, regErr)
		return
	}

	clientConn, err := websocket.Accept(w, r, nil)
	if err != nil {
		s.core.unregisterConsole(sid)
		return
	}
	clientConn.SetReadLimit(maxReadLimit)
	defer clientConn.CloseNow()

	openEnv, err := c.NewEnvelope(c.MsgConsoleOpen, c.ConsoleOpen{
		Session:    sid,
		Target:     targetID,
		OnBehalfOf: actor.ID,
		Shell:      strings.TrimSpace(q.Get("shell")),
		Cwd:        strings.TrimSpace(q.Get("cwd")),
		Cols:       cols,
		Rows:       rows,
	})
	if err != nil {
		s.core.unregisterConsole(sid)
		return
	}
	if err := targetSess.enqueue(ctx, openEnv); err != nil {
		s.core.unregisterConsole(sid)
		return
	}

	openTimer := time.NewTimer(consoleOpenTimeout)
	var opened c.ConsoleOpened
	select {
	case opened = <-relay.openedCh:
		openTimer.Stop()
	case <-targetSess.ctx.Done():
		openTimer.Stop()
		s.core.unregisterConsole(sid)
		return
	case <-ctx.Done():
		openTimer.Stop()
		s.core.unregisterConsole(sid)
		return
	case <-openTimer.C:
		s.core.unregisterConsole(sid)
		return
	}
	if opened.Error != nil {
		if errEnv, eErr := c.NewEnvelope(c.MsgError, opened.Error); eErr == nil {
			_ = wsjson.Write(ctx, clientConn, errEnv)
		}
		s.core.unregisterConsole(sid)
		return
	}

	s.auditConsoleEvent(c.AuditConsoleOpen, actor, targetID, "session="+string(sid))
	inB, outB, gotTargetExit := s.pumpConsoleRelay(ctx, clientConn, targetSess, relay)
	if !gotTargetExit {
		if closeEnv, cErr := c.NewEnvelope(c.MsgConsoleClose, c.ConsoleClose{Session: sid, Reason: "client closed"}); cErr == nil {
			closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = targetSess.enqueue(closeCtx, closeEnv)
			cancel()
		}
	}
	s.core.unregisterConsole(sid)
	s.auditConsoleEvent(c.AuditConsoleClose, actor, targetID, fmt.Sprintf("session=%s in_bytes=%d out_bytes=%d", sid, inB, outB))
}

func (r *Router) reserveConsoleRelay(sid c.ConsoleID, targetID c.MachineID) (*session, *consoleRelay, *c.Error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, nil, c.Errorf(c.CodeUnavailable, "broker closing")
	}
	sess := r.sessions[targetID]
	if sess == nil {
		return nil, nil, c.Errorf(c.CodeMachineOffline, "machine %s is offline", targetID)
	}
	if len(r.consoles) >= maxConsolesGlobal {
		return nil, nil, c.Errorf(c.CodeQuotaExceeded, "global console session limit (%d) reached", maxConsolesGlobal)
	}
	perMachine := 0
	for _, cr := range r.consoles {
		if cr.machine == targetID {
			perMachine++
		}
	}
	if perMachine >= maxConsolesPerMachine {
		return nil, nil, c.Errorf(c.CodeQuotaExceeded, "machine console limit (%d) reached", maxConsolesPerMachine)
	}
	relay := &consoleRelay{
		id:           sid,
		machine:      targetID,
		targetSessID: sess.sessionID,
		openedCh:     make(chan c.ConsoleOpened, 1),
		outCh:        make(chan c.Envelope, 64),
		closedCh:     make(chan struct{}),
		lastActive:   r.deps.Clock.Now(),
	}
	r.consoles[sid] = relay
	return sess, relay, nil
}

func (s *Server) pumpConsoleRelay(
	parentCtx context.Context,
	clientConn *websocket.Conn,
	targetSess *session,
	relay *consoleRelay,
) (inBytes, outBytes int64, gotTargetExit bool) {
	pumpCtx, cancel := context.WithCancel(parentCtx)
	defer cancel()

	var targetExited atomic.Bool
	var wg sync.WaitGroup
	wg.Add(2)

	// Client -> Target
	go func() {
		defer wg.Done()
		defer cancel()
		for {
			var env c.Envelope
			if err := wsjson.Read(pumpCtx, clientConn, &env); err != nil {
				return
			}
			now := s.deps.Clock.Now()
			var forward c.Envelope
			var err error
			switch env.Type {
			case c.MsgConsoleData:
				var dt c.ConsoleData
				if env.Decode(&dt) != nil || len(dt.Data) > c.MaxConsoleFrameBytes {
					return
				}
				dt.Session = relay.id
				dt.Stream = "in"
				relay.addBytes(int64(len(dt.Data)), 0, now)
				if s.deps.Metrics != nil {
					s.deps.Metrics.ObserveThroughput("cloud", int64(len(dt.Data)), 0, 1, 0)
				}
				forward, err = c.NewEnvelope(c.MsgConsoleData, dt)
			case c.MsgConsoleResize:
				var rsz c.ConsoleResize
				if env.Decode(&rsz) != nil {
					return
				}
				rsz.Session = relay.id
				relay.touch(now)
				forward, err = c.NewEnvelope(c.MsgConsoleResize, rsz)
			case c.MsgConsoleAck:
				var ack c.ConsoleAck
				if env.Decode(&ack) != nil {
					return
				}
				ack.Session = relay.id
				relay.touch(now)
				forward, err = c.NewEnvelope(c.MsgConsoleAck, ack)
			case c.MsgConsoleClose:
				var cl c.ConsoleClose
				_ = env.Decode(&cl)
				cl.Session = relay.id
				if fwd, fErr := c.NewEnvelope(c.MsgConsoleClose, cl); fErr == nil {
					_ = targetSess.enqueue(pumpCtx, fwd)
				}
				return
			default:
				continue
			}
			if err != nil || targetSess.enqueue(pumpCtx, forward) != nil {
				return
			}
		}
	}()

	// Target -> Client
	go func() {
		defer wg.Done()
		defer cancel()
		for {
			select {
			case env := <-relay.outCh:
				now := s.deps.Clock.Now()
				if env.Type == c.MsgConsoleData {
					var dt c.ConsoleData
					if env.Decode(&dt) == nil {
						relay.addBytes(0, int64(len(dt.Data)), now)
						if s.deps.Metrics != nil {
							s.deps.Metrics.ObserveThroughput("cloud", 0, int64(len(dt.Data)), 0, 1)
						}
					}
				} else {
					relay.touch(now)
				}
				wCtx, wCancel := context.WithTimeout(pumpCtx, 5*time.Second)
				err := wsjson.Write(wCtx, clientConn, env)
				wCancel()
				if err != nil {
					return
				}
				if env.Type == c.MsgConsoleExit {
					targetExited.Store(true)
					return
				}
			case <-relay.closedCh:
				drainConsoleOut(clientConn, relay)
				targetExited.Store(true)
				return
			case <-targetSess.ctx.Done():
				if !drainConsoleOut(clientConn, relay) {
					if exEnv, eErr := c.NewEnvelope(c.MsgConsoleExit, c.ConsoleExit{
						Session: relay.id, ExitCode: -1, Error: "machine disconnected",
					}); eErr == nil {
						wCtx, wCancel := context.WithTimeout(context.Background(), 2*time.Second)
						_ = wsjson.Write(wCtx, clientConn, exEnv)
						wCancel()
					}
				}
				targetExited.Store(true)
				return
			case <-pumpCtx.Done():
				return
			}
		}
	}()

	wg.Wait()
	inB, outB := relay.byteTotals()
	return inB, outB, targetExited.Load()
}

func drainConsoleOut(clientConn *websocket.Conn, relay *consoleRelay) bool {
	sentExit := false
	for {
		select {
		case env := <-relay.outCh:
			wCtx, wCancel := context.WithTimeout(context.Background(), 2*time.Second)
			err := wsjson.Write(wCtx, clientConn, env)
			wCancel()
			if err != nil {
				return sentExit
			}
			if env.Type == c.MsgConsoleExit {
				sentExit = true
			}
		default:
			return sentExit
		}
	}
}

func (s *Server) auditConsoleAuthDenied(actor c.User, target c.MachineID, detail string) {
	s.core.recordAudit(context.Background(), c.AuditEvent{
		Kind:       c.AuditAuthDenied,
		Actor:      string(actor.ID),
		OnBehalfOf: actor.ID,
		Target:     target,
		Tool:       "console_attach",
		Allowed:    false,
		Code:       c.CodeDenied,
		Detail:     truncateString(detail, c.MaxAuditDetail),
	})
}

func (s *Server) auditConsoleEvent(kind c.AuditKind, actor c.User, target c.MachineID, detail string) {
	s.core.recordAudit(context.Background(), c.AuditEvent{
		Kind:       kind,
		Actor:      string(actor.ID),
		OnBehalfOf: actor.ID,
		Target:     target,
		Tool:       "console_attach",
		Allowed:    true,
		Detail:     truncateString(detail, c.MaxAuditDetail),
	})
}
