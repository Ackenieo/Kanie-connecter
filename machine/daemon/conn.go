package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	c "github.com/machine-mesh/mesh/contracts"
)

var errKilled = errors.New("machine killed")

type wsSession struct {
	ws        *websocket.Conn
	writeCh   chan c.Envelope
	closed    chan struct{}
	closeOnce sync.Once
}

func newWSSession(ws *websocket.Conn) *wsSession {
	return &wsSession{
		ws:      ws,
		writeCh: make(chan c.Envelope, 256),
		closed:  make(chan struct{}),
	}
}

func (s *wsSession) close() {
	s.closeOnce.Do(func() {
		close(s.closed)
		_ = s.ws.Close(websocket.StatusNormalClosure, "closing")
	})
}

func (s *wsSession) enqueue(ctx context.Context, env c.Envelope) error {
	select {
	case <-s.closed:
		return c.Errorf(c.CodeUnavailable, "websocket closed")
	case <-ctx.Done():
		return c.Errorf(c.CodeCancelled, "send cancelled: %v", ctx.Err())
	case s.writeCh <- env:
		return nil
	}
}

func (s *wsSession) writeLoop(ctx context.Context) {
	defer s.close()
	for {
		select {
		case <-s.closed:
			return
		case <-ctx.Done():
			return
		case env := <-s.writeCh:
			b, err := json.Marshal(env)
			if err != nil {
				continue
			}
			wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err = s.ws.Write(wctx, websocket.MessageText, b)
			cancel()
			if err != nil {
				return
			}
		}
	}
}

// Run connects to meshd, maintains the outbound WebSocket loop with reconnects,
// runs the local MCP server, and drives claimed tasks until ctx is cancelled or
// MsgKill is received.
func (d *Daemon) Run(ctx context.Context) error {
	if d.cfg.CloudURL == "" {
		return c.Errorf(c.CodeInvalidArgument, "cloud url is required")
	}
	mcpStop, err := d.startMCPServer()
	if err != nil {
		return err
	}
	defer mcpStop()
	d.wireMetricsProviders()
	if err := d.startTunnelManager(ctx); err != nil {
		return err
	}
	defer d.stopTunnelManager()

	backoff := d.cfg.ReconnectBase
	for {
		if ctx.Err() != nil {
			d.cancelAllSessions("daemon shutdown")
			d.wg.Wait()
			return nil
		}
		if d.isKilled() {
			d.cancelAllSessions("killed")
			d.wg.Wait()
			return c.Errorf(c.CodeDenied, "machine revoked")
		}

		ws, httpStatus, needBootAuth, dialErr := d.dialCloud(ctx)
		if dialErr != nil {
			if ctx.Err() != nil {
				d.cancelAllSessions("daemon shutdown")
				d.wg.Wait()
				return nil
			}
			wait := jitteredBackoff(backoff)
			d.logDialFailure(dialErr, httpStatus, needBootAuth, wait)
			backoff = min(backoff*2, d.cfg.ReconnectMax)
			select {
			case <-ctx.Done():
				d.cancelAllSessions("daemon shutdown")
				d.wg.Wait()
				return nil
			case <-time.After(wait):
			}
			continue
		}

		connectedAt := d.clock.Now()
		err := d.serveConn(ctx, ws, needBootAuth)
		if errors.Is(err, errKilled) {
			d.cancelAllSessions("killed by cloud")
			d.wg.Wait()
			return c.Errorf(c.CodeDenied, "machine killed by cloud")
		}
		if ctx.Err() != nil {
			d.cancelAllSessions("daemon shutdown")
			d.wg.Wait()
			return nil
		}
		if d.clock.Now().Sub(connectedAt) >= d.cfg.ReconnectBase {
			backoff = d.cfg.ReconnectBase
		}
		wait := jitteredBackoff(backoff)
		d.logDisconnect(connectedAt, err, wait)
		backoff = min(backoff*2, d.cfg.ReconnectMax)
		select {
		case <-ctx.Done():
			d.cancelAllSessions("daemon shutdown")
			d.wg.Wait()
			return nil
		case <-time.After(wait):
		}
	}
}

func (d *Daemon) dialCloud(ctx context.Context) (*websocket.Conn, int, bool, error) {
	dialCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	hdr := http.Header{}
	if d.cfg.Token != "" {
		hdr.Set("Authorization", "Bearer "+d.cfg.Token)
	}
	if d.keys != nil {
		if keyID := d.keys.LatestKeyID(); keyID != "" {
			hdr.Set(c.HeaderMachineKeyID, keyID)
		}
	}
	ws, resp, err := websocket.Dial(dialCtx, d.cfg.CloudURL, &websocket.DialOptions{
		HTTPHeader: hdr,
		HTTPClient: d.cfg.HTTPClient,
	})
	var status int
	var needBootAuth bool
	if resp != nil {
		status = resp.StatusCode
		needBootAuth = resp.Header.Get(c.HeaderAuthMode) == c.AuthModeBootKey
	}
	return ws, status, needBootAuth, err
}

func (d *Daemon) serveConn(runCtx context.Context, ws *websocket.Conn, needBootAuth bool) error {
	ws.SetReadLimit(1 << 20)
	sess := newWSSession(ws)
	defer d.clearConn(sess)

	connCtx, connCancel := context.WithCancel(runCtx)
	var connWG sync.WaitGroup
	// WaitGroup must wait AFTER connCancel and sess.close unblock writeLoop/heartbeatLoop.
	defer connWG.Wait()
	defer sess.close()
	defer connCancel()

	if needBootAuth {
		if err := d.completeBootKeyHandshake(connCtx, ws); err != nil {
			return fmt.Errorf("boot-key handshake: %w", err)
		}
	}

	connWG.Add(1)
	go func() {
		defer connWG.Done()
		sess.writeLoop(connCtx)
	}()

	if err := d.sendHello(connCtx, sess); err != nil {
		return err
	}

	var hbOnce sync.Once
	for {
		_, data, err := ws.Read(connCtx)
		if err != nil {
			return err
		}
		var env c.Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			continue
		}
		if err := d.handleEnvelope(runCtx, connCtx, sess, &connWG, &hbOnce, env); err != nil {
			return err
		}
	}
}

func (d *Daemon) handleEnvelope(
	runCtx, connCtx context.Context,
	sess *wsSession,
	connWG *sync.WaitGroup,
	hbOnce *sync.Once,
	env c.Envelope,
) error {
	switch env.Type {
	case c.MsgWelcome:
		d.setConn(sess)
		var w c.Welcome
		if err := env.Decode(&w); err == nil {
			d.onWelcomeIdentity(w)
			d.logWelcomeConnected(w)
			d.onWelcomeTunnel(runCtx, w)
			d.abandonTasks(w.Abandon)
			hbOnce.Do(func() {
				interval := d.heartbeatInterval(w.HeartbeatSeconds)
				connWG.Add(1)
				go func() {
					defer connWG.Done()
					d.heartbeatLoop(connCtx, sess, interval)
				}()
			})
			d.claimOffers(connCtx, sess, w.PendingOffers)
		}
	case c.MsgHeartbeatAck:
		var ack c.HeartbeatAck
		if err := env.Decode(&ack); err == nil {
			d.abandonTasks(ack.Abandon)
		}
	case c.MsgTaskOffer:
		var offer c.TaskOffer
		if err := env.Decode(&offer); err == nil {
			d.claimOffers(connCtx, sess, []c.TaskOffer{offer})
		}
	case c.MsgTaskClaimed:
		var claimed c.TaskClaimed
		if err := env.Decode(&claimed); err == nil && claimed.Granted && claimed.Task != nil && claimed.Lease != nil {
			d.launchTask(runCtx, *claimed.Task, *claimed.Lease, claimed.Brief)
		}
	case c.MsgTaskCancel:
		var tc c.TaskCancel
		if err := env.Decode(&tc); err == nil {
			d.cancelTask(tc.Task, tc.Reason)
		}
	case c.MsgKill:
		d.logKilled()
		d.markKilled()
		return errKilled
	case c.MsgCallInvoke:
		var inv c.CallInvoke
		if err := env.Decode(&inv); err == nil {
			d.wg.Add(1)
			go func() {
				defer d.wg.Done()
				d.handleCallInvoke(runCtx, env.ID, inv)
			}()
		}
	case c.MsgCallResponse:
		var resp c.CallResponse
		if err := env.Decode(&resp); err == nil {
			d.deliverCallResponse(resp)
		}
	case c.MsgMeshResponse:
		var resp c.MeshResponse
		if err := env.Decode(&resp); err == nil {
			d.deliverMeshResponse(env.ReplyTo, resp)
		}
	case c.MsgBootKey:
		var bundle c.BootKeyBundle
		if err := env.Decode(&bundle); err == nil && d.keys != nil {
			if sErr := d.keys.SaveLatest(bundle); sErr != nil {
				d.logBootKeySaveErr(bundle.KeyID, sErr)
			}
		}
	case c.MsgConfirmResult:
		var res c.ConfirmResult
		if err := env.Decode(&res); err == nil {
			d.deliverConfirmResult(res)
		}
	case c.MsgConsoleOpen:
		var open c.ConsoleOpen
		if err := env.Decode(&open); err == nil {
			d.handleConsoleOpen(runCtx, env.ID, open)
		}
	case c.MsgConsoleData:
		var data c.ConsoleData
		if err := env.Decode(&data); err == nil {
			d.handleConsoleData(data)
		}
	case c.MsgConsoleResize:
		var rsz c.ConsoleResize
		if err := env.Decode(&rsz); err == nil {
			d.handleConsoleResize(rsz)
		}
	case c.MsgConsoleAck:
		var ack c.ConsoleAck
		if err := env.Decode(&ack); err == nil {
			d.handleConsoleAck(ack)
		}
	case c.MsgConsoleClose:
		var cl c.ConsoleClose
		if err := env.Decode(&cl); err == nil {
			d.handleConsoleClose(cl)
		}
	case c.MsgXferOffer:
		var offer c.XferOffer
		if err := env.Decode(&offer); err == nil {
			d.wg.Add(1)
			go func() {
				defer d.wg.Done()
				d.handleXferOffer(runCtx, offer)
			}()
		}
	case c.MsgTunnelOffer:
		var offer c.TunnelOffer
		if err := env.Decode(&offer); err == nil {
			if mgr := d.getTunnelManager(); mgr != nil {
				d.wg.Add(1)
				go func() {
					defer d.wg.Done()
					mgr.HandleOffer(runCtx, offer)
				}()
			}
		}
	case c.MsgTunnelPunchPlan:
		var plan c.TunnelPunchPlan
		if err := env.Decode(&plan); err == nil {
			if mgr := d.getTunnelManager(); mgr != nil {
				mgr.HandlePunchPlan(runCtx, plan)
			}
		}
	case c.MsgTunnelClose:
		var cl c.TunnelClose
		if err := env.Decode(&cl); err == nil {
			if mgr := d.getTunnelManager(); mgr != nil {
				mgr.HandleClose(cl)
			}
		}
	case c.MsgPeerPolicySync:
		var syncMsg c.PeerPolicySync
		if err := env.Decode(&syncMsg); err == nil {
			d.applyRemotePeerPolicies(syncMsg.Manifests, syncMsg.MachineOwners, nil)
		}
	case c.MsgPeerPolicyAck:
		var ack c.PeerPolicyAck
		if err := env.Decode(&ack); err == nil {
			d.logPeerPolicyAck(ack)
		}
	}
	return nil
}

func (d *Daemon) completeBootKeyHandshake(ctx context.Context, ws *websocket.Conn) error {
	hsCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	for step := 0; step < 3; step++ {
		_, data, err := ws.Read(hsCtx)
		if err != nil {
			return err
		}
		var env c.Envelope
		if err := json.Unmarshal(data, &env); err != nil {
			return err
		}
		switch env.Type {
		case c.MsgBootKey:
			var bundle c.BootKeyBundle
			if err := env.Decode(&bundle); err != nil {
				return err
			}
			if d.keys != nil {
				if err := d.keys.SaveLatest(bundle); err != nil {
					return err
				}
			}
		case c.MsgAuthChallenge:
			var ch c.BootKeyChallenge
			if err := env.Decode(&ch); err != nil {
				return err
			}
			if d.keys == nil {
				return c.Errorf(c.CodeUnauthenticated, "boot key store not configured")
			}
			plain, err := d.keys.DecryptChallenge(ch)
			if err != nil {
				return err
			}
			respEnv, err := c.NewEnvelope(c.MsgAuthResponse, c.AuthResponse{
				ChallengeID: ch.ChallengeID,
				Plaintext:   plain,
			})
			if err != nil {
				return err
			}
			b, err := json.Marshal(respEnv)
			if err != nil {
				return err
			}
			return ws.Write(hsCtx, websocket.MessageText, b)
		default:
			return c.Errorf(c.CodeUnauthenticated, "unexpected handshake frame %q", env.Type)
		}
	}
	return c.Errorf(c.CodeUnauthenticated, "boot key handshake did not complete")
}

func (d *Daemon) sendHello(ctx context.Context, sess *wsSession) error {
	d.mu.Lock()
	mid := d.cfg.MachineID
	projs := make([]c.ProjectID, 0, len(d.cachedProjs))
	for p := range d.cachedProjs {
		projs = append(projs, p)
	}
	d.mu.Unlock()

	mid, pub, proof, localPol := d.helloIdentityFields()
	env, err := c.NewEnvelope(c.MsgHello, c.Hello{
		Machine:        mid,
		AgentVersion:   d.cfg.AgentVersion,
		OS:             runtime.GOOS,
		Capabilities:   d.capabilities(),
		ClientCatalog:  c.BoundClientCatalog(d.cfg.ClientCatalog),
		Tools:          slices.Clone(c.LocalTools),
		Providers:      []string{d.prov.Name()},
		MaxTasks:       d.cfg.MaxTasks,
		CachedProjects: projs,
		Running:        d.runningTasks(),
		AuthPubKey:     pub,
		AuthKeyProof:   proof,
		PeerPolicy:     localPol,
	})
	if err != nil {
		return err
	}
	return sess.enqueue(ctx, env)
}

func (d *Daemon) heartbeatInterval(serverSec int) time.Duration {
	if d.cfg.HeartbeatInterval > 0 {
		return d.cfg.HeartbeatInterval
	}
	if serverSec > 0 {
		return time.Duration(serverSec) * time.Second
	}
	return c.HeartbeatInterval
}

func (d *Daemon) heartbeatLoop(ctx context.Context, sess *wsSession, interval time.Duration) {
	tk := time.NewTicker(interval)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-sess.closed:
			return
		case <-tk.C:
			running := d.runningTasks()
			load := float64(len(running)) / float64(max(d.cfg.MaxTasks, 1))
			if env, err := c.NewEnvelope(c.MsgHeartbeat, c.Heartbeat{
				Running: running,
				Load:    load,
			}); err == nil {
				_ = sess.enqueue(ctx, env)
			}
		}
	}
}

func (d *Daemon) claimOffers(ctx context.Context, sess *wsSession, offers []c.TaskOffer) {
	for _, offer := range offers {
		if !d.canClaim(offer.Task) {
			return
		}
		if env, err := c.NewEnvelope(c.MsgTaskClaim, c.TaskClaim{Task: offer.Task}); err == nil {
			_ = sess.enqueue(ctx, env)
		}
	}
}

func (d *Daemon) sendEnvelope(ctx context.Context, typ c.MsgType, payload any) error {
	env, err := c.NewEnvelope(typ, payload)
	if err != nil {
		return err
	}
	d.mu.Lock()
	sess := d.conn
	d.mu.Unlock()
	if sess == nil {
		return c.Errorf(c.CodeUnavailable, "daemon offline")
	}
	return sess.enqueue(ctx, env)
}

func (d *Daemon) sendEnvelopeWithID(ctx context.Context, typ c.MsgType, payload any, replyTo c.MessageID) (c.MessageID, error) {
	env, err := c.NewEnvelope(typ, payload)
	if err != nil {
		return "", err
	}
	env.ReplyTo = replyTo
	d.mu.Lock()
	sess := d.conn
	d.mu.Unlock()
	if sess == nil {
		return "", c.Errorf(c.CodeUnavailable, "daemon offline")
	}
	return env.ID, sess.enqueue(ctx, env)
}

func (d *Daemon) setConn(s *wsSession) {
	d.mu.Lock()
	d.conn = s
	d.mu.Unlock()
}

func (d *Daemon) clearConn(s *wsSession) {
	d.mu.Lock()
	if d.conn == s {
		d.conn = nil
	}
	var relays []*daemonConsole
	for id, dc := range d.consoles {
		if dc.remoteRelay {
			relays = append(relays, dc)
			delete(d.consoles, id)
		}
	}
	d.mu.Unlock()
	for _, dc := range relays {
		if dc.cancel != nil {
			dc.cancel()
		}
		_ = dc.sess.Close()
	}
}

func (d *Daemon) capabilities() []string {
	caps := []string{"os:" + runtime.GOOS, "provider:" + d.prov.Name()}
	for _, cliName := range d.cfg.AvailableCLIs {
		if t := strings.ToLower(strings.TrimSpace(cliName)); t != "" {
			capTag := "cli:" + t
			if !slices.Contains(caps, capTag) {
				caps = append(caps, capTag)
			}
		}
	}
	for _, ideName := range d.cfg.AvailableIDEs {
		if t := strings.ToLower(strings.TrimSpace(ideName)); t != "" {
			capTag := "ide:" + t
			if !slices.Contains(caps, capTag) {
				caps = append(caps, capTag)
			}
		}
	}
	for _, capName := range d.cfg.ExtraCaps {
		if t := strings.TrimSpace(capName); t != "" && !slices.Contains(caps, t) {
			caps = append(caps, t)
		}
	}
	return caps
}
