package tunnel

import (
	"context"
	"crypto/ed25519"
	"net"
	"slices"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

// HandleOffer caches the peer's cert/ticket authorization and replies with TunnelAnswer.
func (m *Manager) HandleOffer(ctx context.Context, offer c.TunnelOffer) {
	if m.cfg.Handlers.AuthorizePeerOffer != nil {
		if ok, reason := m.cfg.Handlers.AuthorizePeerOffer(offer.Caller); !ok {
			if m.cfg.Handlers.SendSignal != nil {
				_ = m.cfg.Handlers.SendSignal(ctx, c.MsgTunnelAnswer, c.TunnelAnswer{
					TunnelID: offer.TunnelID,
					Accepted: false,
					Reason:   reason,
				})
			}
			return
		}
	}
	now := m.clock.Now()
	m.mu.Lock()
	nat := m.natType
	mapped := slices.Clone(m.mappedAddrs)
	local := slices.Clone(m.localAddrs)
	delete(m.revokedPeers, offer.Caller)
	m.allowedPeers[offer.PeerCertSHA256] = allowedIncoming{
		peer:     offer.Caller,
		ticket:   offer.Ticket,
		tunnelID: offer.TunnelID,
		expires:  now.Add(2 * time.Minute),
	}
	m.mu.Unlock()

	m.store.PutPeer(CachedPeer{
		MachineID:      offer.Caller,
		LANAddrs:       slices.Clone(offer.PeerLocalAddrs),
		LastPublicAddr: firstAddr(offer.PeerAddrs),
		CertSHA256:     offer.PeerCertSHA256,
		NatType:        offer.PeerNatType,
		Ticket:         offer.Ticket,
		UpdatedAt:      now,
	})

	if m.cfg.Handlers.SendSignal != nil {
		_ = m.cfg.Handlers.SendSignal(ctx, c.MsgTunnelAnswer, c.TunnelAnswer{
			TunnelID:   offer.TunnelID,
			Accepted:   true,
			NatType:    nat,
			Mapped:     mapped,
			Local:      local,
			CertSHA256: m.cert.Fingerprint,
		})
	}
}

// HandlePunchPlan delivers the broker's punch instructions to either a waiting
// initiator or executes the responder punch concurrently.
func (m *Manager) HandlePunchPlan(ctx context.Context, plan c.TunnelPunchPlan) {
	m.mu.Lock()
	pp := m.pendingPlans[plan.TunnelID]
	m.mu.Unlock()
	if pp != nil {
		select {
		case pp.planCh <- plan:
		default:
		}
		return
	}
	if plan.Role == "responder" && plan.Strategy != c.StrategySkip {
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			m.executeResponderPunch(ctx, plan)
		}()
	}
}

func (m *Manager) executeResponderPunch(ctx context.Context, plan c.TunnelPunchPlan) {
	now := m.clock.Now()
	m.mu.Lock()
	delete(m.revokedPeers, plan.Peer)
	m.allowedPeers[plan.PeerCertSHA256] = allowedIncoming{
		peer:     plan.Peer,
		ticket:   plan.Ticket,
		tunnelID: plan.TunnelID,
		strategy: plan.Strategy,
		expires:  now.Add(2 * time.Minute),
	}
	m.mu.Unlock()

	m.store.PutPeer(CachedPeer{
		MachineID:      plan.Peer,
		LANAddrs:       slices.Clone(plan.PeerLocalAddrs),
		LastPublicAddr: firstAddr(plan.PeerAddrs),
		CertSHA256:     plan.PeerCertSHA256,
		Ticket:         plan.Ticket,
		UpdatedAt:      now,
	})

	timeout := time.Duration(plan.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = m.cfg.PunchTimeout
	}
	_, _ = PunchUDP(ctx, m.demux, plan.TunnelID, plan.Strategy, plan.PeerAddrs, plan.PeerLocalAddrs, timeout)
}

// AsyncEnsureTunnel triggers a non-blocking background hole punch to target.
func (m *Manager) AsyncEnsureTunnel(target c.MachineID, origin c.CallOrigin, task c.TaskID, epoch int64) {
	if m.HasActiveTunnel(target) || m.inCooldown(target) {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	if _, busy := m.inFlight[target]; busy {
		m.mu.Unlock()
		return
	}
	done := make(chan struct{})
	m.inFlight[target] = done
	m.mu.Unlock()

	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		defer func() {
			m.mu.Lock()
			delete(m.inFlight, target)
			m.mu.Unlock()
			close(done)
		}()
		ctx, cancel := context.WithTimeout(m.ctx, m.cfg.PunchTimeout+5*time.Second)
		defer cancel()
		_, _ = m.openTunnelViaCloud(ctx, target, origin, task, epoch)
	}()
}

// EnsureTunnel returns an active direct tunnel to target, punching synchronously
// up to timeout if needed. If cloud signaling is offline it attempts offline
// peer rediscovery using peers.json.
func (m *Manager) EnsureTunnel(ctx context.Context, target c.MachineID, origin c.CallOrigin, task c.TaskID, epoch int64, cloudOnline bool) (*peerTunnel, error) {
	if pt := m.getActive(target); pt != nil {
		return pt, nil
	}
	if m.inCooldown(target) {
		return nil, c.Errorf(c.CodeUnavailable, "tunnel to %s in cooldown", target)
	}
	if !cloudOnline {
		return m.EnsureTunnelOffline(ctx, target)
	}
	return m.openTunnelViaCloud(ctx, target, origin, task, epoch)
}

func (m *Manager) openTunnelViaCloud(ctx context.Context, target c.MachineID, origin c.CallOrigin, task c.TaskID, epoch int64) (*peerTunnel, error) {
	if m.cfg.Handlers.SendSignal == nil {
		return nil, c.Errorf(c.CodeUnavailable, "signaling unavailable")
	}
	tid := c.NewTunnelID()
	pp := &pendingPlan{planCh: make(chan c.TunnelPunchPlan, 1), peer: target}
	m.mu.Lock()
	m.pendingPlans[tid] = pp
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.pendingPlans, tid)
		m.mu.Unlock()
	}()

	if err := m.cfg.Handlers.SendSignal(ctx, c.MsgTunnelOpen, c.TunnelOpenRequest{
		TunnelID: tid,
		Target:   target,
		Origin:   origin,
		Task:     task,
		Epoch:    epoch,
	}); err != nil {
		return nil, err
	}

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var plan c.TunnelPunchPlan
	select {
	case plan = <-pp.planCh:
	case <-waitCtx.Done():
		m.markCooldown(target)
		return nil, c.Errorf(c.CodeUnavailable, "tunnel plan timeout")
	}
	if plan.Strategy == c.StrategySkip {
		m.markCooldown(target)
		return nil, c.Errorf(c.CodeUnavailable, "tunnel skipped: %s", plan.SkipReason)
	}

	m.mu.Lock()
	delete(m.revokedPeers, target)
	m.mu.Unlock()
	m.store.PutPeer(CachedPeer{
		MachineID:      target,
		LANAddrs:       slices.Clone(plan.PeerLocalAddrs),
		LastPublicAddr: firstAddr(plan.PeerAddrs),
		CertSHA256:     plan.PeerCertSHA256,
		Ticket:         plan.Ticket,
		UpdatedAt:      m.clock.Now(),
	})

	startPunch := m.clock.Now()
	timeout := time.Duration(plan.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = m.cfg.PunchTimeout
	}
	peerAddr, err := PunchUDP(ctx, m.demux, plan.TunnelID, plan.Strategy, plan.PeerAddrs, plan.PeerLocalAddrs, timeout)
	if err != nil {
		m.markCooldown(target)
		m.reportPunchResult(ctx, plan.TunnelID, target, false, "", plan.Strategy, 0, err.Error())
		return nil, c.Errorf(c.CodeUnavailable, "udp punch failed: %v", err)
	}

	dialCtx, dialCancel := context.WithTimeout(ctx, 5*time.Second)
	defer dialCancel()
	tlsCfg := BuildClientTLSConfig(m.cert, plan.PeerCertSHA256)
	conn, err := m.tr.Dial(dialCtx, peerAddr, tlsCfg, m.quicConfig())
	if err != nil {
		m.markCooldown(target)
		m.reportPunchResult(ctx, plan.TunnelID, target, false, "", plan.Strategy, 0, err.Error())
		return nil, c.Errorf(c.CodeUnavailable, "quic dial failed: %v", err)
	}
	rttMs := float64(m.clock.Now().Sub(startPunch)) / float64(time.Millisecond)
	pt := m.registerTunnel(target, plan.TunnelID, conn, plan.Strategy, "direct", plan.Ticket)
	pt.setRTT(rttMs)
	m.reportPunchResult(ctx, plan.TunnelID, target, true, peerAddr.String(), plan.Strategy, rttMs, "")
	return pt, nil
}

// EnsureTunnelOffline attempts to reconnect directly to a previously paired peer
// using persisted peers.json and optional LAN broadcast discovery while cloud is down.
func (m *Manager) EnsureTunnelOffline(ctx context.Context, target c.MachineID) (*peerTunnel, error) {
	if pt := m.getActive(target); pt != nil {
		return pt, nil
	}
	cached, ok := m.store.GetPeer(target)
	if !ok {
		return nil, c.Errorf(c.CodeUnavailable, "peer %s not in offline cache", target)
	}
	pub := ed25519.PublicKey(m.store.TicketVerifyPub())
	if err := c.VerifyPeerTicket(pub, cached.Ticket, m.clock.Now()); err != nil {
		return nil, err
	}

	var candidates []string
	candidates = append(candidates, cached.LANAddrs...)
	if cached.LastPublicAddr != "" {
		candidates = append(candidates, cached.LastPublicAddr)
	}

	tlsCfg := BuildClientTLSConfig(m.cert, cached.CertSHA256)
	for _, raw := range candidates {
		ua, err := net.ResolveUDPAddr("udp", raw)
		if err != nil {
			continue
		}
		dCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		conn, dErr := m.tr.Dial(dCtx, ua, tlsCfg, m.quicConfig())
		cancel()
		if dErr == nil {
			return m.registerTunnel(target, c.NewTunnelID(), conn, c.StrategyLANDirect, "offline_direct", cached.Ticket), nil
		}
	}

	found, err := m.discoverLANPeer(ctx, target, cached)
	if err != nil {
		return nil, c.Errorf(c.CodeUnavailable, "offline peer rediscovery failed: %v", err)
	}
	dCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	conn, err := m.tr.Dial(dCtx, found, tlsCfg, m.quicConfig())
	if err != nil {
		return nil, c.Errorf(c.CodeUnavailable, "offline quic dial failed: %v", err)
	}
	return m.registerTunnel(target, c.NewTunnelID(), conn, c.StrategyLANDirect, "offline_direct", cached.Ticket), nil
}

func (m *Manager) reportPunchResult(ctx context.Context, tid c.TunnelID, peer c.MachineID, ok bool, addr string, strategy c.PunchStrategy, rttMs float64, errMsg string) {
	if m.cfg.Handlers.SendSignal == nil {
		return
	}
	_ = m.cfg.Handlers.SendSignal(ctx, c.MsgTunnelPunchResult, c.TunnelPunchResult{
		TunnelID:   tid,
		Peer:       peer,
		Success:    ok,
		DirectAddr: addr,
		Strategy:   strategy,
		RTTMs:      rttMs,
		Error:      errMsg,
	})
}
