package broker

import (
	"context"
	"net/netip"
	"slices"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

const tunnelOfferTimeout = 5 * time.Second

type pendingTunnelOffer struct {
	caller  c.MachineID
	target  c.MachineID
	ansCh   chan c.TunnelAnswer
	created time.Time
}

type signaledTunnel struct {
	id            c.TunnelID
	caller        c.MachineID
	target        c.MachineID
	onBehalfOf    c.UserID
	strategy      c.PunchStrategy
	directAddr    string
	allowedTools  []string
	allowXfer     bool
	allowConsole  bool
	revTools      []string
	revXfer       bool
	revConsole    bool
	establishedAt time.Time
	lastActive    time.Time
	rttMs         float64
}

// TicketVerifyPub returns the Ed25519 public key used by machines to verify
// broker-signed PeerTickets, including during cloud outages.
func (r *Router) TicketVerifyPub() []byte {
	if r.ticketSigner == nil {
		return nil
	}
	return append([]byte(nil), r.ticketSigner.pub...)
}

// ActiveTunnelSnapshots returns credential-free status snapshots of signaled tunnels.
func (r *Router) ActiveTunnelSnapshots() []c.TunnelStatusItem {
	now := r.deps.Clock.Now()
	idle := r.tunnelIdleTTL()
	r.mu.RLock()
	out := make([]c.TunnelStatusItem, 0, len(r.activeTunnels))
	for _, st := range r.activeTunnels {
		left := int(idle.Seconds() - now.Sub(st.lastActive).Seconds())
		if left < 0 {
			left = 0
		}
		out = append(out, c.TunnelStatusItem{
			TunnelID:      st.id,
			LocalMachine:  st.caller,
			PeerMachine:   st.target,
			PeerAddr:      st.directAddr,
			Strategy:      st.strategy,
			Mode:          "direct",
			IdleSeconds:   int(idle.Seconds()),
			IdleLeftSecs:  left,
			LastRTTMs:     st.rttMs,
			EstablishedAt: st.establishedAt,
			LastBizActive: st.lastActive,
		})
	}
	r.mu.RUnlock()
	return out
}

// QueueAndSessionStats returns broker queue and session counts for MetricsRegistry.
func (r *Router) QueueAndSessionStats() (outboundDepth, outboundCap, onlineMachines, activeConsoles int) {
	r.mu.RLock()
	onlineMachines = len(r.sessions)
	activeConsoles = len(r.consoles)
	for _, s := range r.sessions {
		outboundDepth += len(s.out)
		outboundCap += cap(s.out)
	}
	r.mu.RUnlock()
	return outboundDepth, outboundCap, onlineMachines, activeConsoles
}

func (r *Router) tunnelIdleTTL() time.Duration {
	if r.deps.TunnelIdleTTL > 0 {
		return r.deps.TunnelIdleTTL
	}
	return c.DefaultTunnelIdleTTL
}

// OnPeerRulesChanged re-evaluates all active signaled tunnels against updated
// PeerRules and immediately sends MsgTunnelClose to any pair whose permissions narrowed.
func (r *Router) OnPeerRulesChanged(ctx context.Context) {
	if r.deps.Dir == nil {
		return
	}
	rules, err := r.deps.Dir.PeerRules(ctx)
	if err != nil {
		return
	}
	r.mu.RLock()
	list := make([]*signaledTunnel, 0, len(r.activeTunnels))
	for _, st := range r.activeTunnels {
		list = append(list, st)
	}
	r.mu.RUnlock()

	now := r.deps.Clock.Now()
	for _, st := range list {
		caller, errA := r.deps.Dir.Machine(ctx, st.caller)
		target, errB := r.deps.Dir.Machine(ctx, st.target)
		if errA != nil || errB != nil || caller.Revoked || target.Revoked {
			r.closeTunnelPair(st.id, "machine unavailable or revoked")
			continue
		}
		targetPolicy, pErr := lookupTargetPolicy(ctx, r.deps.Dir, target.ID)
		if pErr != nil {
			r.closeTunnelPair(st.id, "peer policy tampered")
			continue
		}
		callerPolicy, cpErr := lookupTargetPolicy(ctx, r.deps.Dir, caller.ID)
		if cpErr != nil {
			r.closeTunnelPair(st.id, "peer policy tampered")
			continue
		}
		if st.allowXfer && !c.PeerReachableWithPolicy(caller, target, targetPolicy, rules, "file_transfer", now) {
			r.closeTunnelPair(st.id, "peer rules updated")
			continue
		}
		if st.allowConsole && !c.PeerReachableWithPolicy(caller, target, targetPolicy, rules, "console_attach", now) {
			r.closeTunnelPair(st.id, "peer rules updated")
			continue
		}
		closed := false
		for _, tool := range st.allowedTools {
			if !c.PeerReachableWithPolicy(caller, target, targetPolicy, rules, tool, now) {
				r.closeTunnelPair(st.id, "peer rules updated")
				closed = true
				break
			}
		}
		if closed {
			continue
		}
		if st.revXfer && !c.PeerReachableWithPolicy(target, caller, callerPolicy, rules, "file_transfer", now) {
			r.closeTunnelPair(st.id, "peer rules updated")
			continue
		}
		if st.revConsole && !c.PeerReachableWithPolicy(target, caller, callerPolicy, rules, "console_attach", now) {
			r.closeTunnelPair(st.id, "peer rules updated")
			continue
		}
		for _, tool := range st.revTools {
			if !c.PeerReachableWithPolicy(target, caller, callerPolicy, rules, tool, now) {
				r.closeTunnelPair(st.id, "peer rules updated")
				break
			}
		}
	}
}

func (r *Router) closeTunnelsForMachine(mid c.MachineID, reason string) {
	r.mu.Lock()
	var victims []*signaledTunnel
	for id, st := range r.activeTunnels {
		if st.caller == mid || st.target == mid {
			victims = append(victims, st)
			delete(r.activeTunnels, id)
		}
	}
	r.mu.Unlock()

	for _, st := range victims {
		r.pushTunnelClose(st.caller, st.id, st.target, reason)
		r.pushTunnelClose(st.target, st.id, st.caller, reason)
		r.recordAudit(context.Background(), c.AuditEvent{
			Kind:       c.AuditTunnelClose,
			Actor:      string(mid),
			OnBehalfOf: st.onBehalfOf,
			Machine:    st.caller,
			Target:     st.target,
			Allowed:    true,
			Detail:     reason,
		})
	}
}

func (r *Router) closeTunnelPair(tid c.TunnelID, reason string) {
	r.mu.Lock()
	st := r.activeTunnels[tid]
	if st != nil {
		delete(r.activeTunnels, tid)
	}
	r.mu.Unlock()
	if st == nil {
		return
	}
	r.pushTunnelClose(st.caller, st.id, st.target, reason)
	r.pushTunnelClose(st.target, st.id, st.caller, reason)
	r.recordAudit(context.Background(), c.AuditEvent{
		Kind:       c.AuditTunnelClose,
		Actor:      "broker",
		OnBehalfOf: st.onBehalfOf,
		Machine:    st.caller,
		Target:     st.target,
		Allowed:    true,
		Detail:     reason,
	})
}

func (r *Router) pushTunnelClose(to c.MachineID, tid c.TunnelID, peer c.MachineID, reason string) {
	env, err := c.NewEnvelope(c.MsgTunnelClose, c.TunnelClose{
		TunnelID: tid,
		Peer:     peer,
		Reason:   reason,
	})
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = r.Send(ctx, to, env)
}

func (s *Server) handleTunnelNatReport(sess *session, env c.Envelope) {
	var rep c.TunnelNatReport
	if err := env.Decode(&rep); err != nil {
		return
	}
	rep.Machine = sess.machineID
	rep.UpdatedAtUnix = s.deps.Clock.Now().Unix()
	s.core.mu.Lock()
	s.core.natInfo[sess.machineID] = rep
	s.core.mu.Unlock()
}

func (s *Server) handleTunnelAnswer(sess *session, env c.Envelope) {
	var ans c.TunnelAnswer
	if err := env.Decode(&ans); err != nil {
		return
	}
	s.core.mu.Lock()
	po := s.core.pendingOffers[ans.TunnelID]
	s.core.mu.Unlock()
	if po == nil || po.target != sess.machineID {
		return
	}
	select {
	case po.ansCh <- ans:
	default:
	}
}

func (s *Server) handleTunnelOpen(sess *session, env c.Envelope) {
	var req c.TunnelOpenRequest
	if err := env.Decode(&req); err != nil || req.Target == "" {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInvalidArgument, "invalid tunnel.open payload"))
		return
	}
	if req.TunnelID == "" {
		req.TunnelID = c.NewTunnelID()
	} else if !req.TunnelID.Valid() {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInvalidArgument, "invalid tunnel id"))
		return
	}
	skipPlan := func(reason string) {
		s.sendReply(sess, env.ID, c.MsgTunnelPunchPlan, c.TunnelPunchPlan{
			TunnelID:    req.TunnelID,
			Peer:        req.Target,
			Role:        "initiator",
			Strategy:    c.StrategySkip,
			IdleSeconds: int(s.core.tunnelIdleTTL().Seconds()),
			SkipReason:  reason,
		})
	}
	if s.deps.Dir == nil {
		skipPlan("directory unavailable")
		return
	}

	cc, err := s.core.resolveCaller(sess.ctx, sess.machineID, req.Origin, req.Task, req.Epoch, true, c.RoleTeamLead)
	if err != nil {
		s.sendReplyError(sess, env.ID, toContractError(err))
		return
	}
	target, err := s.deps.Dir.Machine(sess.ctx, req.Target)
	if err != nil {
		skipPlan("target not found")
		return
	}
	if target.Revoked || !c.CanDispatch(cc.user, target) {
		s.core.recordAudit(sess.ctx, c.AuditEvent{
			Kind:       c.AuditAuthDenied,
			Actor:      string(sess.machineID),
			OnBehalfOf: cc.user.ID,
			Machine:    sess.machineID,
			Target:     req.Target,
			Tool:       "tunnel_open",
			Allowed:    false,
			Code:       c.CodeDenied,
			Detail:     "tunnel open denied by dispatch policy",
		})
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeDenied, "not authorized to open tunnel to %s", req.Target))
		return
	}
	targetPolicy, pErr := lookupTargetPolicy(sess.ctx, s.deps.Dir, target.ID)
	if pErr != nil {
		s.core.recordAudit(sess.ctx, c.AuditEvent{
			Kind:       c.AuditPeerPolicyTamper,
			Actor:      string(sess.machineID),
			OnBehalfOf: cc.user.ID,
			Machine:    sess.machineID,
			Target:     req.Target,
			Tool:       "tunnel_open",
			Allowed:    false,
			Code:       c.CodeOf(pErr),
			Detail:     truncateString(pErr.Error(), c.MaxAuditDetail),
		})
		s.sendReplyError(sess, env.ID, toContractError(pErr))
		return
	}
	callerPolicy, cpErr := lookupTargetPolicy(sess.ctx, s.deps.Dir, cc.caller.ID)
	if cpErr != nil {
		s.sendReplyError(sess, env.ID, toContractError(cpErr))
		return
	}
	rules, err := s.deps.Dir.PeerRules(sess.ctx)
	if err != nil {
		skipPlan("peer rules unavailable")
		return
	}
	now := s.deps.Clock.Now()
	allowedTools := allowedToolsForPeerWithPolicy(cc.caller, target, targetPolicy, rules, now)
	allowXfer := c.PeerReachableWithPolicy(cc.caller, target, targetPolicy, rules, "file_transfer", now)
	// Direct 24h console tickets are only granted when the caller acts as target's owner
	// from their own local session or own machine (never via a foreign shared machine's
	// task or by bypassing ConfirmGate for non-owner admins).
	allowConsole := cc.user.ID == target.Owner &&
		(req.Origin == c.OriginLocal || (cc.caller.Owner != "" && cc.caller.Owner == target.Owner)) &&
		c.PeerReachableWithPolicy(cc.caller, target, targetPolicy, rules, "console_attach", now)
	if len(allowedTools) == 0 && !allowXfer && !allowConsole {
		s.core.recordAudit(sess.ctx, c.AuditEvent{
			Kind:       c.AuditAuthDenied,
			Actor:      string(sess.machineID),
			OnBehalfOf: cc.user.ID,
			Machine:    sess.machineID,
			Target:     req.Target,
			Tool:       "tunnel_open",
			Allowed:    false,
			Code:       c.CodeDenied,
			Detail:     "no peer rules allow direct tunnel",
		})
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeDenied, "no peer rules permit tunnel to %s", req.Target))
		return
	}

	s.core.mu.RLock()
	targetSess := s.core.sessions[req.Target]
	callerNAT, hasCallerNAT := s.core.natInfo[sess.machineID]
	s.core.mu.RUnlock()
	if targetSess == nil {
		skipPlan("target offline")
		return
	}
	if !hasCallerNAT || callerNAT.CertSHA256 == "" {
		skipPlan("caller nat report missing")
		return
	}

	// Reverse-direction ticket (target -> caller) MUST be scoped to target's owner
	// and target->caller ACL, never reusing caller's user privileges.
	var (
		revTools   []string
		revXfer    bool
		revConsole bool
	)
	if target.Owner != "" {
		if targetOwner, oErr := s.deps.Dir.User(sess.ctx, target.Owner); oErr == nil && c.CanDispatch(targetOwner, cc.caller) {
			revTools = allowedToolsForPeerWithPolicy(target, cc.caller, callerPolicy, rules, now)
			revXfer = c.PeerReachableWithPolicy(target, cc.caller, callerPolicy, rules, "file_transfer", now)
			revConsole = target.Owner == cc.caller.Owner &&
				c.PeerReachableWithPolicy(target, cc.caller, callerPolicy, rules, "console_attach", now)
		}
	}
	targetTicket, err := s.core.ticketSigner.sign(
		req.Target, sess.machineID, target.Owner, callerNAT.CertSHA256,
		revTools, revXfer, revConsole, now, c.DefaultOfflineTicketTTL,
	)
	if err != nil {
		skipPlan("ticket signing failed")
		return
	}

	po := &pendingTunnelOffer{
		caller:  sess.machineID,
		target:  req.Target,
		ansCh:   make(chan c.TunnelAnswer, 1),
		created: now,
	}
	s.core.mu.Lock()
	if _, dupPending := s.core.pendingOffers[req.TunnelID]; dupPending {
		s.core.mu.Unlock()
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeConflict, "tunnel id already in use"))
		return
	}
	if _, dupActive := s.core.activeTunnels[req.TunnelID]; dupActive {
		s.core.mu.Unlock()
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeConflict, "tunnel id already in use"))
		return
	}
	s.core.pendingOffers[req.TunnelID] = po
	s.core.mu.Unlock()
	defer func() {
		s.core.mu.Lock()
		delete(s.core.pendingOffers, req.TunnelID)
		s.core.mu.Unlock()
	}()

	offerEnv, err := c.NewEnvelope(c.MsgTunnelOffer, c.TunnelOffer{
		TunnelID:       req.TunnelID,
		Caller:         sess.machineID,
		OnBehalfOf:     cc.user.ID,
		PeerCertSHA256: callerNAT.CertSHA256,
		PeerNatType:    callerNAT.NatType,
		PeerAddrs:      slices.Clone(callerNAT.MappedAddrs),
		PeerLocalAddrs: slices.Clone(callerNAT.LocalAddrs),
		Ticket:         targetTicket,
	})
	if err != nil || targetSess.enqueue(sess.ctx, offerEnv) != nil {
		skipPlan("failed to send tunnel offer")
		return
	}

	timer := time.NewTimer(tunnelOfferTimeout)
	defer timer.Stop()
	var ans c.TunnelAnswer
	select {
	case ans = <-po.ansCh:
	case <-targetSess.ctx.Done():
		skipPlan("target disconnected")
		return
	case <-sess.ctx.Done():
		return
	case <-timer.C:
		skipPlan("tunnel answer timeout")
		return
	}
	if !ans.Accepted || ans.CertSHA256 == "" {
		skipPlan("target declined: " + ans.Reason)
		return
	}

	targetNAT := c.TunnelNatReport{
		Machine:     req.Target,
		NatType:     ans.NatType,
		MappedAddrs: slices.Clone(ans.Mapped),
		LocalAddrs:  slices.Clone(ans.Local),
		CertSHA256:  ans.CertSHA256,
	}
	sameLAN := detectSameLAN(callerNAT, targetNAT)
	strategy := c.SelectPunchStrategy(callerNAT.NatType, targetNAT.NatType, sameLAN)
	if strategy == c.StrategySkip {
		skipPlan("incompatible nat pair")
		return
	}

	callerTicket, err := s.core.ticketSigner.sign(
		sess.machineID, req.Target, cc.user.ID, ans.CertSHA256,
		allowedTools, allowXfer, allowConsole, now, c.DefaultOfflineTicketTTL,
	)
	if err != nil {
		skipPlan("ticket signing failed")
		return
	}

	s.core.mu.Lock()
	s.core.activeTunnels[req.TunnelID] = &signaledTunnel{
		id:            req.TunnelID,
		caller:        sess.machineID,
		target:        req.Target,
		onBehalfOf:    cc.user.ID,
		strategy:      strategy,
		allowedTools:  slices.Clone(allowedTools),
		allowXfer:     allowXfer,
		allowConsole:  allowConsole,
		revTools:      slices.Clone(revTools),
		revXfer:       revXfer,
		revConsole:    revConsole,
		establishedAt: now,
		lastActive:    now,
	}
	s.core.mu.Unlock()

	timeoutMS := int(c.DefaultTunnelPunchTimeout / time.Millisecond)
	idleSecs := int(s.core.tunnelIdleTTL().Seconds())

	targetPlanEnv, err := c.NewEnvelope(c.MsgTunnelPunchPlan, c.TunnelPunchPlan{
		TunnelID:       req.TunnelID,
		Peer:           sess.machineID,
		Role:           "responder",
		Strategy:       strategy,
		PeerAddrs:      slices.Clone(callerNAT.MappedAddrs),
		PeerLocalAddrs: slices.Clone(callerNAT.LocalAddrs),
		PeerCertSHA256: callerNAT.CertSHA256,
		TimeoutMS:      timeoutMS,
		IdleSeconds:    idleSecs,
		Ticket:         targetTicket,
	})
	if err != nil || targetSess.enqueue(sess.ctx, targetPlanEnv) != nil {
		s.core.closeTunnelPair(req.TunnelID, "target enqueue failed")
		skipPlan("failed to send punch plan to target")
		return
	}

	s.sendReply(sess, env.ID, c.MsgTunnelPunchPlan, c.TunnelPunchPlan{
		TunnelID:       req.TunnelID,
		Peer:           req.Target,
		Role:           "initiator",
		Strategy:       strategy,
		PeerAddrs:      slices.Clone(targetNAT.MappedAddrs),
		PeerLocalAddrs: slices.Clone(targetNAT.LocalAddrs),
		PeerCertSHA256: targetNAT.CertSHA256,
		TimeoutMS:      timeoutMS,
		IdleSeconds:    idleSecs,
		Ticket:         callerTicket,
	})
}

func (s *Server) handleTunnelPunchResult(sess *session, env c.Envelope) {
	var res c.TunnelPunchResult
	if err := env.Decode(&res); err != nil {
		return
	}
	validAddr := ""
	if res.DirectAddr != "" {
		if ap, err := netip.ParseAddrPort(res.DirectAddr); err == nil {
			validAddr = ap.String()
		}
	}
	now := s.deps.Clock.Now()
	s.core.mu.Lock()
	st := s.core.activeTunnels[res.TunnelID]
	if st == nil || (st.caller != sess.machineID && st.target != sess.machineID) {
		s.core.mu.Unlock()
		return
	}
	if !res.Success {
		delete(s.core.activeTunnels, res.TunnelID)
	} else {
		st.directAddr = validAddr
		st.rttMs = res.RTTMs
		st.lastActive = now
	}
	s.core.mu.Unlock()

	if res.Success {
		s.core.recordAudit(sess.ctx, c.AuditEvent{
			Kind:       c.AuditTunnelOpen,
			Actor:      string(sess.machineID),
			OnBehalfOf: st.onBehalfOf,
			Machine:    st.caller,
			Target:     st.target,
			Allowed:    true,
			Detail:     string(res.Strategy) + " " + validAddr,
		})
	}
}

func (s *Server) handleTunnelClose(sess *session, env c.Envelope) {
	var cl c.TunnelClose
	if err := env.Decode(&cl); err != nil {
		return
	}
	if cl.TunnelID != "" {
		s.core.mu.Lock()
		st := s.core.activeTunnels[cl.TunnelID]
		if st != nil && (st.caller == sess.machineID || st.target == sess.machineID) {
			delete(s.core.activeTunnels, cl.TunnelID)
		}
		s.core.mu.Unlock()
	}
}

func (s *Server) handleTunnelAudit(sess *session, env c.Envelope) {
	var rep c.TunnelAuditReport
	if err := env.Decode(&rep); err != nil {
		return
	}
	now := s.deps.Clock.Now()
	s.core.mu.Lock()
	if st := s.core.activeTunnels[rep.TunnelID]; st != nil {
		if st.caller != sess.machineID && st.target != sess.machineID {
			s.core.mu.Unlock()
			return
		}
		st.lastActive = now
		if rep.LatencyMs > 0 {
			st.rttMs = rep.LatencyMs
		}
	}
	s.core.mu.Unlock()

	if s.deps.Metrics != nil {
		if rep.LatencyMs > 0 {
			series := c.MetricP2PRPC
			if rep.Kind == c.AuditTunnelXfer {
				series = c.MetricP2PXfer
			}
			s.deps.Metrics.ObserveLatency(series, time.Duration(rep.LatencyMs*float64(time.Millisecond)))
		}
		if rep.Bytes > 0 {
			s.deps.Metrics.ObserveThroughput("p2p", rep.Bytes, 0, 1, 0)
		}
	}

	kind := rep.Kind
	if kind != c.AuditTunnelCall && kind != c.AuditTunnelXfer {
		kind = c.AuditTunnelCall
	}
	s.core.recordAudit(sess.ctx, c.AuditEvent{
		Kind:       kind,
		Actor:      string(sess.machineID),
		OnBehalfOf: rep.OnBehalfOf,
		Machine:    sess.machineID,
		Target:     rep.Peer,
		Tool:       rep.Tool,
		Allowed:    rep.Allowed,
		Code:       rep.Code,
		Detail:     truncateString(rep.Detail, c.MaxAuditDetail),
	})
}
