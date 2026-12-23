package broker

import (
	"context"
	"crypto/ed25519"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

func lookupTargetPolicy(ctx context.Context, dir c.Directory, target c.MachineID) (*c.PeerPolicyManifest, error) {
	ps, ok := dir.(c.PeerPolicyStore)
	if !ok || ps == nil {
		return nil, nil
	}
	p, err := ps.PeerPolicy(ctx, target)
	if err != nil {
		if c.IsCode(err, c.CodeNotFound) {
			return nil, nil
		}
		return nil, toContractError(err)
	}
	return &p, nil
}

func (s *Server) syncHelloIdentityAndPolicy(ctx context.Context, m c.Machine, hello c.Hello) (*c.PeerPolicyManifest, error) {
	ps, hasPS := s.deps.Dir.(c.PeerPolicyStore)
	if len(hello.AuthPubKey) > 0 {
		if err := c.VerifyMachineKeyProof(ed25519.PublicKey(hello.AuthPubKey), hello.AuthKeyProof); err != nil {
			s.core.recordAudit(ctx, c.AuditEvent{
				Kind:    c.AuditPeerPolicyTamper,
				Actor:   string(m.ID),
				Machine: m.ID,
				Allowed: false,
				Code:    c.CodeOf(err),
				Detail:  "hello key proof verification failed",
			})
			return nil, err
		}
		if hasPS {
			if err := ps.BindMachinePubKey(ctx, m.ID, hello.AuthPubKey); err != nil {
				s.core.recordAudit(ctx, c.AuditEvent{
					Kind:    c.AuditPeerPolicyTamper,
					Actor:   string(m.ID),
					Machine: m.ID,
					Allowed: false,
					Code:    c.CodeOf(err),
					Detail:  "hello auth pubkey pin rejected",
				})
				return nil, toContractError(err)
			}
		}
	}
	if hello.PeerPolicy == nil {
		return nil, nil
	}
	if hello.PeerPolicy.Machine != m.ID {
		err := c.Errorf(c.CodeDenied, "peer policy machine %s does not match authenticated machine %s", hello.PeerPolicy.Machine, m.ID)
		s.core.recordAudit(ctx, c.AuditEvent{
			Kind:    c.AuditPeerPolicyTamper,
			Actor:   string(m.ID),
			Machine: m.ID,
			Target:  hello.PeerPolicy.Machine,
			Allowed: false,
			Code:    c.CodeDenied,
			Detail:  "hello cross-machine peer policy rejected",
		})
		return nil, err
	}
	if !hasPS {
		return nil, nil
	}
	if err := ps.UpsertPeerPolicy(ctx, *hello.PeerPolicy); err != nil {
		s.core.recordAudit(ctx, c.AuditEvent{
			Kind:    c.AuditPeerPolicyTamper,
			Actor:   string(m.ID),
			Machine: m.ID,
			Allowed: false,
			Code:    c.CodeOf(err),
			Detail:  truncateString(err.Error(), c.MaxAuditDetail),
		})
		return nil, toContractError(err)
	}
	cp := c.ClonePeerPolicy(*hello.PeerPolicy)
	s.core.recordAudit(ctx, c.AuditEvent{
		Kind:    c.AuditPeerPolicyUpdate,
		Actor:   string(m.ID),
		Machine: m.ID,
		Target:  m.ID,
		Allowed: true,
		Detail:  "source=hello",
	})
	return &cp, nil
}

func (s *Server) loadWelcomePeerPolicies(ctx context.Context) ([]c.PeerPolicyManifest, map[c.MachineID]c.UserID) {
	if s.deps.Dir == nil {
		return nil, nil
	}
	var policies []c.PeerPolicyManifest
	if ps, ok := s.deps.Dir.(c.PeerPolicyStore); ok {
		if list, err := ps.ListPeerPolicies(ctx); err == nil && len(list) > 0 {
			policies = list
		}
	}
	var owners map[c.MachineID]c.UserID
	if machines, err := s.deps.Dir.Machines(ctx); err == nil && len(machines) > 0 {
		owners = make(map[c.MachineID]c.UserID, len(machines))
		for _, m := range machines {
			if !m.Revoked {
				owners[m.ID] = m.Owner
			}
		}
	}
	return policies, owners
}

func (s *Server) handlePeerPolicyPublish(sess *session, env c.Envelope) {
	var req c.PeerPolicyPublish
	if err := env.Decode(&req); err != nil {
		s.sendReply(sess, env.ID, c.MsgPeerPolicyAck, c.PeerPolicyAck{
			Accepted: false,
			Error:    c.Errorf(c.CodeInvalidArgument, "invalid peer_policy.publish payload"),
		})
		return
	}
	if req.Manifest.Machine != sess.machineID {
		ce := c.Errorf(c.CodeDenied, "machine %s may not publish policy for %s", sess.machineID, req.Manifest.Machine)
		s.core.recordAudit(sess.ctx, c.AuditEvent{
			Kind:    c.AuditPeerPolicyTamper,
			Actor:   string(sess.machineID),
			Machine: sess.machineID,
			Target:  req.Manifest.Machine,
			Allowed: false,
			Code:    c.CodeDenied,
			Detail:  truncateString(ce.Message, c.MaxAuditDetail),
		})
		s.sendReply(sess, env.ID, c.MsgPeerPolicyAck, c.PeerPolicyAck{
			Machine:  req.Manifest.Machine,
			Revision: req.Manifest.Revision,
			Accepted: false,
			Error:    ce,
		})
		return
	}
	ps, ok := s.deps.Dir.(c.PeerPolicyStore)
	if !ok || ps == nil {
		s.sendReply(sess, env.ID, c.MsgPeerPolicyAck, c.PeerPolicyAck{
			Machine:  req.Manifest.Machine,
			Revision: req.Manifest.Revision,
			Accepted: false,
			Error:    c.Errorf(c.CodeUnavailable, "peer policy store not configured"),
		})
		return
	}
	if err := ps.UpsertPeerPolicy(sess.ctx, req.Manifest); err != nil {
		ce := toContractError(err)
		s.core.recordAudit(sess.ctx, c.AuditEvent{
			Kind:    c.AuditPeerPolicyTamper,
			Actor:   string(sess.machineID),
			Machine: sess.machineID,
			Target:  sess.machineID,
			Allowed: false,
			Code:    ce.Code,
			Detail:  truncateString(ce.Message, c.MaxAuditDetail),
		})
		s.sendReply(sess, env.ID, c.MsgPeerPolicyAck, c.PeerPolicyAck{
			Machine:  req.Manifest.Machine,
			Revision: req.Manifest.Revision,
			Accepted: false,
			Error:    ce,
		})
		return
	}
	var owner c.UserID
	if m, err := s.deps.Dir.Machine(sess.ctx, sess.machineID); err == nil {
		owner = m.Owner
	}
	s.core.recordAudit(sess.ctx, c.AuditEvent{
		Kind:       c.AuditPeerPolicyUpdate,
		Actor:      string(sess.machineID),
		OnBehalfOf: owner,
		Machine:    sess.machineID,
		Target:     sess.machineID,
		Allowed:    true,
		Detail:     "source=publish",
	})
	s.sendReply(sess, env.ID, c.MsgPeerPolicyAck, c.PeerPolicyAck{
		Machine:  req.Manifest.Machine,
		Revision: req.Manifest.Revision,
		Accepted: true,
	})
	s.core.broadcastPeerPolicy(req.Manifest, owner, sess.machineID)
	s.core.OnPeerRulesChanged(sess.ctx)
}

func (s *Server) handlePeerPolicySyncReq(sess *session, env c.Envelope) {
	var req c.PeerPolicySyncRequest
	_ = env.Decode(&req)
	all, owners := s.loadWelcomePeerPolicies(sess.ctx)
	var delta []c.PeerPolicyManifest
	for _, p := range all {
		if req.KnownRevisions == nil || p.Revision > req.KnownRevisions[p.Machine] {
			delta = append(delta, p)
		}
	}
	s.sendReply(sess, env.ID, c.MsgPeerPolicySync, c.PeerPolicySync{
		Manifests:     delta,
		MachineOwners: owners,
	})
}

func (r *Router) broadcastPeerPolicy(manifest c.PeerPolicyManifest, owner c.UserID, exclude c.MachineID) {
	owners := map[c.MachineID]c.UserID{}
	if owner != "" {
		owners[manifest.Machine] = owner
	}
	env, err := c.NewEnvelope(c.MsgPeerPolicySync, c.PeerPolicySync{
		Manifests:     []c.PeerPolicyManifest{c.ClonePeerPolicy(manifest)},
		MachineOwners: owners,
	})
	if err != nil {
		return
	}
	r.mu.RLock()
	targets := make([]*session, 0, len(r.sessions))
	for mid, sess := range r.sessions {
		if mid == exclude {
			continue
		}
		targets = append(targets, sess)
	}
	r.mu.RUnlock()

	for _, sess := range targets {
		ctx, cancel := context.WithTimeout(sess.ctx, 2*time.Second)
		// Best-effort real-time broadcast; offline/slow peers catch up via Welcome or sync_req.
		_ = sess.enqueue(ctx, env)
		cancel()
	}
}
