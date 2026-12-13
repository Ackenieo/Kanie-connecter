package broker

import (
	"context"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

// BroadcastBootKey pushes a refreshed startup private key bundle to every
// currently connected machine session.
func (r *Router) BroadcastBootKey(ctx context.Context, bundle c.BootKeyBundle) int {
	if bundle.KeyID == "" || bundle.PrivateKeyPEM == "" {
		return 0
	}
	env, err := c.NewEnvelope(c.MsgBootKey, bundle)
	if err != nil {
		return 0
	}
	r.mu.RLock()
	targets := make([]*session, 0, len(r.sessions))
	for _, s := range r.sessions {
		targets = append(targets, s)
	}
	r.mu.RUnlock()

	sent := 0
	for _, sess := range targets {
		if err := sess.enqueue(ctx, env); err == nil {
			sent++
		}
	}
	return sent
}

// authenticateBootKey enforces ephemeral startup-key decryption of the server's
// "Katieo" challenge before accepting MsgHello. Previously connected machines
// holding a stale key automatically receive MsgBootKey first.
func (s *Server) authenticateBootKey(ctx context.Context, conn *websocket.Conn, m c.Machine, clientKeyID string) bool {
	if s.deps.BootKey == nil {
		return true
	}
	hsCtx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()

	if push, err := s.deps.BootKey.ShouldPushKey(hsCtx, m.ID, clientKeyID); err == nil && push {
		keyEnv, err := c.NewEnvelope(c.MsgBootKey, c.BootKeyBundle{
			KeyID:         s.deps.BootKey.KeyID(),
			PrivateKeyPEM: s.deps.BootKey.PrivateKeyPEM(),
		})
		if err != nil || wsjson.Write(hsCtx, conn, keyEnv) != nil {
			_ = conn.Close(websocket.StatusInternalError, "failed to push boot key")
			return false
		}
	}

	ch, err := s.deps.BootKey.IssueChallenge()
	if err != nil {
		_ = conn.Close(websocket.StatusInternalError, "failed to issue boot challenge")
		return false
	}
	chEnv, err := c.NewEnvelope(c.MsgAuthChallenge, ch)
	if err != nil || wsjson.Write(hsCtx, conn, chEnv) != nil {
		_ = conn.Close(websocket.StatusInternalError, "failed to send boot challenge")
		return false
	}

	var respEnv c.Envelope
	if err := wsjson.Read(hsCtx, conn, &respEnv); err != nil || respEnv.Type != c.MsgAuthResponse {
		s.auditBootKeyDenied(m.ID, "missing auth response")
		_ = conn.Close(websocket.StatusPolicyViolation, "expected auth.response frame")
		return false
	}
	var resp c.AuthResponse
	if err := respEnv.Decode(&resp); err != nil {
		s.auditBootKeyDenied(m.ID, "invalid auth response payload")
		_ = conn.Close(websocket.StatusPolicyViolation, "invalid auth.response payload")
		return false
	}
	if err := s.deps.BootKey.VerifyChallenge(resp.ChallengeID, resp.Plaintext); err != nil {
		s.auditBootKeyDenied(m.ID, "boot key challenge decryption failed")
		_ = conn.Close(websocket.StatusPolicyViolation, "boot key verification failed")
		return false
	}

	// Best-effort mark so future server restarts recognize this machine as
	// previously connected and push its refreshed startup key.
	_ = s.deps.BootKey.MarkConnected(hsCtx, m.ID)
	return true
}

func (s *Server) auditBootKeyDenied(mid c.MachineID, detail string) {
	if s.deps.Audit == nil {
		return
	}
	_ = s.deps.Audit.Append(context.Background(), c.AuditEvent{
		Kind:    c.AuditAuthDenied,
		Actor:   string(mid),
		Machine: mid,
		Allowed: false,
		Code:    c.CodeUnauthenticated,
		Detail:  truncateString(detail, c.MaxAuditDetail),
	})
}
