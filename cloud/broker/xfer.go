package broker

import (
	"context"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

type pendingXfer struct {
	target        c.MachineID
	targetSession string
	doneCh        chan c.XferDone
}

// DispatchXferOffer asks target machine to upload or download a staged transfer
// over HTTP /v1/xfer/{id} and awaits completion via MsgXferDone.
func (s *Server) DispatchXferOffer(ctx context.Context, target c.MachineID, offer c.XferOffer) (c.XferDone, error) {
	return s.core.DispatchXferOffer(ctx, target, offer)
}

func (r *Router) DispatchXferOffer(ctx context.Context, target c.MachineID, offer c.XferOffer) (c.XferDone, error) {
	r.mu.RLock()
	sess := r.sessions[target]
	r.mu.RUnlock()
	if sess == nil {
		return c.XferDone{}, c.Errorf(c.CodeMachineOffline, "machine %s is offline", target)
	}

	env, err := c.NewEnvelope(c.MsgXferOffer, offer)
	if err != nil {
		return c.XferDone{}, c.Errorf(c.CodeInternal, "encode xfer.offer")
	}

	px := &pendingXfer{
		target:        target,
		targetSession: sess.sessionID,
		doneCh:        make(chan c.XferDone, 1),
	}
	r.mu.Lock()
	if _, exists := r.pendingXfer[offer.Transfer]; exists {
		r.mu.Unlock()
		return c.XferDone{}, c.Errorf(c.CodeConflict, "transfer %s offer already in flight", offer.Transfer)
	}
	r.pendingXfer[offer.Transfer] = px
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		delete(r.pendingXfer, offer.Transfer)
		r.mu.Unlock()
	}()

	if err := r.deliverCallFrame(ctx, sess, env); err != nil {
		return c.XferDone{}, err
	}

	select {
	case done := <-px.doneCh:
		return done, nil
	case <-sess.ctx.Done():
		return c.XferDone{}, c.Errorf(c.CodeOutcomeUnknown, "transfer %s delivered to %s, target disconnected", offer.Transfer, target)
	case <-ctx.Done():
		return c.XferDone{}, c.Errorf(c.CodeOutcomeUnknown, "transfer %s delivered to %s, deadline exceeded", offer.Transfer, target)
	}
}

func (s *Server) handleXferDone(env c.Envelope) {
	var done c.XferDone
	if err := env.Decode(&done); err != nil {
		return
	}
	s.core.mu.Lock()
	px := s.core.pendingXfer[done.Transfer]
	s.core.mu.Unlock()
	if px != nil {
		select {
		case px.doneCh <- done:
		default:
		}
	}
}

func (r *Router) failPendingXfersForSession(mid c.MachineID, sessID string) {
	r.mu.Lock()
	var victims []*pendingXfer
	for id, px := range r.pendingXfer {
		if px.target == mid && px.targetSession == sessID {
			victims = append(victims, px)
			delete(r.pendingXfer, id)
		}
	}
	r.mu.Unlock()
	for _, px := range victims {
		select {
		case px.doneCh <- c.XferDone{Error: c.Errorf(c.CodeOutcomeUnknown, "machine disconnected during transfer")}:
		default:
		}
	}
}
