package broker

import (
	"context"
	"slices"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

type pendingCall struct {
	callID        c.ToolCallID
	target        c.MachineID
	targetSession string
	replyCh       chan c.CallReply
}

// Call executes an authorized cross-machine tool invocation (hop = 0).
func (r *Router) Call(ctx context.Context, caller c.MachineID, req c.CallRequest) (*c.ToolResult, error) {
	return r.CallWithHop(ctx, caller, req, 0)
}

// CallWithHop executes a cross-machine tool call with an explicit hop count
// so callers/tests can verify transitive (hop > 0) rejection.
func (r *Router) CallWithHop(ctx context.Context, callerID c.MachineID, req c.CallRequest, hop int) (*c.ToolResult, error) {
	startedAt := r.deps.Clock.Now()
	callCtx, cancel, err := r.withCallDeadline(ctx, req.Deadline)
	if err != nil {
		return nil, err
	}
	defer cancel()

	if r.deps.Tasks == nil || r.deps.Dir == nil {
		return nil, c.Errorf(c.CodeInternal, "broker dependencies not configured")
	}

	cc, err := r.resolveCaller(callCtx, callerID, req.Origin, req.Task, req.Epoch, hop == 0, req.Role)
	if err != nil {
		return nil, err
	}
	if slices.Contains(c.TeamLeadOnlyTools, req.Tool) && !c.CanUseTeamLeadMemory(cc.role) {
		denErr := c.Errorf(c.CodeDenied, "tool %q requires team_lead role (denied for %s)", req.Tool, cc.role)
		r.recordAudit(ctx, c.AuditEvent{
			Kind:       c.AuditAuthDenied,
			Actor:      string(callerID),
			OnBehalfOf: cc.user.ID,
			Task:       req.Task,
			Machine:    callerID,
			Target:     req.Target,
			Tool:       req.Tool,
			ToolCall:   req.Call,
			Allowed:    false,
			Code:       c.CodeOf(denErr),
			Detail:     truncateString(denErr.Error(), c.MaxAuditDetail),
		})
		return nil, denErr
	}
	user, caller := cc.user, cc.caller
	target, err := r.deps.Dir.Machine(callCtx, req.Target)
	if err != nil {
		return nil, toContractError(err)
	}
	targetPolicy, pErr := lookupTargetPolicy(callCtx, r.deps.Dir, target.ID)
	if pErr != nil {
		r.recordAudit(ctx, c.AuditEvent{
			Kind:       c.AuditPeerPolicyTamper,
			Actor:      string(callerID),
			OnBehalfOf: user.ID,
			Task:       req.Task,
			Machine:    callerID,
			Target:     req.Target,
			Tool:       req.Tool,
			ToolCall:   req.Call,
			Allowed:    false,
			Code:       c.CodeOf(pErr),
			Detail:     truncateString(pErr.Error(), c.MaxAuditDetail),
		})
		return nil, pErr
	}
	rules, err := r.deps.Dir.PeerRules(callCtx)
	if err != nil {
		return nil, toContractError(err)
	}

	if err := c.AuthorizeCall(c.CallContext{
		OnBehalfOf:   user,
		Caller:       caller,
		Target:       target,
		Tool:         req.Tool,
		Hop:          hop,
		Peers:        rules,
		TargetPolicy: targetPolicy,
		Now:          r.deps.Clock.Now(),
	}); err != nil {
		r.recordAudit(ctx, c.AuditEvent{
			Kind:       c.AuditAuthDenied,
			Actor:      string(callerID),
			OnBehalfOf: user.ID,
			Task:       req.Task,
			Machine:    callerID,
			Target:     req.Target,
			Tool:       req.Tool,
			ToolCall:   req.Call,
			Allowed:    false,
			Code:       c.CodeOf(err),
			Detail:     truncateString(err.Error(), c.MaxAuditDetail),
		})
		return nil, err
	}

	r.mu.RLock()
	targetSess := r.sessions[req.Target]
	r.mu.RUnlock()
	if targetSess == nil {
		return nil, c.Errorf(c.CodeMachineOffline, "machine %s is offline", req.Target)
	}

	if req.Call == "" {
		req.Call = c.NewToolCallID()
	}
	inv := c.CallInvoke{
		Call:       req.Call,
		Caller:     callerID,
		OnBehalfOf: user.ID,
		Origin:     req.Origin,
		Role:       cc.role,
		Task:       req.Task,
		Tool:       req.Tool,
		Arguments:  req.Arguments,
		Deadline:   req.Deadline,
		Hop:        hop + 1,
	}
	env, err := c.NewEnvelope(c.MsgCallInvoke, inv)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "encode call invoke")
	}

	pc, err := r.registerPending(req.Call, req.Target, targetSess.sessionID)
	if err != nil {
		return nil, err
	}
	defer r.deletePending(req.Call)

	if err := r.deliverCallFrame(callCtx, targetSess, env); err != nil {
		return nil, err
	}

	// From this point on, the frame was written to the target WebSocket.
	// Any subsequent disconnect or timeout MUST return CodeOutcomeUnknown.
	select {
	case reply := <-pc.replyCh:
		if r.deps.Metrics != nil {
			r.deps.Metrics.ObserveLatency(c.MetricCloudRPC, r.deps.Clock.Now().Sub(startedAt))
			if reply.Error != nil {
				r.deps.Metrics.IncError(string(c.CodeOf(reply.Error)))
			}
		}
		if reply.Error != nil {
			r.recordCallAudit(ctx, callerID, user.ID, req, c.CodeOf(reply.Error), reply.Error.Message)
			return reply.Result, reply.Error
		}
		r.recordCallAudit(ctx, callerID, user.ID, req, "", "")
		return reply.Result, nil
	case <-targetSess.ctx.Done():
		outErr := c.Errorf(c.CodeOutcomeUnknown, "call %s delivered to %s, target disconnected", req.Call, req.Target)
		r.recordCallAudit(ctx, callerID, user.ID, req, c.CodeOutcomeUnknown, outErr.Message)
		return nil, outErr
	case <-callCtx.Done():
		outErr := c.Errorf(c.CodeOutcomeUnknown, "call %s delivered to %s, deadline exceeded", req.Call, req.Target)
		r.recordCallAudit(ctx, callerID, user.ID, req, c.CodeOutcomeUnknown, outErr.Message)
		return nil, outErr
	}
}

func (r *Router) withCallDeadline(ctx context.Context, deadline time.Time) (context.Context, context.CancelFunc, error) {
	if deadline.IsZero() {
		cctx, cancel := context.WithTimeout(ctx, defaultCallTTL)
		return cctx, cancel, nil
	}
	timeout := deadline.Sub(r.deps.Clock.Now())
	if timeout <= 0 {
		return nil, func() {}, c.Errorf(c.CodeUnavailable, "call deadline already expired")
	}
	cctx, cancel := context.WithTimeout(ctx, timeout)
	return cctx, cancel, nil
}

func (r *Router) holdsValidLease(task c.Task, holder c.MachineID, epoch int64) bool {
	if task.Lease == nil || task.Lease.Holder != holder || task.Lease.Epoch != epoch {
		return false
	}
	return !r.deps.Clock.Now().After(task.Lease.ExpiresAt)
}

func (r *Router) registerPending(callID c.ToolCallID, target c.MachineID, sessID string) (*pendingCall, error) {
	pc := &pendingCall{
		callID:        callID,
		target:        target,
		targetSession: sessID,
		replyCh:       make(chan c.CallReply, 1),
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.pending[callID]; exists {
		return nil, c.Errorf(c.CodeConflict, "duplicate call id %s", callID)
	}
	r.pending[callID] = pc
	return pc, nil
}

func (r *Router) deletePending(callID c.ToolCallID) {
	r.mu.Lock()
	delete(r.pending, callID)
	r.mu.Unlock()
}

func (r *Router) deliverCallFrame(ctx context.Context, targetSess *session, env c.Envelope) error {
	written := make(chan error, 1)
	if err := targetSess.enqueueWithConfirm(ctx, env, written); err != nil {
		return err
	}
	select {
	case wErr := <-written:
		if wErr != nil {
			return c.Errorf(c.CodeUnavailable, "call write failed before delivery")
		}
		return nil
	case <-targetSess.ctx.Done():
		select {
		case wErr := <-written:
			if wErr == nil {
				return nil
			}
		default:
		}
		return c.Errorf(c.CodeMachineOffline, "machine %s disconnected before call delivery", targetSess.machineID)
	case <-ctx.Done():
		select {
		case wErr := <-written:
			if wErr == nil {
				return nil
			}
		default:
		}
		return c.Errorf(c.CodeUnavailable, "call cancelled before delivery")
	}
}

func (r *Router) deliverCallReply(reply c.CallReply) {
	r.mu.Lock()
	pc := r.pending[reply.Call]
	if pc != nil {
		delete(r.pending, reply.Call)
	}
	r.mu.Unlock()

	if pc != nil {
		select {
		case pc.replyCh <- reply:
		default:
		}
	}
}

func (r *Router) failPendingForSession(machine c.MachineID, sessID string) {
	r.mu.Lock()
	var dropped []*pendingCall
	for id, pc := range r.pending {
		if pc.target == machine && pc.targetSession == sessID {
			dropped = append(dropped, pc)
			delete(r.pending, id)
		}
	}
	r.mu.Unlock()

	if len(dropped) == 0 {
		return
	}
	outErr := c.Errorf(c.CodeOutcomeUnknown, "machine %s disconnected after call delivery", machine)
	for _, pc := range dropped {
		select {
		case pc.replyCh <- c.CallReply{Call: pc.callID, Error: outErr}:
		default:
		}
	}
}

func (r *Router) recordCallAudit(ctx context.Context, caller c.MachineID, onBehalf c.UserID, req c.CallRequest, code c.Code, detail string) {
	r.recordAudit(ctx, c.AuditEvent{
		Kind:       c.AuditMachineCall,
		Actor:      string(caller),
		OnBehalfOf: onBehalf,
		Task:       req.Task,
		Machine:    caller,
		Target:     req.Target,
		Tool:       req.Tool,
		ToolCall:   req.Call,
		Allowed:    true,
		Code:       code,
		Detail:     truncateString(detail, c.MaxAuditDetail),
	})
}

func (r *Router) recordAudit(ctx context.Context, ev c.AuditEvent) {
	if r.deps.Audit == nil {
		return
	}
	if ctx.Err() != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
	}
	_ = r.deps.Audit.Append(ctx, ev)
}

func (s *Server) handleCallRequest(sess *session, env c.Envelope) {
	var req c.CallRequest
	if err := env.Decode(&req); err != nil {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInvalidArgument, "invalid call.request payload"))
		return
	}
	res, err := s.router.Call(sess.ctx, sess.machineID, req)
	reply := c.CallResponse{
		Call:   req.Call,
		Result: res,
		Error:  toContractError(err),
	}
	s.sendReply(sess, env.ID, c.MsgCallResponse, reply)
}

func (s *Server) handleCallReply(sess *session, env c.Envelope) {
	var reply c.CallReply
	if err := env.Decode(&reply); err != nil {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInvalidArgument, "invalid call.reply payload"))
		return
	}
	s.core.deliverCallReply(reply)
}

func (s *Server) handleConfirmRequest(sess *session, env c.Envelope) {
	var req c.ConfirmRequest
	if err := env.Decode(&req); err != nil {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInvalidArgument, "invalid confirm.request payload"))
		return
	}
	if s.deps.Confirm == nil {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeUnavailable, "confirm gate not configured"))
		return
	}
	if s.deps.Tasks == nil || s.deps.Dir == nil {
		s.sendReplyError(sess, env.ID, c.Errorf(c.CodeInternal, "broker dependencies not configured"))
		return
	}

	task, err := s.deps.Tasks.Get(sess.ctx, req.Task)
	if err != nil {
		s.sendReplyError(sess, env.ID, toContractError(err))
		return
	}
	machine, err := s.deps.Dir.Machine(sess.ctx, sess.machineID)
	if err != nil {
		s.sendReplyError(sess, env.ID, toContractError(err))
		return
	}

	if err := s.deps.Tasks.Transition(sess.ctx, sess.machineID, req.Task, req.Epoch, c.TaskAwaitingConfirm, nil); err != nil {
		s.sendReplyError(sess, env.ID, toContractError(err))
		return
	}

	res, err := s.deps.Confirm.RequestConfirm(sess.ctx, req, task, machine)
	if err != nil {
		nextState := c.TaskFailed
		if c.IsCode(err, c.CodeCancelled) {
			nextState = c.TaskCancelled
		}
		ce := toContractError(err)
		_ = s.deps.Tasks.Transition(sess.ctx, sess.machineID, req.Task, req.Epoch, nextState, &c.TaskResult{
			Summary: truncateString(ce.Message, c.MaxSummaryBytes),
			Error:   ce,
		})
		s.core.notifyTaskUpdate(req.Task)
		s.sendReply(sess, env.ID, c.MsgConfirmResult, c.ConfirmResult{
			Confirm:  req.Confirm,
			Approved: false,
		})
		return
	}

	if err := s.deps.Tasks.Transition(sess.ctx, sess.machineID, req.Task, req.Epoch, c.TaskRunning, nil); err != nil {
		s.sendReplyError(sess, env.ID, toContractError(err))
		return
	}
	if res.Confirm == "" {
		res.Confirm = req.Confirm
	}
	s.core.recordAudit(sess.ctx, c.AuditEvent{
		Kind:       c.AuditConfirm,
		Actor:      string(res.By),
		OnBehalfOf: task.CreatedBy,
		Task:       req.Task,
		Machine:    sess.machineID,
		Tool:       req.Tool,
		Allowed:    res.Approved,
		Detail:     truncateString(req.Summary, c.MaxAuditDetail),
	})
	s.sendReply(sess, env.ID, c.MsgConfirmResult, res)
}
