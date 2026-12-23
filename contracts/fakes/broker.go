package fakes

import (
	"context"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

// PeerHandler handles an inbound CallInvoke on a simulated machine.
// Returning err == ErrDropReply simulates a machine crash/network cut AFTER the
// request was delivered (producing CodeOutcomeUnknown at the broker).
type PeerHandler func(ctx context.Context, inv c.CallInvoke) (*c.ToolResult, error)

// ErrDropReply instructs the fake Broker to swallow the reply after delivery,
// simulating timeout/disconnect post-delivery -> CodeOutcomeUnknown.
var ErrDropReply = c.Errorf(c.CodeOutcomeUnknown, "simulated reply drop after delivery")

type peerConn struct {
	inbox   []c.Envelope
	handler PeerHandler
}

// Broker is an in-memory contracts.Broker enforcing AuthorizeCall, Hop=1, and
// delivery-vs-outcome_unknown error semantics.
type Broker struct {
	mu    sync.Mutex
	dir   c.Directory
	tasks c.TaskService
	audit c.AuditSink
	peers map[c.MachineID]*peerConn
}

var _ c.Broker = (*Broker)(nil)

func NewBroker(dir c.Directory, tasks c.TaskService, audit c.AuditSink) *Broker {
	return &Broker{
		dir:   dir,
		tasks: tasks,
		audit: audit,
		peers: map[c.MachineID]*peerConn{},
	}
}

// Connect marks machine m online with an optional CallInvoke handler.
func (b *Broker) Connect(m c.MachineID, h PeerHandler) {
	b.mu.Lock()
	b.peers[m] = &peerConn{handler: h}
	b.mu.Unlock()
}

// Disconnect drops m's session.
func (b *Broker) Disconnect(m c.MachineID) {
	b.mu.Lock()
	delete(b.peers, m)
	b.mu.Unlock()
}

// Inbox returns envelopes sent to m via Send.
func (b *Broker) Inbox(m c.MachineID) []c.Envelope {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.peers[m]
	if !ok {
		return nil
	}
	out := make([]c.Envelope, len(p.inbox))
	copy(out, p.inbox)
	return out
}

func (b *Broker) Online(m c.MachineID) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.peers[m]
	return ok
}

func (b *Broker) Send(_ context.Context, m c.MachineID, env c.Envelope) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	p, ok := b.peers[m]
	if !ok {
		return c.Errorf(c.CodeMachineOffline, "machine %s is offline", m)
	}
	p.inbox = append(p.inbox, env)
	return nil
}

// Call executes an authorized machine_call with hop=0 from a task's agent.
// Use CallWithHop(..., hop=1) to test transitive call rejection.
func (b *Broker) Call(ctx context.Context, caller c.MachineID, req c.CallRequest) (*c.ToolResult, error) {
	return b.CallWithHop(ctx, caller, req, 0)
}

func (b *Broker) CallWithHop(ctx context.Context, callerID c.MachineID, req c.CallRequest, hop int) (*c.ToolResult, error) {
	task, err := b.tasks.Get(ctx, req.Task)
	if err != nil {
		return nil, err
	}
	if hop == 0 && (task.Lease == nil || task.Lease.Holder != callerID || task.Lease.Epoch != req.Epoch) {
		return nil, c.Errorf(c.CodeLeaseLost, "caller %s epoch %d does not hold task %s", callerID, req.Epoch, req.Task)
	}
	user, err := b.dir.User(ctx, task.CreatedBy)
	if err != nil {
		return nil, err
	}
	caller, err := b.dir.Machine(ctx, callerID)
	if err != nil {
		return nil, err
	}
	target, err := b.dir.Machine(ctx, req.Target)
	if err != nil {
		return nil, err
	}
	var targetPolicy *c.PeerPolicyManifest
	if ps, ok := b.dir.(c.PeerPolicyStore); ok {
		p, pErr := ps.PeerPolicy(ctx, target.ID)
		if pErr == nil {
			targetPolicy = &p
		} else if !c.IsCode(pErr, c.CodeNotFound) {
			return nil, pErr
		}
	}
	rules, err := b.dir.PeerRules(ctx)
	if err != nil {
		return nil, err
	}
	if err := c.AuthorizeCall(c.CallContext{
		OnBehalfOf:   user,
		Caller:       caller,
		Target:       target,
		Tool:         req.Tool,
		Hop:          hop,
		Peers:        rules,
		TargetPolicy: targetPolicy,
		Now:          time.Now().UTC(),
	}); err != nil {
		_ = b.audit.Append(ctx, c.AuditEvent{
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
			Detail:     err.Error(),
		})
		return nil, err
	}

	b.mu.Lock()
	conn, online := b.peers[req.Target]
	b.mu.Unlock()
	if !online || conn.handler == nil {
		return nil, c.Errorf(c.CodeMachineOffline, "machine %s is offline", req.Target)
	}

	inv := c.CallInvoke{
		Call:       req.Call,
		Caller:     callerID,
		OnBehalfOf: user.ID,
		Task:       req.Task,
		Tool:       req.Tool,
		Arguments:  req.Arguments,
		Deadline:   req.Deadline,
		Hop:        hop + 1,
	}
	res, callErr := conn.handler(ctx, inv)
	if callErr == ErrDropReply || ctx.Err() != nil {
		outErr := c.Errorf(c.CodeOutcomeUnknown, "call %s delivered to %s, no reply before deadline/disconnect", req.Call, req.Target)
		_ = b.audit.Append(ctx, c.AuditEvent{
			Kind:       c.AuditMachineCall,
			Actor:      string(callerID),
			OnBehalfOf: user.ID,
			Task:       req.Task,
			Machine:    callerID,
			Target:     req.Target,
			Tool:       req.Tool,
			ToolCall:   req.Call,
			Allowed:    true,
			Code:       c.CodeOutcomeUnknown,
			Detail:     outErr.Message,
		})
		return nil, outErr
	}
	_ = b.audit.Append(ctx, c.AuditEvent{
		Kind:       c.AuditMachineCall,
		Actor:      string(callerID),
		OnBehalfOf: user.ID,
		Task:       req.Task,
		Machine:    callerID,
		Target:     req.Target,
		Tool:       req.Tool,
		ToolCall:   req.Call,
		Allowed:    true,
		Code:       c.CodeOf(callErr),
	})
	return res, callErr
}
