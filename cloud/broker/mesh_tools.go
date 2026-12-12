package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

var milestonePattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

func (r *Router) subscribeTask(id c.TaskID) (chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	r.mu.Lock()
	r.waiters[id] = append(r.waiters[id], ch)
	r.mu.Unlock()

	unsub := func() {
		r.mu.Lock()
		list := r.waiters[id]
		for i, w := range list {
			if w == ch {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(r.waiters, id)
		} else {
			r.waiters[id] = list
		}
		r.mu.Unlock()
	}
	return ch, unsub
}

func (r *Router) notifyTaskUpdate(id c.TaskID) {
	r.mu.RLock()
	list := slices.Clone(r.waiters[id])
	r.mu.RUnlock()

	for _, ch := range list {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (s *Server) handleMeshRequest(sess *session, env c.Envelope) {
	var req c.MeshRequest
	if err := env.Decode(&req); err != nil {
		s.sendMeshError(sess, env.ID, c.Errorf(c.CodeInvalidArgument, "invalid mesh.request payload"))
		return
	}
	if s.deps.Tasks == nil || s.deps.Dir == nil {
		s.sendMeshError(sess, env.ID, c.Errorf(c.CodeInternal, "broker dependencies not configured"))
		return
	}

	task, err := s.deps.Tasks.Get(sess.ctx, req.Task)
	if err != nil {
		s.sendMeshError(sess, env.ID, toContractError(err))
		return
	}
	if !s.core.holdsValidLease(task, sess.machineID, req.Epoch) {
		s.sendMeshError(sess, env.ID, c.Errorf(c.CodeLeaseLost, "caller %s epoch %d does not hold task %s", sess.machineID, req.Epoch, req.Task))
		return
	}
	user, err := s.deps.Dir.User(sess.ctx, task.CreatedBy)
	if err != nil {
		s.sendMeshError(sess, env.ID, toContractError(err))
		return
	}
	caller, err := s.deps.Dir.Machine(sess.ctx, sess.machineID)
	if err != nil {
		s.sendMeshError(sess, env.ID, toContractError(err))
		return
	}
	if caller.Revoked {
		s.sendMeshError(sess, env.ID, c.Errorf(c.CodeDenied, "machine %s is revoked", caller.ID))
		return
	}

	var res *c.ToolResult
	switch req.Tool {
	case c.ToolMachineList:
		res, err = s.execMachineList(sess.ctx, sess.machineID, user, req.Arguments)
	case c.ToolDelegate:
		res, err = s.execDelegate(sess.ctx, task, req.Arguments)
	case c.ToolTaskStatus:
		res, err = s.execTaskStatus(sess.ctx, sess.machineID, user, req.Arguments)
	case c.ToolMilestone:
		res, err = s.execMilestone(sess.ctx, task, req.Arguments)
	case c.ToolPromote:
		res, err = s.execPromote(sess.ctx, caller, task, req.Epoch, req.Arguments)
	case c.ToolMemoryWrite:
		res, err = s.execMemoryWrite(sess.ctx, sess.machineID, task, req.Arguments)
	default:
		err = c.Errorf(c.CodeInvalidArgument, "unsupported mesh tool %q", req.Tool)
	}

	if err != nil {
		s.sendMeshError(sess, env.ID, toContractError(err))
		return
	}
	s.sendReply(sess, env.ID, c.MsgMeshResponse, c.MeshResponse{Result: res})
}

func (s *Server) sendMeshError(sess *session, replyTo c.MessageID, ce *c.Error) {
	s.sendReply(sess, replyTo, c.MsgMeshResponse, c.MeshResponse{Error: ce})
}

func (s *Server) execMachineList(ctx context.Context, callerID c.MachineID, user c.User, raw json.RawMessage) (*c.ToolResult, error) {
	var args c.MachineListArgs
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "invalid machine_list arguments")
		}
	}
	machines, err := s.deps.Dir.Machines(ctx)
	if err != nil {
		return nil, toContractError(err)
	}
	rules, err := s.deps.Dir.PeerRules(ctx)
	if err != nil {
		return nil, toContractError(err)
	}

	s.core.mu.RLock()
	onlineState := make(map[c.MachineID]int, len(s.core.sessions))
	for id, sess := range s.core.sessions {
		onlineState[id] = sess.getRunningCount()
	}
	s.core.mu.RUnlock()

	out := make([]c.MachineInfo, 0, len(machines))
	for _, m := range machines {
		if m.Revoked || !c.CanDispatch(user, m) {
			continue
		}
		running, online := onlineState[m.ID]
		if args.OnlineOnly && !online {
			continue
		}
		if args.Capability != "" && !slices.Contains(m.Capabilities, args.Capability) {
			continue
		}
		out = append(out, c.MachineInfo{
			ID:           m.ID,
			Name:         m.Name,
			Owner:        m.Owner,
			Online:       online,
			Capabilities: slices.Clone(m.Capabilities),
			Tools:        allowedToolsForPeer(callerID, m, rules),
			RunningTasks: running,
		})
	}
	return jsonToolResult(out)
}

func allowedToolsForPeer(caller c.MachineID, target c.Machine, rules []c.PeerRule) []string {
	if target.Revoked || slices.Contains(target.DeniedTools, "*") {
		return nil
	}
	var allowed []string
	if caller == target.ID {
		for _, tool := range target.Tools {
			if !slices.Contains(target.DeniedTools, tool) {
				allowed = append(allowed, tool)
			}
		}
		return allowed
	}
	for _, r := range rules {
		if r.From != caller || r.To != target.ID {
			continue
		}
		allowAll := slices.Contains(r.Tools, "*")
		for _, tool := range target.Tools {
			if slices.Contains(target.DeniedTools, tool) {
				continue
			}
			if (allowAll || slices.Contains(r.Tools, tool)) && !slices.Contains(allowed, tool) {
				allowed = append(allowed, tool)
			}
		}
	}
	return allowed
}

func (s *Server) execDelegate(ctx context.Context, parent c.Task, raw json.RawMessage) (*c.ToolResult, error) {
	var args c.DelegateArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "invalid delegate arguments")
	}
	child, err := s.deps.Tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy:     parent.CreatedBy,
		Project:       parent.Project,
		Prompt:        args.Prompt,
		TargetMachine: args.Machine,
		RequiredCaps:  args.RequiredCaps,
		BaseChangeset: args.BaseChangeset,
		ParentID:      parent.ID,
	})
	if err != nil {
		return nil, toContractError(err)
	}
	s.core.NotifyOffer(ctx, child)
	return jsonToolResult(struct {
		Task  c.TaskID    `json:"task"`
		ID    c.TaskID    `json:"id"`
		State c.TaskState `json:"state"`
	}{
		Task:  child.ID,
		ID:    child.ID,
		State: child.State,
	})
}

func (s *Server) execTaskStatus(ctx context.Context, callerID c.MachineID, user c.User, raw json.RawMessage) (*c.ToolResult, error) {
	var args c.TaskStatusArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "invalid task_status arguments")
	}
	if args.Task == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "task id required")
	}
	t, err := s.deps.Tasks.Get(ctx, args.Task)
	if err != nil {
		return nil, toContractError(err)
	}
	if t.CreatedBy != user.ID && user.Role != c.RoleAdmin && t.Assigned != callerID {
		return nil, c.Errorf(c.CodeDenied, "not authorized to inspect task %s", args.Task)
	}

	if args.WaitS > 0 && !t.State.Terminal() {
		waitS := min(args.WaitS, 300)
		notifyCh, unsub := s.core.subscribeTask(args.Task)
		defer unsub()

		timer := time.NewTimer(time.Duration(waitS) * time.Second)
		defer timer.Stop()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()

		for !t.State.Terminal() {
			select {
			case <-ctx.Done():
				return nil, c.Errorf(c.CodeCancelled, "task_status wait cancelled")
			case <-timer.C:
				return jsonToolResult(t)
			case <-notifyCh:
			case <-ticker.C:
			}
			latest, gErr := s.deps.Tasks.Get(ctx, args.Task)
			if gErr != nil {
				return nil, toContractError(gErr)
			}
			t = latest
		}
	}
	return jsonToolResult(t)
}

func (s *Server) execMilestone(ctx context.Context, task c.Task, raw json.RawMessage) (*c.ToolResult, error) {
	var args c.MilestoneArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "invalid milestone arguments")
	}
	if !args.Changeset.Valid() || !milestonePattern.MatchString(args.Name) {
		return nil, c.Errorf(c.CodeInvalidArgument, "invalid changeset or milestone name")
	}
	if s.deps.VCS == nil {
		return nil, c.Errorf(c.CodeUnavailable, "vcs service not configured")
	}
	if err := s.deps.VCS.Tag(ctx, task.Project, args.Changeset, args.Name); err != nil {
		return nil, toContractError(err)
	}
	return jsonToolResult(map[string]any{
		"ok":        true,
		"changeset": args.Changeset,
		"name":      args.Name,
	})
}

func (s *Server) execPromote(ctx context.Context, caller c.Machine, task c.Task, epoch int64, raw json.RawMessage) (*c.ToolResult, error) {
	var args c.PromoteArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "invalid promote arguments")
	}
	if !args.Changeset.Valid() || args.Target == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "valid changeset and target required")
	}
	if s.deps.VCS == nil {
		return nil, c.Errorf(c.CodeUnavailable, "vcs service not configured")
	}
	if s.deps.Confirm == nil {
		return nil, c.Errorf(c.CodeDenied, "promote requires human confirmation")
	}

	if err := s.deps.Tasks.Transition(ctx, caller.ID, task.ID, epoch, c.TaskAwaitingConfirm, nil); err != nil {
		return nil, toContractError(err)
	}
	detailsJSON, err := json.Marshal(args)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "marshal confirm details")
	}
	cReq := c.ConfirmRequest{
		Confirm: c.NewConfirmID(),
		Task:    task.ID,
		Epoch:   epoch,
		Tool:    c.ToolPromote,
		Summary: fmt.Sprintf("Promote %s to %s in project %s", args.Changeset, args.Target, task.Project),
		Details: string(detailsJSON),
	}
	cRes, cErr := s.deps.Confirm.RequestConfirm(ctx, cReq, task, caller)
	if cErr != nil {
		nextState := c.TaskFailed
		if c.IsCode(cErr, c.CodeCancelled) {
			nextState = c.TaskCancelled
		}
		ce := toContractError(cErr)
		_ = s.deps.Tasks.Transition(ctx, caller.ID, task.ID, epoch, nextState, &c.TaskResult{
			Summary: truncateString(ce.Message, c.MaxSummaryBytes),
			Error:   ce,
		})
		s.core.notifyTaskUpdate(task.ID)
		return nil, ce
	}
	if err := s.deps.Tasks.Transition(ctx, caller.ID, task.ID, epoch, c.TaskRunning, nil); err != nil {
		return nil, toContractError(err)
	}
	if !cRes.Approved {
		s.core.recordAudit(ctx, c.AuditEvent{
			Kind:       c.AuditPromote,
			Actor:      string(cRes.By),
			OnBehalfOf: task.CreatedBy,
			Task:       task.ID,
			Machine:    caller.ID,
			Tool:       c.ToolPromote,
			Allowed:    false,
			Code:       c.CodeDenied,
			Detail:     fmt.Sprintf("%s -> %s", args.Changeset, args.Target),
		})
		return nil, c.Errorf(c.CodeDenied, "promote rejected by %s", cRes.By)
	}

	grant := cRes.Grant
	if grant == "" && s.deps.Grants != nil {
		var gErr error
		grant, _, gErr = s.deps.Grants.Issue(ctx, c.GrantScope{
			Project:    task.Project,
			Changeset:  args.Changeset,
			Target:     args.Target,
			ApprovedBy: cRes.By,
		}, 5*time.Minute)
		if gErr != nil {
			return nil, toContractError(gErr)
		}
	}

	if err := s.deps.VCS.Promote(ctx, task.Project, args.Changeset, args.Target, grant); err != nil {
		s.core.recordAudit(ctx, c.AuditEvent{
			Kind:       c.AuditPromote,
			Actor:      string(cRes.By),
			OnBehalfOf: task.CreatedBy,
			Task:       task.ID,
			Machine:    caller.ID,
			Tool:       c.ToolPromote,
			Allowed:    false,
			Code:       c.CodeOf(err),
			Detail:     err.Error(),
		})
		return nil, toContractError(err)
	}
	s.core.recordAudit(ctx, c.AuditEvent{
		Kind:       c.AuditPromote,
		Actor:      string(cRes.By),
		OnBehalfOf: task.CreatedBy,
		Task:       task.ID,
		Machine:    caller.ID,
		Tool:       c.ToolPromote,
		Allowed:    true,
		Detail:     fmt.Sprintf("%s -> %s", args.Changeset, args.Target),
	})
	return jsonToolResult(map[string]any{
		"ok":        true,
		"changeset": args.Changeset,
		"target":    args.Target,
	})
}

func (s *Server) execMemoryWrite(ctx context.Context, machineID c.MachineID, task c.Task, raw json.RawMessage) (*c.ToolResult, error) {
	var args c.MemoryWriteArgs
	if err := json.Unmarshal(raw, &args); err != nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "invalid memory_write arguments")
	}
	if s.deps.Mem == nil {
		return nil, c.Errorf(c.CodeUnavailable, "memory service not configured")
	}
	var ref string
	switch args.Scope {
	case c.ScopeUser:
		ref = string(task.CreatedBy)
	case c.ScopeMachine:
		ref = string(machineID)
	case c.ScopeProject:
		ref = string(task.Project)
	default:
		return nil, c.Errorf(c.CodeInvalidArgument, "invalid memory scope %q", args.Scope)
	}

	memID, err := s.deps.Mem.Write(ctx, c.MemoryEntry{
		Scope:           c.MemoryScope{Kind: args.Scope, Ref: ref},
		Text:            args.Text,
		Tags:            args.Tags,
		SourceTask:      task.ID,
		SourceChangeset: task.HeadChangeset,
		CreatedBy:       task.CreatedBy,
	})
	if err != nil {
		return nil, toContractError(err)
	}
	return jsonToolResult(map[string]any{"id": memID})
}

func jsonToolResult(v any) (*c.ToolResult, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "encode tool result")
	}
	text := truncateString(string(b), c.MaxToolOutput)
	return &c.ToolResult{
		Content: []c.ToolContent{{Type: "text", Text: text}},
	}, nil
}
