package daemon

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/provider"
)

func (d *Daemon) handleCallInvoke(ctx context.Context, msgID c.MessageID, inv c.CallInvoke) {
	if err := d.authorizeInboundPeer(inv.Caller, inv.Tool); err != nil {
		d.sendCallReply(msgID, c.CallReply{
			Call:  inv.Call,
			Error: asContractErr(err),
		})
		return
	}
	if !slices.Contains(c.LocalTools, inv.Tool) {
		d.sendCallReply(msgID, c.CallReply{
			Call:  inv.Call,
			Error: c.Errorf(c.CodeDenied, "tool %q is not remotely invocable", inv.Tool),
		})
		return
	}
	if slices.Contains(c.TeamLeadOnlyTools, inv.Tool) && !c.CanUseTeamLeadMemory(inv.Role) {
		d.sendCallReply(msgID, c.CallReply{
			Call:  inv.Call,
			Error: c.Errorf(c.CodeDenied, "tool %q requires team_lead role", inv.Tool),
		})
		return
	}
	callCtx := ctx
	var cancel context.CancelFunc
	if !inv.Deadline.IsZero() {
		callCtx, cancel = context.WithDeadline(ctx, inv.Deadline)
		defer cancel()
	}
	res, err := d.execLocalTool(callCtx, nil, inv.Role, inv.Caller, inv.Tool, inv.Arguments)
	reply := c.CallReply{Call: inv.Call}
	if err != nil {
		reply.Error = asContractErr(err)
	} else {
		reply.Result = truncateToolResult(res)
	}
	d.sendCallReply(msgID, reply)
}

func (d *Daemon) sendCallReply(replyTo c.MessageID, reply c.CallReply) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = d.sendEnvelopeWithID(ctx, c.MsgCallReply, reply, replyTo)
}

func (d *Daemon) execTaskTool(ctx context.Context, at *activeTask, role c.CallerRole, tool string, rawArgs json.RawMessage) (*c.ToolResult, error) {
	return d.execTaskToolWithHop(ctx, at, role, 0, tool, rawArgs)
}

func (d *Daemon) execTaskToolWithHop(ctx context.Context, at *activeTask, role c.CallerRole, hop int, tool string, rawArgs json.RawMessage) (*c.ToolResult, error) {
	if slices.Contains(c.TeamLeadOnlyTools, tool) && !c.CanUseTeamLeadMemory(role) {
		return nil, c.Errorf(c.CodeDenied, "tool %q is restricted to team_lead sessions (denied for %s)", tool, role)
	}
	if hop > 0 {
		switch tool {
		case c.ToolMachineCall, c.ToolDelegate, c.ToolFilePush, c.ToolFilePull:
			return nil, c.Errorf(c.CodeDenied, "transitive cross-machine call %q (hop > 0) is not allowed", tool)
		}
	}
	if slices.Contains(c.LocalTools, tool) {
		return d.execLocalTool(ctx, at, role, "", tool, rawArgs)
	}
	switch tool {
	case c.ToolMachineCall:
		return d.execMachineCall(ctx, at, role, rawArgs)
	case c.ToolFilePush:
		res, err := d.toolFilePush(ctx, at, rawArgs)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(res)
	case c.ToolFilePull:
		res, err := d.toolFilePull(ctx, at, rawArgs)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(res)
	case c.ToolMachineList, c.ToolDelegate, c.ToolTaskStatus, c.ToolMilestone, c.ToolPromote, c.ToolMemoryWrite,
		c.ToolWorkflowSave, c.ToolWorkflowList, c.ToolWorkflowGet, c.ToolWorkflowDelete, c.ToolWorkflowRun, c.ToolWorkflowStatus,
		c.ToolSnippetPut, c.ToolSnippetList, c.ToolSnippetGet, c.ToolSnippetDelete:
		return d.execMeshTool(ctx, at, role, tool, rawArgs)
	default:
		return nil, c.Errorf(c.CodeNotFound, "unknown tool %q", tool)
	}
}

// ToolCallForTest invokes a task tool directly in E2E tests (local origin, team_lead role).
func (d *Daemon) ToolCallForTest(ctx context.Context, tool string, rawArgs json.RawMessage) (*c.ToolResult, error) {
	return d.execTaskTool(ctx, nil, c.RoleTeamLead, tool, rawArgs)
}

func (d *Daemon) execLocalTool(ctx context.Context, at *activeTask, role c.CallerRole, caller c.MachineID, tool string, rawArgs json.RawMessage) (*c.ToolResult, error) {
	if len(rawArgs) == 0 {
		rawArgs = json.RawMessage(`{}`)
	}
	switch tool {
	case c.ToolConsoleExec:
		var args c.ConsoleExecArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "console_exec args: %v", err)
		}
		if err := d.authorizeInboundPeerCommand(caller, args.Command); err != nil {
			return nil, err
		}
		cwd := args.Cwd
		if cwd == "" {
			if at != nil {
				cwd = at.wsHandle.Root
			} else if d.cfg.WorkDir != "" {
				cwd = d.cfg.WorkDir
			}
		}
		runCtx := ctx
		var cancel context.CancelFunc
		if args.TimeoutS > 0 {
			runCtx, cancel = context.WithTimeout(ctx, time.Duration(args.TimeoutS)*time.Second)
			defer cancel()
		}
		code, stdout, stderr, trunc, err := provider.RunCommandWithStdin(runCtx, args.Command, cwd, args.Stdin, args.Env)
		if err != nil {
			return nil, err
		}
		if at != nil {
			_, _ = d.snapshotAndEmit(ctx, at, "auto: console_exec")
		}
		return jsonToolResult(c.ConsoleExecResult{
			ExitCode:  code,
			Stdout:    stdout,
			Stderr:    stderr,
			Truncated: trunc,
		})

	case c.ToolConsoleOpen:
		res, err := d.toolConsoleOpen(ctx, at, caller, rawArgs)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(res)

	case c.ToolConsoleWrite:
		res, err := d.toolConsoleWrite(caller, rawArgs)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(res)

	case c.ToolConsoleRead:
		res, err := d.toolConsoleRead(ctx, rawArgs)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(res)

	case c.ToolConsoleClose:
		res, err := d.toolConsoleClose(rawArgs)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(res)

	case c.ToolAgentSpawn:
		var args c.AgentSpawnArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "agent_spawn args: %v", err)
		}
		spawnHop := 0
		if caller != "" {
			spawnHop = 1
		}
		sessInfo, err := d.spawnSubAgent(ctx, at, role, spawnHop, args)
		if err != nil {
			return nil, err
		}
		if at != nil {
			_, _ = d.snapshotAndEmit(ctx, at, "auto: agent_spawn")
		}
		return jsonToolResult(sessInfo)

	case c.ToolAgentList:
		d.mu.Lock()
		out := make([]c.AgentSession, 0, len(d.agents))
		for _, ag := range d.agents {
			ag.mu.Lock()
			out = append(out, ag.info)
			ag.mu.Unlock()
		}
		d.mu.Unlock()
		return jsonToolResult(out)

	case c.ToolAgentStatus:
		var args c.AgentRefArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil || args.SessionID == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "session_id required")
		}
		d.mu.Lock()
		ag := d.agents[args.SessionID]
		d.mu.Unlock()
		if ag == nil {
			return nil, c.Errorf(c.CodeNotFound, "session %s", args.SessionID)
		}
		ag.mu.Lock()
		info := ag.info
		ag.mu.Unlock()
		return jsonToolResult(info)

	case c.ToolAgentCancel:
		var args c.AgentRefArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil || args.SessionID == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "session_id required")
		}
		info, err := d.cancelSubAgent(ctx, args.SessionID)
		if err != nil {
			return nil, err
		}
		if at != nil {
			_, _ = d.snapshotAndEmit(ctx, at, "auto: agent_cancel")
		}
		return jsonToolResult(info)

	case c.ToolWorkspaceSnapshot:
		var args c.WorkspaceSnapshotArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil || args.Reason == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "reason required")
		}
		if at == nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "workspace_snapshot requires active task")
		}
		res, err := d.snapshotAndEmit(ctx, at, args.Reason)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(res)

	case c.ToolWorkspaceRestore:
		var args c.WorkspaceRestoreArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil || args.Changeset == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "changeset required")
		}
		if at == nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "workspace_restore requires active task")
		}
		// Contract invariant: workspace_restore tool snapshots current state first.
		_, _ = d.snapshotAndEmit(ctx, at, "auto: pre-restore")
		if err := d.ws.Restore(ctx, at.wsHandle.ID, args.Changeset); err != nil {
			return nil, err
		}
		at.setHead(args.Changeset)
		return jsonToolResult(c.OKResponse{OK: true})

	case c.ToolWorkspaceDiff:
		var args c.WorkspaceDiffArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil || args.From == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "from changeset required")
		}
		if at == nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "workspace_diff requires active task")
		}
		to := args.To
		if to == "" {
			snap, err := d.snapshotAndEmit(ctx, at, "auto: diff")
			if err != nil {
				return nil, err
			}
			to = snap.Changeset
		}
		diff, err := d.ws.Diff(ctx, at.task.Project, args.From, to)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(diff)

	case c.ToolSessionHistoryList:
		return d.execSessionHistoryList(ctx, rawArgs)

	case c.ToolSessionHistoryRead:
		return d.execSessionHistoryRead(ctx, rawArgs)

	case c.ToolSessionHistoryInject:
		return d.execSessionHistoryInject(ctx, at, role, rawArgs)

	default:
		return nil, c.Errorf(c.CodeNotFound, "unknown local tool %q", tool)
	}
}

func (d *Daemon) execMachineCall(ctx context.Context, at *activeTask, role c.CallerRole, rawArgs json.RawMessage) (*c.ToolResult, error) {
	var args c.MachineCallArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil || args.Machine == "" || args.Tool == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "machine, tool, arguments required")
	}
	timeout := 60 * time.Second
	if args.TimeoutS > 0 {
		timeout = time.Duration(args.TimeoutS) * time.Second
	}
	callID := c.NewToolCallID()
	origin := c.OriginLocal
	var taskID c.TaskID
	var epoch int64
	if at != nil {
		origin = c.OriginTask
		taskID = at.task.ID
		epoch = at.epoch
	}

	// Fast path: reuse an existing direct P2P QUIC tunnel (zero cloud RTT) ONLY when
	// its ticket belongs to the calling user, preventing cross-user ACL bypass on shared hosts.
	var callerUser c.UserID
	if at != nil {
		callerUser = at.task.CreatedBy
	}
	if mgr := d.getTunnelManager(); mgr != nil {
		callCtx, cancel := context.WithTimeout(ctx, timeout)
		if mgr.HasActiveTunnelForUser(args.Machine, callerUser) {
			res, delivered, dErr := mgr.CallRPC(callCtx, args.Machine, callID, args.Tool, args.Arguments)
			cancel()
			if dErr == nil {
				if res == nil {
					return &c.ToolResult{}, nil
				}
				return truncateToolResult(res), nil
			}
			if delivered {
				return nil, dErr
			}
		} else if !d.isCloudOnline() {
			if pt, offErr := mgr.EnsureTunnelOffline(callCtx, args.Machine); offErr == nil && (callerUser == "" || pt.TicketOnBehalfOf() == callerUser) {
				res, delivered, dErr := mgr.CallRPC(callCtx, args.Machine, callID, args.Tool, args.Arguments)
				cancel()
				if dErr == nil {
					if res == nil {
						return &c.ToolResult{}, nil
					}
					return truncateToolResult(res), nil
				}
				if delivered {
					return nil, dErr
				}
			} else {
				cancel()
			}
		} else {
			cancel()
			if !mgr.HasActiveTunnel(args.Machine) {
				mgr.AsyncEnsureTunnel(args.Machine, origin, taskID, epoch)
			}
		}
	}

	ch := make(chan c.CallResponse, 1)
	d.mu.Lock()
	d.pendingCalls[callID] = ch
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		delete(d.pendingCalls, callID)
		d.mu.Unlock()
	}()

	req := c.CallRequest{
		Call:      callID,
		Origin:    origin,
		Role:      role,
		Task:      taskID,
		Epoch:     epoch,
		Target:    args.Machine,
		Tool:      args.Tool,
		Arguments: args.Arguments,
		Deadline:  d.clock.Now().Add(timeout),
	}
	started := d.clock.Now()
	if err := d.sendEnvelope(ctx, c.MsgCallRequest, req); err != nil {
		return nil, err
	}

	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	select {
	case resp := <-ch:
		if d.cfg.Metrics != nil {
			d.cfg.Metrics.ObserveLatency(c.MetricCloudRPC, d.clock.Now().Sub(started))
			if resp.Error != nil {
				d.cfg.Metrics.IncError(string(c.CodeOf(resp.Error)))
			}
		}
		if resp.Error != nil {
			return nil, resp.Error
		}
		if resp.Result == nil {
			return &c.ToolResult{}, nil
		}
		return truncateToolResult(resp.Result), nil
	case <-callCtx.Done():
		return nil, c.Errorf(c.CodeOutcomeUnknown, "machine_call %s timed out after delivery", callID)
	}
}

func (d *Daemon) execMeshTool(ctx context.Context, at *activeTask, role c.CallerRole, tool string, rawArgs json.RawMessage) (*c.ToolResult, error) {
	if len(rawArgs) == 0 {
		rawArgs = json.RawMessage(`{}`)
	}
	req := c.MeshRequest{
		Origin:    c.OriginLocal,
		Role:      role,
		Tool:      tool,
		Arguments: rawArgs,
	}
	if at != nil {
		req.Origin = c.OriginTask
		req.Task = at.task.ID
		req.Epoch = at.epoch
	} else if !slices.Contains(c.LocalMeshTools, tool) {
		return nil, c.Errorf(c.CodeInvalidArgument, "%s requires a task context", tool)
	}
	env, err := c.NewEnvelope(c.MsgMeshRequest, req)
	if err != nil {
		return nil, err
	}
	ch := make(chan c.MeshResponse, 1)
	d.mu.Lock()
	d.pendingMesh[env.ID] = ch
	sess := d.conn
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		delete(d.pendingMesh, env.ID)
		d.mu.Unlock()
	}()
	if sess == nil {
		return nil, c.Errorf(c.CodeUnavailable, "daemon offline")
	}
	if err := sess.enqueue(ctx, env); err != nil {
		return nil, err
	}

	timeout := 60 * time.Second
	if tool == c.ToolPromote || tool == c.ToolTaskStatus {
		timeout = 5 * time.Minute
	}
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	select {
	case resp := <-ch:
		if resp.Error != nil {
			return nil, resp.Error
		}
		if resp.Result == nil {
			return &c.ToolResult{}, nil
		}
		return truncateToolResult(resp.Result), nil
	case <-sess.closed:
		return nil, c.Errorf(c.CodeUnavailable, "daemon disconnected")
	case <-waitCtx.Done():
		return nil, c.Errorf(c.CodeOutcomeUnknown, "%s timed out awaiting cloud response", tool)
	}
}

func (d *Daemon) deliverCallResponse(resp c.CallResponse) {
	d.mu.Lock()
	ch := d.pendingCalls[resp.Call]
	d.mu.Unlock()
	if ch != nil {
		select {
		case ch <- resp:
		default:
		}
	}
}

func (d *Daemon) deliverMeshResponse(replyTo c.MessageID, resp c.MeshResponse) {
	d.mu.Lock()
	ch := d.pendingMesh[replyTo]
	d.mu.Unlock()
	if ch != nil {
		select {
		case ch <- resp:
		default:
		}
	}
}

func (d *Daemon) deliverConfirmResult(res c.ConfirmResult) {
	d.mu.Lock()
	ch := d.pendingConfirm[res.Confirm]
	d.mu.Unlock()
	if ch != nil {
		select {
		case ch <- res:
		default:
		}
	}
}

func jsonToolResult(v any) (*c.ToolResult, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "marshal tool result: %v", err)
	}
	return truncateToolResult(&c.ToolResult{
		Content: []c.ToolContent{{Type: "text", Text: string(b)}},
	}), nil
}

func truncateToolResult(res *c.ToolResult) *c.ToolResult {
	if res == nil {
		return nil
	}
	remaining := c.MaxToolOutput
	out := &c.ToolResult{IsError: res.IsError}
	for _, item := range res.Content {
		if remaining <= 0 {
			break
		}
		txt := item.Text
		if len(txt) > remaining {
			txt = txt[:remaining]
			remaining = 0
		} else {
			remaining -= len(txt)
		}
		out.Content = append(out.Content, c.ToolContent{Type: item.Type, Text: txt})
	}
	return out
}
