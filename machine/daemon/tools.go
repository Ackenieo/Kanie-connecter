package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/provider"
)

func (d *Daemon) handleCallInvoke(ctx context.Context, msgID c.MessageID, inv c.CallInvoke) {
	if d.cfg.DenyRemoteCalls {
		d.sendCallReply(msgID, c.CallReply{
			Call:  inv.Call,
			Error: c.Errorf(c.CodeDenied, "remote machine_call invocations are disabled on this machine"),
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
	if !d.isLocalToolAllowed(inv.Tool) {
		d.sendCallReply(msgID, c.CallReply{
			Call:  inv.Call,
			Error: c.Errorf(c.CodeDenied, "tool %q is disabled on this machine", inv.Tool),
		})
		return
	}
	callCtx := ctx
	var cancel context.CancelFunc
	if !inv.Deadline.IsZero() {
		callCtx, cancel = context.WithDeadline(ctx, inv.Deadline)
		defer cancel()
	}
	res, err := d.execLocalTool(callCtx, nil, inv.Tool, inv.Arguments)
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

func (d *Daemon) execTaskTool(ctx context.Context, at *activeTask, tool string, rawArgs json.RawMessage) (*c.ToolResult, error) {
	if slices.Contains(c.LocalTools, tool) {
		return d.execLocalTool(ctx, at, tool, rawArgs)
	}
	switch tool {
	case c.ToolMachineCall:
		return d.execMachineCall(ctx, at, rawArgs)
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
	case c.ToolMachineList, c.ToolDelegate, c.ToolTaskStatus, c.ToolMilestone, c.ToolPromote, c.ToolMemoryWrite:
		return d.execMeshTool(ctx, at, tool, rawArgs)
	default:
		return nil, c.Errorf(c.CodeNotFound, "unknown tool %q", tool)
	}
}

func (d *Daemon) execLocalTool(ctx context.Context, at *activeTask, tool string, rawArgs json.RawMessage) (*c.ToolResult, error) {
	if !d.isLocalToolAllowed(tool) {
		return nil, c.Errorf(c.CodeDenied, "tool %q is disabled on this machine", tool)
	}
	if len(rawArgs) == 0 {
		rawArgs = json.RawMessage(`{}`)
	}
	callerTaskID := taskIDOf(at)
	switch tool {
	case c.ToolConsoleExec:
		var args c.ConsoleExecArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "console_exec args: %v", err)
		}
		cwd, cwdErr := d.resolveConsoleCwd(at, args.Cwd)
		if cwdErr != nil {
			return nil, cwdErr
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
		res, err := d.toolConsoleOpen(ctx, at, rawArgs)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(res)

	case c.ToolConsoleWrite:
		res, err := d.toolConsoleWrite(rawArgs)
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
		sessInfo, err := d.spawnSubAgent(ctx, at, args)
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
			if ag.taskID == callerTaskID {
				out = append(out, ag.info)
			}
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
		if ag.taskID != callerTaskID {
			ag.mu.Unlock()
			return nil, c.Errorf(c.CodeDenied, "session %s belongs to another task", args.SessionID)
		}
		info := ag.info
		ag.mu.Unlock()
		return jsonToolResult(info)

	case c.ToolAgentCancel:
		var args c.AgentRefArgs
		if err := json.Unmarshal(rawArgs, &args); err != nil || args.SessionID == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "session_id required")
		}
		info, err := d.cancelSubAgent(ctx, callerTaskID, args.SessionID)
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

	default:
		return nil, c.Errorf(c.CodeNotFound, "unknown local tool %q", tool)
	}
}

func (d *Daemon) execMachineCall(ctx context.Context, at *activeTask, rawArgs json.RawMessage) (*c.ToolResult, error) {
	var args c.MachineCallArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil || args.Machine == "" || args.Tool == "" {
		return nil, c.Errorf(c.CodeInvalidArgument, "machine, tool, arguments required")
	}
	timeout := 60 * time.Second
	if args.TimeoutS > 0 {
		timeout = time.Duration(args.TimeoutS) * time.Second
	}
	callID := c.NewToolCallID()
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
		Origin:    c.OriginLocal,
		Target:    args.Machine,
		Tool:      args.Tool,
		Arguments: args.Arguments,
		Deadline:  d.clock.Now().Add(timeout),
	}
	if at != nil {
		req.Origin = c.OriginTask
		req.Task = at.task.ID
		req.Epoch = at.epoch
	}
	if err := d.sendEnvelope(ctx, c.MsgCallRequest, req); err != nil {
		return nil, err
	}

	callCtx, cancel := context.WithTimeout(ctx, timeout)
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
	case <-callCtx.Done():
		return nil, c.Errorf(c.CodeOutcomeUnknown, "machine_call %s timed out after delivery", callID)
	}
}

func (d *Daemon) execMeshTool(ctx context.Context, at *activeTask, tool string, rawArgs json.RawMessage) (*c.ToolResult, error) {
	if len(rawArgs) == 0 {
		rawArgs = json.RawMessage(`{}`)
	}
	req := c.MeshRequest{
		Origin:    c.OriginLocal,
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

func taskIDOf(at *activeTask) c.TaskID {
	if at == nil {
		return ""
	}
	return at.task.ID
}

func (d *Daemon) resolveConsoleCwd(at *activeTask, reqCwd string) (string, error) {
	trimmed := strings.TrimSpace(reqCwd)
	if !d.cfg.RestrictCwd {
		if trimmed == "" {
			if at != nil {
				return at.wsHandle.Root, nil
			}
			if d.cfg.WorkDir != "" {
				return d.cfg.WorkDir, nil
			}
		}
		return trimmed, nil
	}

	var allowed []string
	if at != nil && strings.TrimSpace(at.wsHandle.Root) != "" {
		allowed = append(allowed, at.wsHandle.Root)
	}
	var explicitWorkDir bool
	workDirCanon := ""
	if wd := strings.TrimSpace(d.cfg.WorkDir); wd != "" {
		if cpath, err := canonicalPath(wd); err == nil {
			workDirCanon = cpath
		}
	}
	for _, r := range d.cfg.AllowedWorkRoots {
		if t := strings.TrimSpace(r); t != "" {
			allowed = append(allowed, t)
			if workDirCanon != "" {
				if rc, err := canonicalPath(t); err == nil && rc == workDirCanon {
					explicitWorkDir = true
				}
			}
		}
	}
	defaultWorktrees := ""
	if len(allowed) == 0 && strings.TrimSpace(d.cfg.WorkDir) != "" {
		defaultWorktrees = filepath.Join(d.cfg.WorkDir, "worktrees")
		allowed = append(allowed, defaultWorktrees)
	}
	if len(allowed) == 0 {
		return "", c.Errorf(c.CodeDenied, "console_exec denied: no allowed working directory")
	}

	var target string
	if trimmed == "" {
		if at != nil && strings.TrimSpace(at.wsHandle.Root) != "" {
			target = at.wsHandle.Root
		} else {
			target = allowed[0]
			if target == defaultWorktrees {
				if err := os.MkdirAll(target, 0o750); err != nil {
					return "", c.Errorf(c.CodeInternal, "create worktrees dir: %v", err)
				}
			}
		}
	} else if !filepath.IsAbs(trimmed) {
		target = filepath.Join(allowed[0], trimmed)
	} else {
		target = trimmed
	}

	canonTarget, err := canonicalPath(target)
	if err != nil {
		return "", c.Errorf(c.CodeInvalidArgument, "invalid cwd %q: %v", reqCwd, err)
	}
	if workDirCanon != "" && !explicitWorkDir {
		if canonTarget == workDirCanon || isWithinDir(canonTarget, filepath.Join(workDirCanon, "cache")) {
			return "", c.Errorf(c.CodeDenied, "console_exec cwd cannot target machine credential directory")
		}
	}
	for _, root := range allowed {
		canonRoot, rErr := canonicalPath(root)
		if rErr != nil {
			continue
		}
		if isWithinDir(canonTarget, canonRoot) {
			return canonTarget, nil
		}
	}
	return "", c.Errorf(c.CodeDenied, "console_exec cwd %q is outside allowed workspace", reqCwd)
}

func canonicalPath(p string) (string, error) {
	abs, err := filepath.Abs(p)
	if err != nil {
		return "", err
	}
	abs = filepath.Clean(abs)
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		return filepath.Clean(resolved), nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	// Walk up until an existing ancestor is found so symlinks on parent paths still resolve.
	var tail []string
	cur := abs
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return abs, nil
		}
		tail = append(tail, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			slices.Reverse(tail)
			parts := append([]string{resolved}, tail...)
			return filepath.Clean(filepath.Join(parts...)), nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
	}
}

func isWithinDir(target, root string) bool {
	rel, err := filepath.Rel(root, target)
	if err != nil {
		return false
	}
	if rel == "." {
		return true
	}
	return rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}
