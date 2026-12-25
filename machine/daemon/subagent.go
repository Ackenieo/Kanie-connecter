package daemon

import (
	"context"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/provider"
)

func (d *Daemon) spawnSubAgent(ctx context.Context, at *activeTask, role c.CallerRole, hop int, args c.AgentSpawnArgs) (c.AgentSession, error) {
	prompt := args.Prompt
	if len(args.SnippetLabels) > 0 {
		if !c.CanUseTeamLeadMemory(role) {
			return c.AgentSession{}, c.Errorf(c.CodeDenied, "snippet_labels requires team_lead role (denied for %s)", role)
		}
		snips, err := d.fetchSnippetsByLabels(ctx, at, role, args.SnippetLabels)
		if err != nil {
			return c.AgentSession{}, err
		}
		if block := formatSnippetContextBlock(snips); block != "" {
			prompt = block + "\n\n" + prompt
		}
	}

	prov := resolveProvider(args.Provider, d.cfg.ProviderBin)
	if d.cfg.ProviderImpl != nil && d.cfg.Provider == args.Provider {
		prov = d.cfg.ProviderImpl
	}
	var wsHandle c.WorkspaceHandle
	if args.Project != "" || at != nil {
		proj := args.Project
		if proj == "" {
			proj = at.task.Project
		}
		base := args.BaseChangeset
		if base == "" && at != nil {
			base = at.getHead()
		}
		var taskID c.TaskID
		var machineID c.MachineID
		var userID c.UserID
		if at != nil {
			taskID, machineID, userID = at.task.ID, at.holder, at.task.CreatedBy
		}
		var err error
		wsHandle, err = d.ws.Open(ctx, c.OpenRequest{
			Project: proj, Base: base, Task: taskID, Machine: machineID, User: userID,
		})
		if err != nil {
			return c.AgentSession{}, err
		}
	}

	subRouteID := string(c.NewAgentID())
	d.mu.Lock()
	d.subagentMCP[subRouteID] = subagentEntry{parent: at, hop: hop}
	d.mu.Unlock()

	subURL := d.subagentMCPURL(subRouteID)
	env := map[string]string{"MESH_AGENT_ROLE": string(c.RoleSubagent)}
	if subURL != "" {
		env["MESH_MCP_URL"] = subURL
	}
	if sec := d.localSecretValue(); sec != "" {
		env["MESH_MCP_SECRET"] = sec
	}

	agCtx, agCancel := context.WithCancel(context.Background())
	sess, err := prov.Spawn(agCtx, provider.SpawnSpec{
		Prompt:        prompt,
		WorkspaceRoot: wsHandle.Root,
		MCPServers:    d.buildTaskMCPServers(subURL),
		Env:           env,
	})
	if err != nil {
		agCancel()
		d.mu.Lock()
		delete(d.subagentMCP, subRouteID)
		d.mu.Unlock()
		if wsHandle.ID != "" {
			_ = d.ws.Close(context.Background(), wsHandle.ID, true)
		}
		return c.AgentSession{}, err
	}

	info := c.AgentSession{
		SessionID: sess.ID(),
		Provider:  prov.Name(),
		State:     "running",
		Workspace: wsHandle.ID,
		Head:      wsHandle.Base,
	}
	ag := &subAgent{
		info:       info,
		mcpRouteID: subRouteID,
		session:    sess,
		wsHandle:   wsHandle,
		cancel:     agCancel,
		done:       make(chan struct{}),
	}
	d.mu.Lock()
	d.agents[info.SessionID] = ag
	d.mu.Unlock()

	d.wg.Add(1)
	go d.watchSubAgent(ag)
	return info, nil
}

func (d *Daemon) watchSubAgent(ag *subAgent) {
	defer d.wg.Done()
	defer close(ag.done)
	exitCode := 0
	for ev := range ag.session.Events() {
		if ev.WroteFile && ag.wsHandle.ID != "" {
			if snap, err := d.ws.Snapshot(context.Background(), ag.wsHandle.ID, c.SnapshotMeta{
				Agent: c.AgentID(ag.info.SessionID), Reason: "auto: subagent write",
			}); err == nil && snap.Changeset != "" {
				ag.mu.Lock()
				ag.info.Head = snap.Changeset
				ag.mu.Unlock()
			}
		}
		if ev.Kind == "exit" {
			exitCode = ev.ExitCode
		}
	}
	if ag.wsHandle.ID != "" {
		if snap, err := d.ws.Snapshot(context.Background(), ag.wsHandle.ID, c.SnapshotMeta{
			Agent: c.AgentID(ag.info.SessionID), Reason: "auto: subagent exit",
		}); err == nil && snap.Changeset != "" {
			ag.mu.Lock()
			ag.info.Head = snap.Changeset
			ag.mu.Unlock()
		}
		_ = d.ws.Close(context.Background(), ag.wsHandle.ID, false)
	}
	ag.mu.Lock()
	if ag.info.State == "running" {
		ag.info.State = "exited"
	}
	code := exitCode
	ag.info.ExitCode = &code
	ag.mu.Unlock()

	if ag.mcpRouteID != "" {
		d.mu.Lock()
		delete(d.subagentMCP, ag.mcpRouteID)
		d.mu.Unlock()
	}
}

func (d *Daemon) cancelSubAgent(ctx context.Context, sessionID string) (c.AgentSession, error) {
	d.mu.Lock()
	ag := d.agents[sessionID]
	d.mu.Unlock()
	if ag == nil {
		return c.AgentSession{}, c.Errorf(c.CodeNotFound, "session %s", sessionID)
	}
	ag.mu.Lock()
	ag.info.State = "cancelled"
	sess := ag.session
	ag.mu.Unlock()

	ag.cancel()
	if err := sess.Cancel(ctx); err != nil {
		return c.AgentSession{}, err
	}
	<-ag.done

	ag.mu.Lock()
	info := ag.info
	ag.mu.Unlock()
	return info, nil
}
