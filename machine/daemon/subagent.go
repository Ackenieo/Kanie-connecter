package daemon

import (
	"context"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/machine/provider"
)

func (d *Daemon) spawnSubAgent(ctx context.Context, at *activeTask, args c.AgentSpawnArgs) (c.AgentSession, error) {
	name := args.Provider
	if name == "" {
		name = "claude"
	}
	prov := d.prov
	if name != d.cfg.Provider || prov == nil {
		var err error
		prov, err = resolveProvider(name, "")
		if err != nil {
			return c.AgentSession{}, err
		}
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

	agCtx, agCancel := context.WithCancel(context.Background())
	sess, err := prov.Spawn(agCtx, provider.SpawnSpec{
		Prompt:        args.Prompt,
		WorkspaceRoot: wsHandle.Root,
	})
	if err != nil {
		agCancel()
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
		info:     info,
		session:  sess,
		wsHandle: wsHandle,
		cancel:   agCancel,
		done:     make(chan struct{}),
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
