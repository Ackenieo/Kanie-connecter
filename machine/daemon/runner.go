package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/provider"
)

func (d *Daemon) launchTask(runCtx context.Context, task c.Task, lease c.Lease, brief *c.Brief) {
	taskCtx, taskCancel := context.WithCancel(runCtx)
	at := &activeTask{
		task:   task,
		epoch:  lease.Epoch,
		holder: lease.Holder,
		head:   task.BaseChangeset,
		cancel: taskCancel,
		done:   make(chan struct{}),
	}

	d.mu.Lock()
	if d.killed {
		d.mu.Unlock()
		taskCancel()
		return
	}
	if _, exists := d.tasks[task.ID]; exists {
		d.mu.Unlock()
		taskCancel()
		return
	}
	if d.cfg.MachineID == "" && lease.Holder != "" {
		d.cfg.MachineID = lease.Holder
	}
	d.cachedProjs[task.Project] = true
	d.tasks[task.ID] = at
	d.mu.Unlock()

	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		defer close(at.done)
		defer d.removeTask(task.ID)
		defer taskCancel()
		d.executeTask(taskCtx, at, brief)
	}()
}

func (d *Daemon) executeTask(ctx context.Context, at *activeTask, brief *c.Brief) {
	_ = d.sendEnvelope(ctx, c.MsgTaskStart, c.TaskStart{
		Task:  at.task.ID,
		Epoch: at.epoch,
	})

	wsHandle, err := d.ws.Open(ctx, c.OpenRequest{
		Project: at.task.Project,
		Base:    at.task.BaseChangeset,
		Task:    at.task.ID,
		Machine: at.holder,
		User:    at.task.CreatedBy,
	})
	if err != nil {
		d.sendTaskResult(at, c.TaskFailed, c.TaskResult{
			Summary: "failed to open workspace",
			Error:   asContractErr(err),
		})
		return
	}
	at.wsHandle = wsHandle
	if wsHandle.Base != "" {
		at.setHead(wsHandle.Base)
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = d.ws.Close(closeCtx, wsHandle.ID, false)
	}()

	mcpURL := d.taskMCPURL(at.task.ID)
	mcpServers := d.buildTaskMCPServers(mcpURL)

	briefText := d.buildTaskBrief(at.task, brief)
	sess, err := d.spawnTaskProvider(ctx, at, provider.SpawnSpec{
		Task:          at.task.ID,
		Prompt:        at.task.Prompt,
		Brief:         briefText,
		WorkspaceRoot: wsHandle.Root,
		MCPServers:    mcpServers,
		Env: map[string]string{
			"MESH_MCP_URL": mcpURL,
			"MESH_TASK_ID": string(at.task.ID),
		},
	})
	if err != nil {
		d.sendTaskResult(at, c.TaskFailed, c.TaskResult{
			Summary: "failed to spawn provider",
			Error:   asContractErr(err),
		})
		return
	}
	at.setSession(sess)
	stopCancelWatch := context.AfterFunc(ctx, func() {
		cancelCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = sess.Cancel(cancelCtx)
	})
	defer stopCancelWatch()

	lastSummary, card, rich, exitCode, sawExit := d.streamTaskEvents(ctx, at, sess)
	if ctx.Err() != nil {
		cancelWaitCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		_ = sess.Cancel(cancelWaitCtx)
		cancel()
		d.sendTaskResult(at, c.TaskCancelled, c.TaskResult{
			Summary:   "task cancelled",
			Changeset: at.getHead(),
		})
		return
	}

	snapCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	_, _ = d.snapshotAndEmit(snapCtx, at, "auto: task complete")
	cancel()

	state := c.TaskSucceeded
	var resErr *c.Error
	if !sawExit || exitCode != 0 {
		state = c.TaskFailed
		card = nil
		rich = nil
		resErr = c.Errorf(c.CodeInternal, "provider exited with code %d", exitCode)
	}
	if lastSummary == "" {
		lastSummary = fmt.Sprintf("task %s (%s)", state, d.prov.Name())
	}
	if len(lastSummary) > c.MaxSummaryBytes {
		lastSummary = lastSummary[:c.MaxSummaryBytes]
	}
	// A rich task's final reply is its last structured message: stamp the
	// outcome onto it so the chat shows the terminal sticker, not a stale one.
	if rich != nil {
		rich = finalRichMessage(*rich, state)
	}
	d.sendTaskResult(at, state, c.TaskResult{
		Summary:      lastSummary,
		Changeset:    at.getHead(),
		Error:        resErr,
		TelegramCard: card,
		Rich:         rich,
	})
}

// finalRichMessage decorates the final reply with the task outcome.
func finalRichMessage(msg c.RichMessage, state c.TaskState) *c.RichMessage {
	switch state {
	case c.TaskSucceeded:
		msg.Sticker = c.StickerSuccess
		msg.Tone = c.ToneSuccess
	case c.TaskFailed:
		msg.Sticker = c.StickerFailure
		msg.Tone = c.ToneDanger
	case c.TaskCancelled:
		msg.Sticker = c.StickerBlocked
		msg.Tone = c.ToneWarning
	default:
		msg.Sticker = c.StickerWarning
		msg.Tone = c.ToneWarning
	}
	msg.Normalize()
	if !msg.Valid() {
		return nil
	}
	return &msg
}

// spawnTaskProvider starts the primary provider and falls back to any other
// registered local CLI when the primary binary is missing or broken.
func (d *Daemon) spawnTaskProvider(ctx context.Context, at *activeTask, spec provider.SpawnSpec) (provider.Session, error) {
	sess, primaryErr := d.prov.Spawn(ctx, spec)
	if primaryErr == nil {
		return sess, nil
	}
	primaryName := strings.ToLower(strings.TrimSpace(d.prov.Name()))
	seen := map[string]bool{primaryName: true}
	var tried []string
	var lastErr error
	for _, rawCLI := range d.cfg.AvailableCLIs {
		cliName := strings.ToLower(strings.TrimSpace(rawCLI))
		if cliName == "" || seen[cliName] {
			continue
		}
		seen[cliName] = true
		cand := d.providerByName(cliName)
		candSess, err := cand.Spawn(ctx, spec)
		if err == nil {
			d.emitTaskEvent(ctx, at, c.EventProgress, fmt.Sprintf("provider %s spawn failed; fell back to %s", d.prov.Name(), cand.Name()), nil)
			return candSess, nil
		}
		tried = append(tried, cliName)
		lastErr = err
	}
	if len(tried) > 0 && lastErr != nil {
		return nil, fmt.Errorf("%w (fallback %s also failed: %s)", primaryErr, strings.Join(tried, ","), lastErr.Error())
	}
	return nil, primaryErr
}

func (d *Daemon) streamTaskEvents(ctx context.Context, at *activeTask, sess provider.Session) (lastSummary string, card *c.TelegramCard, rich *c.RichMessage, exitCode int, sawExit bool) {
	for ev := range sess.Events() {
		if ctx.Err() != nil {
			break
		}
		switch ev.Kind {
		case "text":
			if ev.Text == "" {
				continue
			}
			if richTask(at.task) {
				summary, msg := parseRichReply(at.task, ev.Text)
				lastSummary = summary
				if msg != nil {
					// A parsed reply is already the presentation; stream it
					// verbatim so the chat shows the real card, not a preview.
					rich = msg
					d.emitRichEvent(ctx, at, msg)
					continue
				}
				d.emitRichEvent(ctx, at, progressRich(providerEvent{Kind: ev.Kind, Text: summary}))
				continue
			}
			lastSummary, card = telegramChatSummary(at.task, ev.Text)
			d.emitTaskEvent(ctx, at, c.EventProgress, lastSummary, nil)
		case "tool_call":
			d.emitTaskEvent(ctx, at, c.EventToolCall, ev.Text, nil)
			if richTask(at.task) {
				d.emitRichEvent(ctx, at, progressRich(providerEvent{Kind: ev.Kind, Text: ev.Text}))
			}
		case "tool_write":
			d.emitTaskEvent(ctx, at, c.EventToolCall, ev.Text, nil)
			if richTask(at.task) {
				d.emitRichEvent(ctx, at, progressRich(providerEvent{Kind: ev.Kind, Text: ev.Text}))
			}
			if ev.WroteFile {
				_, _ = d.snapshotAndEmit(ctx, at, "auto: "+ev.Text)
			}
		case "exit":
			exitCode = ev.ExitCode
			sawExit = true
		}
	}
	return lastSummary, card, rich, exitCode, sawExit
}

// emitRichEvent publishes one RichMessage as a task event. Data is the
// canonical payload; Text stays empty so the broker never flattens it.
func (d *Daemon) emitRichEvent(ctx context.Context, at *activeTask, msg *c.RichMessage) {
	if msg == nil {
		return
	}
	msg.Normalize()
	if !msg.Valid() {
		return
	}
	data, err := json.Marshal(msg)
	if err != nil || len(data) > c.MaxRichBytes {
		return
	}
	d.emitTaskEvent(ctx, at, c.EventRich, "", data)
}

func (d *Daemon) buildTaskMCPServers(mcpURL string) []provider.MCPServerConfig {
	if d.mcpBin == "" || mcpURL == "" {
		return nil
	}
	return []provider.MCPServerConfig{{
		Name:    "mesh",
		Command: d.mcpBin,
		Args:    []string{"mcp-stdio", "-url", mcpURL},
		URL:     mcpURL,
	}}
}

func (d *Daemon) buildAuthorityBrief(brief *c.Brief) string {
	var parts []string
	cliList := strings.Join(d.cfg.AvailableCLIs, ", ")
	if cliList == "" {
		cliList = d.prov.Name()
	}
	parts = append(parts, fmt.Sprintf(
		"[Mesh Authority Runtime] Machine=%s, authority=%s, local CLIs=[%s]. "+
			"You have the `mesh` MCP server connected: use `mesh_machine_list` to inspect machines in the mesh, "+
			"`mesh_delegate` / `mesh_machine_call` to work across machines, and `agent_spawn(provider, prompt)` to run another local CLI. "+
			"Answer the user request below directly.",
		d.cfg.MachineID, d.prov.Name(), cliList,
	))
	if brief != nil && strings.TrimSpace(brief.Text) != "" {
		parts = append(parts, brief.Text)
	}
	return strings.Join(parts, "\n\n")
}

func (d *Daemon) sendTaskResult(at *activeTask, state c.TaskState, res c.TaskResult) {
	if len(res.Summary) > c.MaxSummaryBytes {
		res.Summary = res.Summary[:c.MaxSummaryBytes]
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = d.sendEnvelope(ctx, c.MsgTaskResult, c.TaskResultMsg{
		Task:   at.task.ID,
		Epoch:  at.epoch,
		State:  state,
		Result: res,
	})
}

func (d *Daemon) emitTaskEvent(ctx context.Context, at *activeTask, kind c.TaskEventKind, text string, data json.RawMessage) {
	if len(text) > c.MaxEventTextBytes {
		text = text[:c.MaxEventTextBytes]
	}
	_ = d.sendEnvelope(ctx, c.MsgTaskEvent, c.TaskEvent{
		Task:  at.task.ID,
		Epoch: at.epoch,
		Seq:   at.nextSeq(),
		Kind:  kind,
		At:    d.clock.Now(),
		Text:  text,
		Data:  data,
	})
}

func (d *Daemon) snapshotAndEmit(ctx context.Context, at *activeTask, reason string) (c.SnapshotResult, error) {
	if at == nil || at.wsHandle.ID == "" {
		return c.SnapshotResult{}, c.Errorf(c.CodeInvalidArgument, "no active workspace")
	}
	res, err := d.ws.Snapshot(ctx, at.wsHandle.ID, c.SnapshotMeta{
		Task:    at.task.ID,
		Machine: at.holder,
		User:    at.task.CreatedBy,
		Reason:  reason,
	})
	if err != nil {
		return res, err
	}
	if res.Changeset != "" {
		at.setHead(res.Changeset)
	}
	if res.Created {
		data, _ := json.Marshal(c.SnapshotEvent{
			Changeset: res.Changeset,
			Parent:    res.Parent,
			Reason:    reason,
		})
		d.emitTaskEvent(ctx, at, c.EventSnapshot, reason, data)
	}
	return res, nil
}

func (d *Daemon) canClaim(tid c.TaskID) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.killed {
		return false
	}
	if _, exists := d.tasks[tid]; exists {
		return false
	}
	return len(d.tasks) < d.cfg.MaxTasks
}

func (d *Daemon) runningTasks() []c.RunningTask {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]c.RunningTask, 0, len(d.tasks))
	for _, at := range d.tasks {
		out = append(out, c.RunningTask{Task: at.task.ID, Epoch: at.epoch})
	}
	return out
}

func (d *Daemon) removeTask(id c.TaskID) {
	d.mu.Lock()
	delete(d.tasks, id)
	d.mu.Unlock()
}

func (d *Daemon) abandonTasks(ids []c.TaskID) {
	for _, id := range ids {
		d.cancelTask(id, "lease abandoned")
	}
}

func (d *Daemon) cancelTask(id c.TaskID, _ string) {
	d.mu.Lock()
	at := d.tasks[id]
	d.mu.Unlock()
	if at != nil {
		at.cancel()
	}
}

func (d *Daemon) markKilled() {
	d.mu.Lock()
	d.killed = true
	d.mu.Unlock()
}

func (d *Daemon) isKilled() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.killed
}

func (d *Daemon) cancelAllSessions(_ string) {
	d.mu.Lock()
	taskCancels := make([]context.CancelFunc, 0, len(d.tasks))
	for _, at := range d.tasks {
		taskCancels = append(taskCancels, at.cancel)
	}
	agentCancels := make([]context.CancelFunc, 0, len(d.agents))
	for _, ag := range d.agents {
		agentCancels = append(agentCancels, ag.cancel)
	}
	consoles := make([]*daemonConsole, 0, len(d.consoles))
	for id, dc := range d.consoles {
		consoles = append(consoles, dc)
		delete(d.consoles, id)
	}
	d.mu.Unlock()

	for _, fn := range taskCancels {
		fn()
	}
	for _, fn := range agentCancels {
		fn()
	}
	for _, dc := range consoles {
		if dc.cancel != nil {
			dc.cancel()
		}
		_ = dc.sess.Close()
	}
}
