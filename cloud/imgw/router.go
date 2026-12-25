package imgw

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

const progressFlushInterval = 1 * time.Second

// Run starts the IM inbound loop and periodic progress flusher until ctx is
// cancelled.
func (g *Gateway) Run(ctx context.Context) error {
	if g.deps.IM == nil {
		return c.Errorf(c.CodeInvalidArgument, "IM adapter required")
	}

	flushCtx, cancelFlush := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		g.runProgressFlusher(flushCtx)
	}()

	err := g.deps.IM.Run(ctx, g.handleInbound)
	cancelFlush()
	wg.Wait()
	return err
}

func (g *Gateway) runProgressFlusher(ctx context.Context) {
	ticker := time.NewTicker(progressFlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			_ = g.FlushProgress(ctx)
		}
	}
}

func (g *Gateway) handleInbound(ctx context.Context, in c.IMInbound) {
	if in.Confirm != "" {
		g.handleConfirmDecision(ctx, in)
		return
	}
	if in.Document != nil {
		g.handleDocument(ctx, in)
		return
	}

	cmd := strings.ToLower(strings.TrimSpace(in.Command))
	switch cmd {
	case "":
		return
	case "start", "help":
		g.reply(ctx, in.Chat, "Machine Mesh bot ready. Commands: /bind <code>, /mesh <alias|auto>, /clt <client>, /md <model>, /eft <level>, /ctx, /new, /flowcreate <name> <arrangement>, /flowlist [name], /flowdel <name>, /flow <name> <prompt>, /flow default <name|off>, /task <prompt>, /status <id>, /cancel <id>, /key, /push <machine> <dst_path> (or send a plain message / file after binding).")
	case "bind":
		g.handleBind(ctx, in)
	case "mesh":
		g.handleMesh(ctx, in)
	case "clt":
		g.handleClient(ctx, in)
	case "md":
		g.handleModel(ctx, in)
	case "eft":
		g.handleEffort(ctx, in)
	case "ctx":
		g.handleCtx(ctx, in)
	case "new":
		g.handleNewSession(ctx, in)
	case "flowcreate":
		g.handleFlowCreate(ctx, in)
	case "flowlist":
		g.handleFlowList(ctx, in)
	case "flowdel":
		g.handleFlowDel(ctx, in)
	case "flow":
		g.handleFlow(ctx, in)
	case "task", "chat":
		g.handleTask(ctx, in)
	case "status":
		g.handleStatus(ctx, in)
	case "cancel":
		g.handleCancel(ctx, in)
	case "key":
		g.handleKey(ctx, in)
	case "push":
		g.handlePush(ctx, in)
	default:
		g.reply(ctx, in.Chat, "unknown command; available: /bind, /mesh, /clt, /md, /eft, /ctx, /new, /flowcreate, /flowlist, /flowdel, /flow, /task, /status, /cancel, /key, /push")
	}
}

func (g *Gateway) handleBind(ctx context.Context, in c.IMInbound) {
	if g.deps.Dir == nil {
		g.reply(ctx, in.Chat, "directory unavailable")
		return
	}
	code := strings.TrimSpace(in.Args)
	if code == "" {
		g.reply(ctx, in.Chat, "usage: /bind <code>")
		return
	}
	user, err := g.deps.Dir.BindIM(ctx, code, in.From)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("bind failed: %s", safeErrorText(err)))
		return
	}

	g.recordBoundChat(ctx, user.ID, in.From, in.Chat)
	g.appendAudit(ctx, c.AuditEvent{
		Kind:       c.AuditUserBind,
		Actor:      string(user.ID),
		OnBehalfOf: user.ID,
		Allowed:    true,
		Detail:     fmt.Sprintf("%s:%s", in.From.Platform, in.From.UserID),
	})
	g.reply(ctx, in.Chat, fmt.Sprintf("bound %s (%s)", user.Name, user.ID))
}

func (g *Gateway) handleKey(ctx context.Context, in c.IMInbound) {
	if g.deps.Dir == nil || g.deps.BootKey == nil {
		g.reply(ctx, in.Chat, "boot key service unavailable")
		return
	}
	user, err := g.deps.Dir.ResolveIM(ctx, in.From)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("auth required: %s", safeErrorText(err)))
		return
	}
	if user.Disabled {
		g.reply(ctx, in.Chat, "user is disabled")
		return
	}
	g.recordBoundChat(ctx, user.ID, in.From, in.Chat)
	store, ok := g.deps.Dir.(c.IMChatStore)
	if !ok {
		g.reply(ctx, in.Chat, "boot key policy store unavailable")
		return
	}
	allowed, err := store.CanReceiveBootKey(ctx, user.ID)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("key check failed: %s", safeErrorText(err)))
		return
	}
	if !allowed {
		g.appendAudit(ctx, c.AuditEvent{
			Kind:       c.AuditAuthDenied,
			Actor:      string(user.ID),
			OnBehalfOf: user.ID,
			Allowed:    false,
			Code:       c.CodeDenied,
			Detail:     "im /key denied: user not eligible for boot key",
		})
		g.reply(ctx, in.Chat, "boot key access denied: connect a machine with a key file first or ask an admin to grant access")
		return
	}
	if err := g.sendBootKeyToChat(ctx, in.Chat, g.deps.BootKey.KeyID(), g.deps.BootKey.PrivateKeyPEM()); err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("send key failed: %s", safeErrorText(err)))
	}
}

func (g *Gateway) handleDocument(ctx context.Context, in c.IMInbound) {
	if g.deps.Dir == nil || g.deps.OnDocumentStaged == nil {
		g.reply(ctx, in.Chat, "file staging unavailable")
		return
	}
	downloader, ok := g.deps.IM.(c.IMDocumentDownloader)
	if !ok {
		g.reply(ctx, in.Chat, "IM document download unsupported")
		return
	}
	user, err := g.deps.Dir.ResolveIM(ctx, in.From)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("auth required: %s", safeErrorText(err)))
		return
	}
	if user.Disabled {
		g.reply(ctx, in.Chat, "user is disabled")
		return
	}
	g.recordBoundChat(ctx, user.ID, in.From, in.Chat)

	doc := *in.Document
	if doc.Size > c.MaxTelegramDocumentBytes {
		g.reply(ctx, in.Chat, fmt.Sprintf("file too large (max %d bytes)", c.MaxTelegramDocumentBytes))
		return
	}
	rc, err := downloader.DownloadDocument(ctx, doc.FileID)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("download failed: %s", safeErrorText(err)))
		return
	}
	defer rc.Close()

	staged, err := g.deps.OnDocumentStaged(ctx, user, doc, rc)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("stage failed: %s", safeErrorText(err)))
		return
	}
	g.mu.Lock()
	g.stagedXfer[user.ID] = stagedXferEntry{
		xferID:   staged.Transfer.ID,
		grant:    staged.DownloadGrant,
		fileName: staged.Transfer.FileName,
	}
	g.mu.Unlock()
	g.reply(ctx, in.Chat, fmt.Sprintf("Staged %s (%d B) as %s. Use /push <machine> <dst_path> to deliver.",
		staged.Transfer.FileName, staged.Transfer.Size, staged.Transfer.ID))
}

func (g *Gateway) handlePush(ctx context.Context, in c.IMInbound) {
	if g.deps.Dir == nil || g.deps.OnXferDeliver == nil {
		g.reply(ctx, in.Chat, "file push unavailable")
		return
	}
	user, err := g.deps.Dir.ResolveIM(ctx, in.From)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("auth required: %s", safeErrorText(err)))
		return
	}
	if user.Disabled {
		g.reply(ctx, in.Chat, "user is disabled")
		return
	}
	parts := strings.Fields(strings.TrimSpace(in.Args))
	if len(parts) < 2 {
		g.reply(ctx, in.Chat, "usage: /push <machine_id_or_name> <dst_path>")
		return
	}
	machineRef := parts[0]
	dstPath := strings.Join(parts[1:], " ")

	g.mu.Lock()
	entry, ok := g.stagedXfer[user.ID]
	g.mu.Unlock()
	if !ok {
		g.reply(ctx, in.Chat, "no staged file yet; send a document to the bot first")
		return
	}
	if err := g.deps.OnXferDeliver(ctx, user, entry.xferID, machineRef, dstPath, entry.grant); err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("push failed: %s", safeErrorText(err)))
		return
	}
	g.reply(ctx, in.Chat, fmt.Sprintf("Delivered %s (%s) to %s:%s", entry.fileName, entry.xferID, machineRef, dstPath))
}

func (g *Gateway) handleTask(ctx context.Context, in c.IMInbound) {
	if g.deps.Dir == nil || g.deps.Tasks == nil {
		g.reply(ctx, in.Chat, "task service unavailable")
		return
	}
	user, err := g.deps.Dir.ResolveIM(ctx, in.From)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("auth required: %s", safeErrorText(err)))
		return
	}
	if user.Disabled {
		g.reply(ctx, in.Chat, "denied: user account is disabled")
		return
	}
	g.recordBoundChat(ctx, user.ID, in.From, in.Chat)

	prompt := strings.TrimSpace(in.Args)
	if prompt == "" {
		g.reply(ctx, in.Chat, "usage: /task <prompt>")
		return
	}

	routing, _ := g.loadUserRouting(ctx, user)
	if routing.DefaultWorkflow != "" && g.deps.Workflows != nil {
		g.startWorkflowFromIM(ctx, in, user, routing.DefaultWorkflow, prompt)
		return
	}
	sess, _ := g.resolveOrRotateIMSession(ctx, user, routing)
	task, err := g.deps.Tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy:       user.ID,
		Project:         sess.ProjectID,
		Prompt:          prompt,
		IMSessionID:     sess.ID,
		ResumeSessionID: sess.ProviderSessionID,
		BaseChangeset:   sess.LastChangeset,
		TargetMachine:   routing.MachineID,
		Client:          routing.Client,
		Model:           routing.Model,
		Effort:          routing.Effort,
	})
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("task rejected: %s", safeErrorText(err)))
		return
	}
	if g.deps.OnTaskSubmitted != nil {
		g.deps.OnTaskSubmitted(ctx, task)
	}

	initialText := formatTaskSummary(task)
	if g.deps.IM != nil {
		if ref, err := g.deps.IM.Send(ctx, in.Chat, initialText); err == nil {
			g.trackTaskProgress(task.ID, ref, initialText)
		}
	}
}

func (g *Gateway) handleStatus(ctx context.Context, in c.IMInbound) {
	rawID := strings.TrimSpace(in.Args)
	if rawID == "" {
		g.reply(ctx, in.Chat, "usage: /status <task_id|wfr_...>")
		return
	}
	if strings.HasPrefix(rawID, c.PrefixWorkflowRun) {
		if g.deps.Dir == nil || g.deps.Workflows == nil {
			g.reply(ctx, in.Chat, "workflow service unavailable")
			return
		}
		user, err := g.deps.Dir.ResolveIM(ctx, in.From)
		if err != nil {
			g.reply(ctx, in.Chat, fmt.Sprintf("auth required: %s", safeErrorText(err)))
			return
		}
		run, err := g.deps.Workflows.GetRun(ctx, user, c.WorkflowRunID(rawID))
		if err != nil {
			g.reply(ctx, in.Chat, fmt.Sprintf("status failed: %s", safeErrorText(err)))
			return
		}
		g.reply(ctx, in.Chat, formatWorkflowRunSummary(run))
		return
	}
	if g.deps.Dir == nil || g.deps.Tasks == nil {
		g.reply(ctx, in.Chat, "task service unavailable")
		return
	}
	user, err := g.deps.Dir.ResolveIM(ctx, in.From)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("auth required: %s", safeErrorText(err)))
		return
	}
	if user.Disabled {
		g.reply(ctx, in.Chat, "denied: user account is disabled")
		return
	}
	id := c.TaskID(rawID)
	task, err := g.deps.Tasks.Get(ctx, id)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("status failed: %s", safeErrorText(err)))
		return
	}
	if task.CreatedBy != user.ID && user.Role != c.RoleAdmin {
		g.reply(ctx, in.Chat, "denied: task belongs to another user")
		return
	}
	g.reply(ctx, in.Chat, formatTaskSummary(task))
}

func (g *Gateway) handleCancel(ctx context.Context, in c.IMInbound) {
	if g.deps.Dir == nil || g.deps.Tasks == nil {
		g.reply(ctx, in.Chat, "task service unavailable")
		return
	}
	user, err := g.deps.Dir.ResolveIM(ctx, in.From)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("auth required: %s", safeErrorText(err)))
		return
	}
	g.recordBoundChat(ctx, user.ID, in.From, in.Chat)

	rawID := strings.TrimSpace(in.Args)
	if rawID == "" {
		g.reply(ctx, in.Chat, "usage: /cancel <task_id|wfr_...>")
		return
	}
	if strings.HasPrefix(rawID, c.PrefixWorkflowRun) {
		if g.deps.Workflows == nil {
			g.reply(ctx, in.Chat, "workflow service unavailable")
			return
		}
		if err := g.deps.Workflows.CancelRun(ctx, user, c.WorkflowRunID(rawID)); err != nil {
			g.reply(ctx, in.Chat, fmt.Sprintf("cancel failed: %s", safeErrorText(err)))
			return
		}
		g.reply(ctx, in.Chat, fmt.Sprintf("cancelled workflow run %s", rawID))
		return
	}
	id := c.TaskID(rawID)
	before, _ := g.deps.Tasks.Get(ctx, id)
	if err := g.deps.Tasks.Cancel(ctx, id, user); err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("cancel failed: %s", safeErrorText(err)))
		return
	}
	if g.deps.OnTaskCancelled != nil && before.Assigned != "" {
		g.deps.OnTaskCancelled(ctx, before)
	}
	g.reply(ctx, in.Chat, fmt.Sprintf("cancelled task %s", id))
}

func (g *Gateway) reply(ctx context.Context, chat c.IMChat, text string) {
	if g.deps.IM == nil {
		return
	}
	// Best-effort reply back to the originating chat.
	_, _ = g.deps.IM.Send(ctx, chat, text)
}

func formatTaskSummary(t c.Task) string {
	var parts []string
	parts = append(parts, fmt.Sprintf("Task %s [%s]", t.ID, t.State))
	if t.HeadChangeset != "" {
		parts = append(parts, "head="+string(t.HeadChangeset))
	}
	if t.Assigned != "" {
		parts = append(parts, "machine="+string(t.Assigned))
	}
	if t.Client != "" {
		parts = append(parts, "client="+t.Client)
	}
	if t.Model != "" {
		parts = append(parts, "model="+t.Model)
	}
	if t.Effort != "" {
		parts = append(parts, "effort="+t.Effort)
	}
	if t.Result != nil {
		if t.Result.Changeset != "" && t.Result.Changeset != t.HeadChangeset {
			parts = append(parts, "changeset="+string(t.Result.Changeset))
		}
		if t.Result.Summary != "" {
			parts = append(parts, "summary="+t.Result.Summary)
		}
		if t.Result.Error != nil {
			parts = append(parts, "error="+t.Result.Error.Error())
		}
	}
	return strings.Join(parts, " ")
}

func safeErrorText(err error) string {
	var ce *c.Error
	if errors.As(err, &ce) {
		return ce.Error()
	}
	return string(c.CodeInternal)
}
