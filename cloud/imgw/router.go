package imgw

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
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
	refresh := time.NewTicker(ProgressDebounce)
	defer refresh.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-refresh.C:
			g.refreshSubmittedTasks(ctx)
		case <-ticker.C:
			if err := g.FlushProgress(ctx); err != nil && ctx.Err() == nil {
				log.Printf("imgw: flush task progress: %s", safeErrorText(err))
			}
		}
	}
}

func (g *Gateway) handleInbound(ctx context.Context, in c.IMInbound) {
	if in.From.Platform != in.Chat.Platform {
		return
	}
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
		g.reply(ctx, in.Chat, "Machine Mesh bot ready. Commands: /bind <code>, /task <prompt>, /chat <prompt>, /rich <prompt>, /status <task_id>, /cancel <task_id>, /key, /push <machine> <dst_path>, /approve|/deny <confirm_id> (or send a plain message after binding to run a task). Text, photos, files, voice and stickers are accepted; send a document before /push.")
	case "bind":
		g.handleBind(ctx, in)
	case "task", "chat", "rich":
		g.handleTask(ctx, in, cmd)
	case "approve", "deny":
		g.handleTextConfirm(ctx, in, cmd == "approve")
	case mediaCommand:
		g.handleMedia(ctx, in)
	case taskPickerCommand:
		g.handleTaskPicker(ctx, in)
	case "status":
		g.handleStatus(ctx, in)
	case "cancel":
		g.handleCancel(ctx, in)
	case "key":
		g.handleKey(ctx, in)
	case "push":
		g.handlePush(ctx, in)
	default:
		g.reply(ctx, in.Chat, "unknown command; available: /bind, /task, /chat, /rich, /status, /cancel, /approve, /deny, /key, /push")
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
	if !privateKeyChat(ctx, g.deps.IM, in.Chat) {
		g.reply(ctx, in.Chat, "key access denied: use a verified private file channel")
		return
	}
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
	adapter := adapterForChat(g.deps.IM, in.Chat)
	if _, ok := adapter.(c.IMDocumentDownloader); !ok {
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
	if doc.Size < 0 || doc.Size > c.MaxTelegramDocumentBytes {
		g.reply(ctx, in.Chat, fmt.Sprintf("file too large (max %d bytes)", c.MaxTelegramDocumentBytes))
		return
	}
	rc, err := openDocument(ctx, adapter, doc.FileID)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("download failed: %s", safeErrorText(err)))
		return
	}
	defer rc.Close()

	staged, err := g.deps.OnDocumentStaged(ctx, user, doc, &documentReader{rc, c.MaxTelegramDocumentBytes})
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("stage failed: %s", safeErrorText(err)))
		return
	}
	g.mu.Lock()
	now := g.now()
	for k, old := range g.stagedXfer {
		if !old.expires.After(now) {
			delete(g.stagedXfer, k)
		}
	}
	g.stagedXfer[stageKey{user.ID, in.Chat, in.From}] = stagedXferEntry{
		expires:  now.Add(c.DefaultXferGrantTTL),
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

	// Reserve before dispatch. A second command may arrive while the first is in flight.
	k := stageKey{user.ID, in.Chat, in.From}
	g.mu.Lock()
	entry, ok := g.stagedXfer[k]
	delete(g.stagedXfer, k)
	g.mu.Unlock()
	if !ok || (!entry.expires.IsZero() && !entry.expires.After(g.now())) {
		g.reply(ctx, in.Chat, "no staged file yet; send a document to the bot first")
		return
	}
	if err := g.deps.OnXferDeliver(ctx, user, entry.xferID, machineRef, dstPath, entry.grant); err != nil {
		if c.IsCode(err, c.CodeMachineOffline) || c.IsCode(err, c.CodeUnavailable) {
			g.mu.Lock()
			if _, newer := g.stagedXfer[k]; !newer {
				g.stagedXfer[k] = entry
			}
			g.mu.Unlock()
		}
		g.reply(ctx, in.Chat, fmt.Sprintf("push failed: %s", safeErrorText(err)))
		return
	}
	g.reply(ctx, in.Chat, fmt.Sprintf("Delivered %s (%s) to %s:%s", entry.fileName, entry.xferID, machineRef, dstPath))
}

func (g *Gateway) handleTask(ctx context.Context, in c.IMInbound, cmd string) {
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

	prompt := strings.TrimSpace(in.Args)
	if prompt == "" {
		g.reply(ctx, in.Chat, "usage: /"+cmd+" <prompt>")
		return
	}

	var replyFormat string
	caps := capabilities(adapterForChat(g.deps.IM, in.Chat))
	switch cmd {
	case "chat":
		if caps.Cards {
			replyFormat = c.ReplyTelegramCard
		}
	case "rich":
		replyFormat = c.ReplyRich
	}
	if picker, ok := g.deps.IM.(buttonPicker); ok && caps.InlineButtons {
		g.showTaskPicker(ctx, picker, in, user, prompt, replyFormat)
		return
	}
	g.submitTask(ctx, in.Chat, user.ID, prompt, replyFormat, "", c.IMMessageRef{})
}

// handleMedia answers an attachment-only message. The cloud keeps the manifest
// but the task pipeline is text-only, so the bot explains the next step instead
// of dropping the update silently.
func (g *Gateway) handleMedia(ctx context.Context, in c.IMInbound) {
	manifest := strings.TrimSpace(in.Args)
	if manifest == "" {
		manifest = "宸叉敹鍒伴檮浠躲€?
	}
	g.reply(ctx, in.Chat, manifest+"\n浠诲姟鍙帴鍙楁枃瀛楄緭鍏ワ細璇风敤 /task <鎻忚堪> 鎴?/chat <闂> 閲嶆柊鍙戦€侊紝闄勪欢鏆備笉浼氫紶缁欐墽琛屾満鍣ㄣ€?)
}

func (g *Gateway) submitTask(ctx context.Context, chat c.IMChat, user c.UserID, prompt, replyFormat string, target c.MachineID, ref c.IMMessageRef) {
	proj := g.cfg.DefaultProject
	if proj == "" {
		proj = c.NewProjectID()
	}
	task, err := g.deps.Tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy:     user,
		Project:       proj,
		Prompt:        prompt,
		ReplyFormat:   replyFormat,
		TargetMachine: target,
	})
	if err != nil {
		g.finishTaskPicker(ctx, chat, ref, fmt.Sprintf("task rejected: %s", safeErrorText(err)))
		return
	}

	initialText := formatTaskSummary(task)
	taskRef := g.finishTaskPicker(ctx, chat, ref, initialText)
	if taskRef.MessageID != "" {
		g.trackTaskProgress(task.ID, taskRef, initialText)
	}
	if g.deps.OnTaskSubmitted != nil {
		g.deps.OnTaskSubmitted(ctx, task)
	}
}

func (g *Gateway) handleStatus(ctx context.Context, in c.IMInbound) {
	if g.deps.Tasks == nil {
		g.reply(ctx, in.Chat, "task service unavailable")
		return
	}
	id := c.TaskID(strings.TrimSpace(in.Args))
	if id == "" {
		g.reply(ctx, in.Chat, "usage: /status <task_id>")
		return
	}
	task, err := g.deps.Tasks.Get(ctx, id)
	if err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("status failed: %s", safeErrorText(err)))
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

	id := c.TaskID(strings.TrimSpace(in.Args))
	if id == "" {
		g.reply(ctx, in.Chat, "usage: /cancel <task_id>")
		return
	}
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
