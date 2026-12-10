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
	if in.Confirm != "" {
		g.handleConfirmDecision(ctx, in)
		return
	}

	cmd := strings.ToLower(strings.TrimSpace(in.Command))
	switch cmd {
	case "":
		return
	case "start", "help":
		g.reply(ctx, in.Chat, "Machine Mesh bot ready. Commands: /bind <code>, /task <prompt>, /chat <prompt>, /status <task_id>, /cancel <task_id>, /approve|/deny <confirm_id> (or send a plain message after binding to run a task). Text, photos, files, voice and stickers are accepted; only text is used for tasks.")
	case "bind":
		g.handleBind(ctx, in)
	case "task", "chat":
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
	default:
		g.reply(ctx, in.Chat, "unknown command; available: /bind, /task, /chat, /status, /cancel, /approve, /deny")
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

	g.rememberChat(user.ID, in.Chat)
	g.appendAudit(ctx, c.AuditEvent{
		Kind:       c.AuditUserBind,
		Actor:      string(user.ID),
		OnBehalfOf: user.ID,
		Allowed:    true,
		Detail:     fmt.Sprintf("%s:%s", in.From.Platform, in.From.UserID),
	})
	g.reply(ctx, in.Chat, fmt.Sprintf("bound %s (%s)", user.Name, user.ID))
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
	g.rememberChat(user.ID, in.Chat)

	prompt := strings.TrimSpace(in.Args)
	if prompt == "" {
		g.reply(ctx, in.Chat, "usage: /"+cmd+" <prompt>")
		return
	}

	var replyFormat string
	if cmd == "chat" && in.Chat.Platform == "telegram" {
		replyFormat = c.ReplyTelegramCard
	}
	if picker, ok := g.deps.IM.(buttonPicker); ok {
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
		manifest = "已收到附件。"
	}
	g.reply(ctx, in.Chat, manifest+"\n任务只接受文字输入：请用 /task <描述> 或 /chat <问题> 重新发送，附件暂不会传给执行机器。")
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
	if g.deps.OnTaskSubmitted != nil {
		g.deps.OnTaskSubmitted(ctx, task)
	}

	initialText := formatTaskSummary(task)
	taskRef := g.finishTaskPicker(ctx, chat, ref, initialText)
	if taskRef.MessageID != "" {
		g.trackTaskProgress(task.ID, taskRef, initialText)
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
	g.rememberChat(user.ID, in.Chat)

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
