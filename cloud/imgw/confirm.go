package imgw

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

const (
	defaultGrantTTL       = 10 * time.Minute
	fakeClockPollInterval = 5 * time.Millisecond
)

type confirmEvent struct {
	from     c.IMIdentity
	approved bool
}

type pendingConfirm struct {
	chat c.IMChat
	ch   chan confirmEvent
	done chan struct{}
}

// RequestConfirm implements contracts.ConfirmGate by sending an inline
// approval card to task.CreatedBy's bound IM chat, enforcing contracts.CanConfirm,
// issuing a single-use grant on approval, and defaulting to deny on timeout.
func (g *Gateway) RequestConfirm(ctx context.Context, req c.ConfirmRequest, task c.Task, machine c.Machine) (c.ConfirmResult, error) {
	if g.deps.IM == nil || g.deps.Dir == nil {
		return c.ConfirmResult{Confirm: req.Confirm, Approved: false}, c.Errorf(c.CodeInvalidArgument, "IM and directory dependencies required")
	}

	chat, ok := g.taskChat(task)
	if !ok {
		g.appendAudit(ctx, c.AuditEvent{
			Kind:       c.AuditConfirm,
			Actor:      string(task.CreatedBy),
			OnBehalfOf: task.CreatedBy,
			Task:       task.ID,
			Machine:    machine.ID,
			Tool:       req.Tool,
			Allowed:    false,
			Code:       c.CodeNotFound,
			Detail:     "no bound IM chat for task creator",
		})
		return c.ConfirmResult{Confirm: req.Confirm, Approved: false}, nil
	}

	pc := &pendingConfirm{chat: chat,
		ch:   make(chan confirmEvent),
		done: make(chan struct{}),
	}

	g.mu.Lock()
	if _, exists := g.confirms[req.Confirm]; exists {
		g.mu.Unlock()
		return c.ConfirmResult{Confirm: req.Confirm, Approved: false}, c.Errorf(c.CodeConflict, "confirmation %s already pending", req.Confirm)
	}
	g.confirms[req.Confirm] = pc
	g.mu.Unlock()

	defer func() {
		g.mu.Lock()
		delete(g.confirms, req.Confirm)
		g.mu.Unlock()
		close(pc.done)
	}()

	prompt := c.ConfirmPrompt{
		Confirm: req.Confirm,
		Chat:    chat,
		Text:    formatConfirmPrompt(req, task, machine),
	}
	if _, err := g.deps.IM.AskConfirm(ctx, prompt); err != nil {
		return c.ConfirmResult{Confirm: req.Confirm, Approved: false}, err
	}

	return g.awaitConfirmDecision(ctx, req, task, machine, pc)
}

func (g *Gateway) awaitConfirmDecision(ctx context.Context, req c.ConfirmRequest, task c.Task, machine c.Machine, pc *pendingConfirm) (c.ConfirmResult, error) {
	deadline := g.now().Add(ConfirmTimeout)
	timer := time.NewTimer(g.confirmWaitStep(deadline))
	defer timer.Stop()

	for {
		if !g.now().Before(deadline) {
			g.appendAudit(ctx, c.AuditEvent{
				Kind:       c.AuditConfirm,
				Actor:      string(task.CreatedBy),
				OnBehalfOf: task.CreatedBy,
				Task:       task.ID,
				Machine:    machine.ID,
				Tool:       req.Tool,
				Allowed:    false,
				Code:       c.CodeDenied,
				Detail:     "confirmation timed out",
			})
			return c.ConfirmResult{Confirm: req.Confirm, Approved: false}, nil
		}

		timer.Reset(g.confirmWaitStep(deadline))
		select {
		case <-ctx.Done():
			return c.ConfirmResult{Confirm: req.Confirm, Approved: false}, c.Errorf(c.CodeCancelled, "confirmation cancelled")
		case <-timer.C:
			continue
		case ev := <-pc.ch:
			res, done, err := g.processConfirmEvent(ctx, req, task, machine, ev)
			if done || err != nil {
				return res, err
			}
		}
	}
}

func (g *Gateway) confirmWaitStep(deadline time.Time) time.Duration {
	if !g.isSystemClock() {
		return fakeClockPollInterval
	}
	rem := deadline.Sub(g.now())
	if rem <= 0 {
		return time.Millisecond
	}
	return rem
}

func (g *Gateway) processConfirmEvent(ctx context.Context, req c.ConfirmRequest, task c.Task, machine c.Machine, ev confirmEvent) (c.ConfirmResult, bool, error) {
	approver, err := g.deps.Dir.ResolveIM(ctx, ev.from)
	if err != nil || !c.CanConfirm(approver, task, machine) {
		actor := ev.from.Platform + ":" + ev.from.UserID
		code := c.CodeOf(err)
		detail := "unbound IM identity attempted confirmation"
		if err == nil {
			actor = string(approver.ID)
			code = c.CodeDenied
			detail = "user is not task creator or machine owner"
		}
		g.appendAudit(ctx, c.AuditEvent{
			Kind:       c.AuditAuthDenied,
			Actor:      actor,
			OnBehalfOf: task.CreatedBy,
			Task:       task.ID,
			Machine:    machine.ID,
			Tool:       req.Tool,
			Allowed:    false,
			Code:       code,
			Detail:     detail,
		})
		return c.ConfirmResult{}, false, nil
	}

	if !ev.approved {
		g.appendAudit(ctx, c.AuditEvent{
			Kind:       c.AuditConfirm,
			Actor:      string(approver.ID),
			OnBehalfOf: task.CreatedBy,
			Task:       task.ID,
			Machine:    machine.ID,
			Tool:       req.Tool,
			Allowed:    false,
			Code:       c.CodeDenied,
			Detail:     "denied by approver",
		})
		return c.ConfirmResult{
			Confirm:  req.Confirm,
			Approved: false,
			By:       approver.ID,
		}, true, nil
	}

	var tok string
	var exp time.Time
	if g.deps.Grants != nil {
		scope := parseGrantScope(req, task, approver.ID)
		tok, exp, err = g.deps.Grants.Issue(ctx, scope, defaultGrantTTL)
		if err != nil {
			g.appendAudit(ctx, c.AuditEvent{
				Kind:       c.AuditConfirm,
				Actor:      string(approver.ID),
				OnBehalfOf: task.CreatedBy,
				Task:       task.ID,
				Machine:    machine.ID,
				Tool:       req.Tool,
				Allowed:    false,
				Code:       c.CodeOf(err),
				Detail:     "grant issue failed",
			})
			return c.ConfirmResult{Confirm: req.Confirm, Approved: false}, true, err
		}
	}

	g.appendAudit(ctx, c.AuditEvent{
		Kind:       c.AuditConfirm,
		Actor:      string(approver.ID),
		OnBehalfOf: task.CreatedBy,
		Task:       task.ID,
		Machine:    machine.ID,
		Tool:       req.Tool,
		Allowed:    true,
		Detail:     req.Summary,
	})
	return c.ConfirmResult{
		Confirm:   req.Confirm,
		Approved:  true,
		By:        approver.ID,
		Grant:     tok,
		ExpiresAt: exp,
	}, true, nil
}

// handleTextConfirm lets platforms without inline buttons approve or deny by
// replying "approve <id>" / "deny <id>"; the decision path is identical.
func (g *Gateway) handleTextConfirm(ctx context.Context, in c.IMInbound, approved bool) {
	id := c.ConfirmID(strings.TrimSpace(in.Args))
	if id == "" {
		g.reply(ctx, in.Chat, "用法：/approve <confirm_id> 或 /deny <confirm_id>")
		return
	}
	in.Confirm, in.Approved = id, approved
	g.handleConfirmDecision(ctx, in)
}

func (g *Gateway) handleConfirmDecision(ctx context.Context, in c.IMInbound) {
	g.mu.Lock()
	pc, ok := g.confirms[in.Confirm]
	g.mu.Unlock()
	if !ok || pc.chat != in.Chat {
		g.reply(ctx, in.Chat, "该确认已过期或不存在。")
		return
	}
	ev := confirmEvent{from: in.From, approved: in.Approved}
	select {
	case pc.ch <- ev:
	case <-pc.done:
	case <-ctx.Done():
	}
}

func formatConfirmPrompt(req c.ConfirmRequest, task c.Task, machine c.Machine) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Confirm %s on %s (task %s)\n%s", req.Tool, machine.Name, task.ID, req.Summary)
	if req.Details != "" {
		b.WriteString("\n")
		b.WriteString(req.Details)
	}
	return b.String()
}

func parseGrantScope(req c.ConfirmRequest, task c.Task, approver c.UserID) c.GrantScope {
	scope := c.GrantScope{
		Project:    task.Project,
		Changeset:  task.HeadChangeset,
		ApprovedBy: approver,
	}
	if scope.Changeset == "" {
		scope.Changeset = task.BaseChangeset
	}

	var raw struct {
		Changeset c.ChangesetID `json:"changeset"`
		Target    string        `json:"target"`
	}
	if req.Details != "" && json.Unmarshal([]byte(req.Details), &raw) == nil {
		if raw.Changeset.Valid() {
			scope.Changeset = raw.Changeset
		}
		if raw.Target != "" {
			scope.Target = raw.Target
		}
	}

	for _, text := range []string{req.Details, req.Summary} {
		if !scope.Changeset.Valid() {
			if chg := findChangesetToken(text); chg != "" {
				scope.Changeset = chg
			}
		}
		if scope.Target == "" {
			if tgt := findTargetToken(text); tgt != "" {
				scope.Target = tgt
			}
		}
	}

	if scope.Target == "" {
		scope.Target = "main"
	}
	return scope
}

func findChangesetToken(s string) c.ChangesetID {
	for _, f := range strings.Fields(s) {
		tok := strings.Trim(f, ".,;:!?\"'()[]{}")
		if strings.HasPrefix(tok, c.PrefixChangeset) && c.ChangesetID(tok).Valid() {
			return c.ChangesetID(tok)
		}
	}
	return ""
}

func findTargetToken(s string) string {
	if idx := strings.Index(s, "->"); idx >= 0 {
		rest := strings.TrimSpace(s[idx+2:])
		if fields := strings.Fields(rest); len(fields) > 0 {
			return strings.Trim(fields[0], ".,;:!?\"'()[]{}")
		}
	}
	for _, f := range strings.Fields(s) {
		for _, prefix := range []string{"target=", "target:"} {
			if strings.HasPrefix(strings.ToLower(f), prefix) {
				val := strings.Trim(f[len(prefix):], ".,;:!?\"'()[]{}")
				if val != "" {
					return val
				}
			}
		}
	}
	return ""
}
