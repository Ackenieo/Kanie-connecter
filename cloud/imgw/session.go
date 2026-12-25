package imgw

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	c "github.com/machine-mesh/mesh/contracts"
)

func (g *Gateway) sessionIdleTTL() time.Duration {
	if g.cfg.SessionIdleTTL > 0 {
		return g.cfg.SessionIdleTTL
	}
	return c.DefaultIMSessionIdleTTL
}

func (g *Gateway) sessionMaxBytes() int {
	if g.cfg.SessionMaxBytes > 0 {
		return g.cfg.SessionMaxBytes
	}
	return c.DefaultIMSessionMaxBytes
}

func (g *Gateway) sessionMaxTurns() int {
	if g.cfg.SessionMaxTurns > 0 {
		return g.cfg.SessionMaxTurns
	}
	return c.DefaultIMSessionMaxTurns
}

func (g *Gateway) resolveOrRotateIMSession(ctx context.Context, user c.User, routing c.UserRouting) (c.IMSession, bool) {
	if g.deps.IMSessions == nil {
		proj := g.cfg.DefaultProject
		if proj == "" {
			proj = c.NewProjectID()
		}
		return c.IMSession{ProjectID: proj}, false
	}
	now := g.now()
	cur, ok, err := g.deps.IMSessions.GetActiveIMSession(ctx, user.ID, routing.MachineID, routing.Client)
	if err == nil && ok {
		idleExceeded := !cur.LastActiveAt.IsZero() && now.Sub(cur.LastActiveAt) >= g.sessionIdleTTL()
		sizeExceeded := cur.ContextBytes >= g.sessionMaxBytes()
		turnsExceeded := cur.TurnCount >= g.sessionMaxTurns()
		if !idleExceeded && !sizeExceeded && !turnsExceeded {
			cur.LastActiveAt = now
			_ = g.deps.IMSessions.UpsertIMSession(ctx, cur)
			return cur, false
		}
		reason := "idle_timeout"
		if sizeExceeded {
			reason = "context_bytes_limit"
		} else if turnsExceeded {
			reason = "turn_limit"
		}
		g.writeSessionHandoffMemory(ctx, cur, reason)
		_ = g.deps.IMSessions.RotateIMSession(ctx, cur.ID, now)
		g.appendAudit(ctx, c.AuditEvent{
			Kind:       c.AuditIMSessionRotate,
			Actor:      string(user.ID),
			OnBehalfOf: user.ID,
			Machine:    routing.MachineID,
			Allowed:    true,
			Detail:     fmt.Sprintf("session=%s reason=%s turns=%d bytes=%d", cur.ID, reason, cur.TurnCount, cur.ContextBytes),
		})
	}

	proj := g.cfg.DefaultProject
	if proj == "" {
		proj = c.NewProjectID()
	}
	fresh := c.IMSession{
		ID:           c.NewIMSessionID(),
		UserID:       user.ID,
		MachineID:    routing.MachineID,
		Client:       routing.Client,
		ProjectID:    proj,
		State:        c.IMSessionActive,
		CreatedAt:    now,
		LastActiveAt: now,
	}
	_ = g.deps.IMSessions.UpsertIMSession(ctx, fresh)
	return fresh, true
}

func (g *Gateway) handleNewSession(ctx context.Context, in c.IMInbound) {
	if g.deps.Dir == nil {
		g.reply(ctx, in.Chat, "directory unavailable")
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
	routing, _ := g.loadUserRouting(ctx, user)
	if g.deps.IMSessions == nil {
		g.reply(ctx, in.Chat, "session store unavailable")
		return
	}
	now := g.now()
	var prevID c.IMSessionID
	if cur, ok, err := g.deps.IMSessions.GetActiveIMSession(ctx, user.ID, routing.MachineID, routing.Client); err == nil && ok {
		prevID = cur.ID
		g.writeSessionHandoffMemory(ctx, cur, "manual_new")
		_ = g.deps.IMSessions.RotateIMSession(ctx, cur.ID, now)
		g.appendAudit(ctx, c.AuditEvent{
			Kind:       c.AuditIMSessionRotate,
			Actor:      string(user.ID),
			OnBehalfOf: user.ID,
			Machine:    routing.MachineID,
			Allowed:    true,
			Detail:     fmt.Sprintf("session=%s reason=manual_new", cur.ID),
		})
	}
	proj := g.cfg.DefaultProject
	if proj == "" {
		proj = c.NewProjectID()
	}
	fresh := c.IMSession{
		ID:           c.NewIMSessionID(),
		UserID:       user.ID,
		MachineID:    routing.MachineID,
		Client:       routing.Client,
		ProjectID:    proj,
		State:        c.IMSessionActive,
		CreatedAt:    now,
		LastActiveAt: now,
	}
	if err := g.deps.IMSessions.UpsertIMSession(ctx, fresh); err != nil {
		g.reply(ctx, in.Chat, fmt.Sprintf("create session failed: %s", safeErrorText(err)))
		return
	}
	msg := fmt.Sprintf("已开启新会话 %s (project=%s)", fresh.ID, fresh.ProjectID)
	if prevID != "" {
		msg += fmt.Sprintf("\n旧会话 %s 摘要已沉淀到云端记忆，后续对话将自动衔接。", prevID)
	}
	g.reply(ctx, in.Chat, msg)
}

func (g *Gateway) writeSessionHandoffMemory(ctx context.Context, sess c.IMSession, reason string) {
	if g.deps.Mem == nil || (sess.LastPrompt == "" && sess.LastSummary == "") {
		return
	}
	var parts []string
	parts = append(parts, fmt.Sprintf("[Session Handoff %s reason=%s turns=%d]", sess.ID, reason, sess.TurnCount))
	if sess.LastPrompt != "" {
		parts = append(parts, "Last prompt: "+truncateForMemory(sess.LastPrompt, 400))
	}
	if sess.LastSummary != "" {
		parts = append(parts, "Last summary: "+truncateForMemory(sess.LastSummary, 1000))
	}
	text := truncateForMemory(strings.Join(parts, "\n"), c.MaxMemoryEntryBytes)
	_, _ = g.deps.Mem.Write(ctx, c.MemoryEntry{
		Scope:           c.MemoryScope{Kind: c.ScopeUser, Ref: string(sess.UserID)},
		Text:            text,
		Tags:            []string{"session_handoff", reason},
		SourceChangeset: sess.LastChangeset,
		CreatedBy:       sess.UserID,
	})
	if sess.ProjectID != "" {
		_, _ = g.deps.Mem.Write(ctx, c.MemoryEntry{
			Scope:           c.MemoryScope{Kind: c.ScopeProject, Ref: string(sess.ProjectID)},
			Text:            text,
			Tags:            []string{"session_handoff", reason},
			SourceChangeset: sess.LastChangeset,
			CreatedBy:       sess.UserID,
		})
	}
}

func truncateForMemory(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// RecordTaskTerminal updates the active IM session with provider session ID,
// context byte growth, and writes a compact continuity memory entry.
func (g *Gateway) RecordTaskTerminal(ctx context.Context, task c.Task) {
	if task.IMSessionID == "" || g.deps.IMSessions == nil {
		return
	}
	sess, err := g.deps.IMSessions.GetIMSession(ctx, task.IMSessionID)
	if err != nil {
		return
	}
	now := g.now()
	sess.TurnCount++
	sess.LastActiveAt = now
	sess.LastPrompt = truncateForMemory(task.Prompt, 1024)
	turnBytes := len(task.Prompt)
	if task.Result != nil {
		if task.Result.ProviderSessionID != "" {
			sess.ProviderSessionID = task.Result.ProviderSessionID
		}
		if task.Result.Summary != "" {
			sess.LastSummary = truncateForMemory(task.Result.Summary, 2048)
		}
		if task.Result.Changeset != "" {
			sess.LastChangeset = task.Result.Changeset
		}
		if task.Result.ContextBytes > len(task.Result.Summary) {
			turnBytes += task.Result.ContextBytes
		} else {
			turnBytes += len(task.Result.Summary)
		}
	}
	if task.HeadChangeset != "" && sess.LastChangeset == "" {
		sess.LastChangeset = task.HeadChangeset
	}
	sess.ContextBytes += turnBytes
	_ = g.deps.IMSessions.UpsertIMSession(ctx, sess)

	// Persist compact continuity memory so fresh/rotated sessions still have context.
	if g.deps.Mem != nil && task.State == c.TaskSucceeded && task.Result != nil && strings.TrimSpace(task.Result.Summary) != "" {
		memText := truncateForMemory(fmt.Sprintf("Q: %s\nA: %s", truncateForMemory(task.Prompt, 400), truncateForMemory(task.Result.Summary, 800)), c.MaxMemoryEntryBytes)
		_, _ = g.deps.Mem.Write(ctx, c.MemoryEntry{
			Scope:           c.MemoryScope{Kind: c.ScopeProject, Ref: string(sess.ProjectID)},
			Text:            memText,
			Tags:            []string{"im_turn"},
			SourceTask:      task.ID,
			SourceChangeset: sess.LastChangeset,
			CreatedBy:       task.CreatedBy,
		})
	}
}
