package imgw

import (
	"context"
	"errors"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// stickerSender is the optional Telegram capability the gateway needs for
// sticker output. Keeping it an interface (not a method on contracts.IM)
// means a platform adapter without stickers simply falls back to emoji.
type stickerSender interface {
	sendSticker(context.Context, c.IMChat, string) error
}

// NotifyRichMessage renders one machine-authored RichMessage onto an existing
// chat message. It is the only entry point the broker needs: the machine says
// what to show, the gateway decides how, and failures degrade to plain text.
func (g *Gateway) NotifyRichMessage(ctx context.Context, ref c.IMMessageRef, msg c.RichMessage) error {
	if g.deps.IM == nil {
		return c.Errorf(c.CodeInvalidArgument, "IM adapter required")
	}
	msg.Normalize()
	if !msg.Valid() {
		return c.Errorf(c.CodeInvalidArgument, "invalid rich message")
	}

	if err := g.sendSticker(ctx, ref.Chat, msg.Sticker); err != nil {
		// A missing sticker must never block the text update.
		g.appendAudit(ctx, c.AuditEvent{
			Kind:    c.AuditTaskTransition,
			Actor:   "imgw",
			Allowed: false,
			Code:    c.CodeOf(err),
			Detail:  truncateRichDetail("sticker " + string(msg.Sticker)),
		})
	}

	return g.editRich(ctx, ref, renderRichMessage(msg))
}

// NotifyRichProgress is the task-scoped variant used by the progress flusher:
// it reuses the per-task debounce so a chatty agent cannot flood Telegram.
func (g *Gateway) NotifyRichProgress(ctx context.Context, taskID c.TaskID, msg c.RichMessage) error {
	msg.Normalize()
	if !msg.Valid() {
		return c.Errorf(c.CodeInvalidArgument, "invalid rich message")
	}
	rendered := renderRichMessage(msg)
	return g.notifyProgress(ctx, taskID, progressMessage{
		text:     rendered.text,
		entities: rendered.entities,
		fallback: rendered.plain,
		sticker:  rendered.sticker,
	}, false)
}

// richProgressMessage renders the stored final RichMessage of a finished task,
// which is what the debounced refresh path sees after a reconnect.
func (g *Gateway) richProgressMessage(task c.Task, fallback string) progressMessage {
	if task.Result == nil || task.Result.Rich == nil {
		return progressMessage{text: fallback}
	}
	msg := *task.Result.Rich
	msg.Normalize()
	if !msg.Valid() {
		return progressMessage{text: fallback}
	}
	rendered := renderRichMessage(msg)
	return progressMessage{
		text:     rendered.text,
		entities: rendered.entities,
		fallback: truncateTelegramText(fallback),
		sticker:  rendered.sticker,
	}
}

// ParseStickerFileIDs reads a "alias=file_id,alias=file_id" config value.
// Unknown aliases and empty ids are skipped so a typo degrades to the emoji
// fallback instead of failing startup.
func ParseStickerFileIDs(raw string) map[c.StickerAlias]string {
	out := make(map[c.StickerAlias]string)
	for _, entry := range strings.Split(raw, ",") {
		key, fileID, ok := strings.Cut(entry, "=")
		if !ok {
			continue
		}
		alias := c.StickerAlias(strings.TrimSpace(key))
		fileID = strings.TrimSpace(fileID)
		if alias.Valid() && fileID != "" {
			out[alias] = fileID
		}
	}
	return out
}

// claimSticker reports whether this alias still needs posting for the task. The
// first alias of a task and every change of alias pass; repeats are dropped.
func (g *Gateway) claimSticker(taskID c.TaskID, alias c.StickerAlias) bool {
	if alias == "" || g.deps.StickerFileIDs[alias] == "" {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	p, ok := g.progress[taskID]
	if !ok {
		// No tracked task: fall back to per-message uniqueness only.
		return true
	}
	if p.lastSticker == alias {
		return false
	}
	p.lastSticker = alias
	return true
}

// postSticker sends one alias per task, at most once for the current alias, and
// never lets a sticker failure block the accompanying text edit.
func (g *Gateway) postSticker(ctx context.Context, chat c.IMChat, alias c.StickerAlias) {
	if err := g.sendSticker(ctx, chat, alias); err != nil {
		g.appendAudit(ctx, c.AuditEvent{
			Kind:    c.AuditTaskTransition,
			Actor:   "imgw",
			Allowed: false,
			Code:    c.CodeOf(err),
			Detail:  truncateRichDetail("sticker " + string(alias)),
		})
	}
}

func (g *Gateway) sendSticker(ctx context.Context, chat c.IMChat, alias c.StickerAlias) error {
	if alias == "" {
		return nil
	}
	fileID := g.deps.StickerFileIDs[alias]
	if fileID == "" {
		return nil
	}
	sender, ok := g.deps.IM.(stickerSender)
	if !ok {
		return nil
	}
	return sender.sendSticker(ctx, chat, fileID)
}

func (g *Gateway) editRich(ctx context.Context, ref c.IMMessageRef, rendered richRender) error {
	if editor, ok := g.deps.IM.(telegramCardEditor); ok && len(rendered.entities) > 0 {
		err := editor.editText(ctx, ref, rendered.text, rendered.entities)
		var apiErr *c.Error
		if err == nil || !errors.As(err, &apiErr) || apiErr.Code != c.CodeInvalidArgument {
			return err
		}
	}
	return g.deps.IM.Edit(ctx, ref, rendered.plain)
}

func truncateRichDetail(s string) string {
	if len(s) > c.MaxAuditDetail {
		s = s[:c.MaxAuditDetail]
	}
	return strings.TrimSpace(s)
}
