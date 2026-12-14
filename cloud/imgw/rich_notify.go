package imgw

import (
	"context"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// stickerSender is the optional platform capability for native stickers.
// Keeping it an interface (not a method on contracts.IM) means an adapter
// without sticker support simply falls back to the alias emoji in the text.
type stickerSender interface {
	sendSticker(context.Context, c.IMChat, string) error
}

// richEditor is the optional platform capability for native rich rendering.
// Adapters without it receive the plain-text rendering instead.
type richEditor interface {
	editRich(context.Context, c.IMMessageRef, *c.RichMessage) error
}

// NotifyRichMessage renders one machine-authored RichMessage onto an existing
// chat message: the machine says what to show, each adapter decides how, and a
// rejected native payload degrades to plain text.
func (g *Gateway) NotifyRichMessage(ctx context.Context, ref c.IMMessageRef, msg c.RichMessage) error {
	if g.deps.IM == nil {
		return c.Errorf(c.CodeInvalidArgument, "IM adapter required")
	}
	msg.Normalize()
	if !msg.Valid() {
		return c.Errorf(c.CodeInvalidArgument, "invalid rich message")
	}
	if err := g.sendSticker(ctx, ref.Chat, msg.Sticker); err != nil {
		g.auditStickerFailure(ctx, err, msg.Sticker)
	}
	return g.editRich(ctx, ref, &msg)
}

// NotifyRichProgress feeds a structured progress message into the per-task
// debouncer so a chatty agent cannot flood the chat.
func (g *Gateway) NotifyRichProgress(ctx context.Context, taskID c.TaskID, msg c.RichMessage) error {
	msg.Normalize()
	if !msg.Valid() {
		return c.Errorf(c.CodeInvalidArgument, "invalid rich message")
	}
	return g.notifyProgress(ctx, taskID, progressMessage{
		text: richText(msg), rich: &msg, sticker: msg.Sticker,
	}, false)
}

func (g *Gateway) editRich(ctx context.Context, ref c.IMMessageRef, msg *c.RichMessage) error {
	adapter := adapterForChat(g.deps.IM, ref.Chat)
	if ed, ok := adapter.(richEditor); ok {
		err := ed.editRich(ctx, ref, msg)
		if !c.IsCode(err, c.CodeInvalidArgument) {
			return err
		}
	}
	return g.deps.IM.Edit(ctx, ref, richText(*msg))
}

func (g *Gateway) auditStickerFailure(ctx context.Context, err error, alias c.StickerAlias) {
	g.appendAudit(ctx, c.AuditEvent{
		Kind:    c.AuditTaskTransition,
		Actor:   "imgw",
		Allowed: false,
		Code:    c.CodeOf(err),
		Detail:  truncateRichDetail("sticker " + string(alias)),
	})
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

// postSticker sends one alias per task and never lets a sticker failure block
// the accompanying text edit.
func (g *Gateway) postSticker(ctx context.Context, chat c.IMChat, alias c.StickerAlias) {
	if err := g.sendSticker(ctx, chat, alias); err != nil {
		g.auditStickerFailure(ctx, err, alias)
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
	sender, ok := adapterForChat(g.deps.IM, chat).(stickerSender)
	if !ok {
		return nil
	}
	return sender.sendSticker(ctx, chat, fileID)
}

func truncateRichDetail(s string) string {
	if len(s) > c.MaxAuditDetail {
		s = s[:c.MaxAuditDetail]
	}
	return strings.TrimSpace(s)
}
