package daemon

import (
	_ "embed"
	"encoding/json"
	"io"
	"strings"
	"unicode/utf8"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

//go:embed skills/rich-reply/SKILL.md
var richReplySkill string

// richTask reports whether a task asked for structured output.
func richTask(task c.Task) bool {
	return task.ReplyFormat == c.ReplyRich
}

// richBrief appends the reply-format contract to the authority brief so the
// agent knows which shape to produce.
func richBrief(task c.Task, text string) string {
	if !richTask(task) {
		return text
	}
	skill := "[Mesh reply format: " + c.ReplyRich + "]\n" + richReplySkill
	if strings.TrimSpace(text) == "" {
		return skill
	}
	return text + "\n\n" + skill
}

// parseRichReply turns a final agent reply into a RichMessage. Plain text is
// wrapped verbatim so a task never loses its answer just because the agent
// decided not to emit JSON.
func parseRichReply(task c.Task, text string) (string, *c.RichMessage) {
	trimmed := strings.TrimSpace(text)
	if !richTask(task) {
		return text, nil
	}
	msg, ok := decodeRichPayload(trimmed)
	if !ok {
		return text, nil
	}
	msg.Normalize()
	if !msg.Valid() {
		return text, nil
	}
	summary := richPreview(msg)
	return summary, &msg
}

// decodeRichPayload accepts a bare JSON object or one ```json fence.
func decodeRichPayload(payload string) (c.RichMessage, bool) {
	if fenced, ok := strings.CutPrefix(payload, "```json\n"); ok {
		body, closed := strings.CutSuffix(fenced, "\n```")
		if !closed {
			return c.RichMessage{}, false
		}
		payload = strings.TrimSpace(body)
	}
	if !strings.HasPrefix(payload, "{") || len(payload) > c.MaxSummaryBytes || !utf8.ValidString(payload) {
		return c.RichMessage{}, false
	}
	var msg c.RichMessage
	decoder := json.NewDecoder(strings.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&msg); err != nil {
		return c.RichMessage{}, false
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return c.RichMessage{}, false
	}
	return msg, true
}

// richPreview renders the plain-text summary the cloud stores alongside the
// structured message (Task.Result.Summary stays human-readable).
func richPreview(msg c.RichMessage) string {
	var b strings.Builder
	if title := strings.TrimSpace(msg.Title); title != "" {
		b.WriteString(title)
	}
	if text := strings.TrimSpace(msg.Text); text != "" && text != strings.TrimSpace(msg.Title) {
		writePreviewLine(&b, text)
	}
	for _, block := range msg.Blocks {
		switch block.Kind {
		case c.RichBlockText, c.RichBlockCode:
			writePreviewLine(&b, strings.TrimSpace(block.Text))
		case c.RichBlockFields:
			for _, item := range block.Items {
				writePreviewLine(&b, item.Label+": "+item.Value)
			}
		case c.RichBlockChecklist:
			for _, item := range block.Items {
				if item.Done {
					writePreviewLine(&b, "☑ "+item.Text)
				} else {
					writePreviewLine(&b, "☐ "+item.Text)
				}
			}
		case c.RichBlockProgress:
			writePreviewLine(&b, block.Text)
		}
	}
	if details := strings.TrimSpace(msg.Details); details != "" {
		b.WriteString("\n\n" + details)
	}
	return b.String()
}

func writePreviewLine(b *strings.Builder, line string) {
	if line == "" {
		return
	}
	if b.Len() > 0 {
		b.WriteByte('\n')
	}
	b.WriteString(line)
}

// progressRich wraps a free-form progress line for rich tasks. The gateway
// still decides how to draw it; an empty line emits nothing.
func progressRich(ev providerEvent) *c.RichMessage {
	text := strings.TrimSpace(ev.Text)
	if text == "" {
		return nil
	}
	msg := c.RichMessage{Title: text, Text: text}
	if ev.Kind == "tool_write" {
		msg.Sticker = c.StickerWorking
		msg.Tone = c.ToneInfo
		msg.Blocks = []c.RichBlock{{Kind: c.RichBlockText, Text: "wrote " + text}}
	}
	msg.Normalize()
	if !msg.Valid() {
		return nil
	}
	return &msg
}

// providerEvent is the subset of provider.Event the rich path needs; taking a
// small struct keeps rich.go independent of provider internals.
type providerEvent struct {
	Kind string
	Text string
}
