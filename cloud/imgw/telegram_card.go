package imgw

import (
	"context"
	"strings"
	"unicode/utf16"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

const telegramTextLimit = 4096

type tgMessageEntity struct {
	Type   string `json:"type"`
	Offset int    `json:"offset"`
	Length int    `json:"length"`
}

func (t *telegramIM) EditResult(ctx context.Context, ref c.IMMessageRef, card *ResultCard, fallback string) error {
	fallback = truncateTelegramText(fallback)
	var text strings.Builder
	title := singleCardLine(card.Title)
	text.WriteString(title)
	entities := []tgMessageEntity{{Type: "bold", Length: telegramTextLength(title)}}
	size := entities[0].Length
	for _, field := range card.Fields {
		label := singleCardLine(field.Label)
		line := label + ": " + singleCardLine(field.Value)
		text.WriteByte('\n')
		text.WriteString(line)
		entities = append(entities, tgMessageEntity{
			Type: "bold", Offset: size + 1, Length: telegramTextLength(label),
		})
		size += 1 + telegramTextLength(line)
	}
	for _, item := range card.Checklist {
		check := "☐ "
		if item.Done {
			check = "☑ "
		}
		line := check + singleCardLine(item.Text)
		text.WriteByte('\n')
		text.WriteString(line)
		size += 1 + telegramTextLength(line)
	}
	if details := strings.TrimSpace(card.Details); details != "" {
		text.WriteString("\n\n")
		text.WriteString(details)
		length := telegramTextLength(details)
		entities = append(entities, tgMessageEntity{
			Type: "expandable_blockquote", Offset: size + 2, Length: length,
		})
		size += 2 + length
	}
	if size > telegramTextLimit {
		return t.Edit(ctx, ref, fallback)
	}
	err := t.editText(ctx, ref, text.String(), entities)
	if c.IsCode(err, c.CodeInvalidArgument) {
		return t.Edit(ctx, ref, fallback)
	}
	return err
}

// editRich renders the machine-authored message as Telegram entities, falling
// back to the plain body whenever Telegram rejects the entity payload.
func (t *telegramIM) editRich(ctx context.Context, ref c.IMMessageRef, msg *c.RichMessage) error {
	rendered := renderRichMessage(*msg)
	if len(rendered.entities) > 0 {
		err := t.editText(ctx, ref, rendered.text, rendered.entities)
		if err == nil || !c.IsCode(err, c.CodeInvalidArgument) {
			return err
		}
	}
	return t.Edit(ctx, ref, rendered.plain)
}

func singleCardLine(text string) string {
	return strings.Join(strings.Fields(text), " ")
}

func telegramTextLength(text string) int {
	var size int
	for _, ch := range text {
		size += utf16.RuneLen(ch)
	}
	return size
}

func truncateTelegramText(text string) string {
	if telegramTextLength(text) <= telegramTextLimit {
		return text
	}
	var size int
	for i, ch := range text {
		size += utf16.RuneLen(ch)
		if size >= telegramTextLimit {
			return text[:i] + "…"
		}
	}
	return text
}
