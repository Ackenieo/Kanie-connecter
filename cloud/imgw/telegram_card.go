package imgw

import (
	"context"
	"errors"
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

type telegramCardEditor interface {
	editText(context.Context, c.IMMessageRef, string, []tgMessageEntity) error
}

func (g *Gateway) taskProgressMessage(task c.Task) progressMessage {
	fallback := formatTaskSummary(task)
	if _, ok := g.deps.IM.(telegramCardEditor); !ok {
		return progressMessage{text: fallback}
	}
	if task.ReplyFormat != c.ReplyTelegramCard || task.State != c.TaskSucceeded || task.Result == nil {
		return progressMessage{text: fallback}
	}
	fallback = truncateTelegramText(fallback)
	card := task.Result.TelegramCard
	if card == nil || !card.Valid() {
		return progressMessage{text: fallback}
	}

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
		return progressMessage{text: fallback}
	}
	return progressMessage{text: text.String(), entities: entities, fallback: fallback}
}

func (g *Gateway) editProgress(ctx context.Context, ref c.IMMessageRef, message progressMessage) error {
	if editor, ok := g.deps.IM.(telegramCardEditor); ok && len(message.entities) > 0 {
		err := editor.editText(ctx, ref, message.text, message.entities)
		var apiErr *c.Error
		if !errors.As(err, &apiErr) || apiErr.Code != c.CodeInvalidArgument {
			return err
		}
		return g.deps.IM.Edit(ctx, ref, message.fallback)
	}
	return g.deps.IM.Edit(ctx, ref, message.text)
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
