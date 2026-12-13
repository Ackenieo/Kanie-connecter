package imgw

import (
	"context"
	"html"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// ResultCard reuses the existing task wire format across adapters.
type ResultCard = c.TelegramCard
type CardEditor interface {
	EditResult(context.Context, c.IMMessageRef, *ResultCard, string) error
}
type PlatformCapabilities struct {
	EditMessage, InlineButtons, Cards, FileUpload, FileDownload bool
}

func (m *MultiIM) Capabilities(platform string) PlatformCapabilities {
	a, _ := m.adapterFor(platform)
	return capabilities(a)
}

func capabilities(a c.IM) PlatformCapabilities {
	_, buttons := a.(buttonPicker)
	_, cards := a.(CardEditor)
	_, upload := a.(c.IMDocumentSender)
	_, download := a.(c.IMDocumentDownloader)
	_, appendOnly := a.(interface{ appendOnly() })
	return PlatformCapabilities{EditMessage: a != nil && !appendOnly, InlineButtons: buttons, Cards: cards, FileUpload: upload, FileDownload: download}
}

func (*oneBotIM) appendOnly() {}

func (g *Gateway) taskProgressMessage(task c.Task) progressMessage {
	msg := progressMessage{text: formatTaskSummary(task)}
	if task.State == c.TaskSucceeded && task.ReplyFormat == c.ReplyTelegramCard && task.Result != nil && task.Result.TelegramCard.Valid() {
		msg.card = task.Result.TelegramCard
	}
	return msg
}

func (g *Gateway) editProgress(ctx context.Context, ref c.IMMessageRef, msg progressMessage) error {
	adapter := adapterForChat(g.deps.IM, ref.Chat)
	if ed, ok := adapter.(CardEditor); ok && msg.card != nil {
		err := ed.EditResult(ctx, ref, msg.card, msg.text)
		if !c.IsCode(err, c.CodeInvalidArgument) {
			return err
		}
	}
	if ed, ok := adapter.(interface {
		editStatus(context.Context, c.IMMessageRef, string) error
	}); ok {
		return ed.editStatus(ctx, ref, msg.text)
	}
	return g.deps.IM.Edit(ctx, ref, msg.text)
}

func cardBody(card *ResultCard) string {
	var lines []string
	for _, v := range card.Fields {
		lines = append(lines, singleCardLine(v.Label)+": "+singleCardLine(v.Value))
	}
	for _, v := range card.Checklist {
		prefix := "☐ "
		if v.Done {
			prefix = "☑ "
		}
		lines = append(lines, prefix+singleCardLine(v.Text))
	}
	if card.Details != "" {
		lines = append(lines, card.Details)
	}
	return strings.Join(lines, "\n")
}

func (f *feishuIM) EditResult(ctx context.Context, ref c.IMMessageRef, card *ResultCard, fallback string) error {
	body := cardBody(card)
	if body == "" {
		body = fallback
	}
	return f.editCard(ctx, ref, card.Title, body, nil)
}

func (f *feishuIM) editStatus(ctx context.Context, ref c.IMMessageRef, text string) error {
	return f.editCard(ctx, ref, "任务进度", text, nil)
}

func (m *matrixIM) EditResult(ctx context.Context, ref c.IMMessageRef, card *ResultCard, _ string) error {
	body := cardBody(card)
	text := card.Title + "\n" + body
	formatted := "<strong>" + html.EscapeString(card.Title) + "</strong><br>" + strings.ReplaceAll(html.EscapeString(body), "\n", "<br>")
	_, err := m.sendContent(ctx, ref.Chat.ChatID, map[string]any{
		"msgtype": "m.text", "body": "* " + text,
		"m.new_content": map[string]any{"msgtype": "m.text", "body": text, "format": "org.matrix.custom.html", "formatted_body": formatted},
		"m.relates_to":  map[string]any{"rel_type": "m.replace", "event_id": ref.MessageID},
	})
	return err
}
