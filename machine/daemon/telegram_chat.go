package daemon

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

//go:embed skills/telegram-chat/SKILL.md
var telegramChatSkill string

// attachmentMarker is the prefix cloud/imgw appends to a prompt when the user
// sent media with a caption. Keep the two sides in sync.
const attachmentMarker = "[附件] "

func (d *Daemon) buildTaskBrief(task c.Task, brief *c.Brief) string {
	text := d.buildAuthorityBrief(brief)
	if note := attachmentBrief(task.Prompt); note != "" {
		if text != "" {
			text += "\n\n"
		}
		text += note
	}
	if task.ReplyFormat == c.ReplyRich {
		return richBrief(task, text)
	}
	if task.ReplyFormat != c.ReplyTelegramCard {
		return text
	}

	skill := "[Mesh reply format: " + c.ReplyTelegramCard + "]\n" + telegramChatSkill
	if text == "" {
		return skill
	}
	return text + "\n\n" + skill
}

<<<<<<< HEAD
// taskAttachments extracts the cloud-side manifest of media that accompanied a
// prompt. The prompt carries metadata only, so this only lets the agent name what
// was sent instead of pretending it could read the content.
func taskAttachments(prompt string) []string {
	var manifest string
	for _, line := range strings.Split(prompt, "\n") {
		if trimmed := strings.TrimSpace(line); strings.HasPrefix(trimmed, attachmentMarker) {
			manifest = trimmed // the gateway appends the manifest last
		}
	}
	if manifest == "" {
		return nil
	}
	var items []string
	for _, item := range strings.Split(strings.TrimPrefix(manifest, attachmentMarker), "；") {
		if item = strings.TrimSpace(item); item != "" {
			items = append(items, item)
		}
	}
	return items
}

func attachmentBrief(prompt string) string {
	items := taskAttachments(prompt)
	if len(items) == 0 {
		return ""
	}
	return fmt.Sprintf(
		"[Mesh Attachments] The cloud received %d attachment(s) with this task from the messaging platform: %s. "+
			"The workspace has no access to those files, so do not claim to have opened, viewed or parsed them; "+
			"if the answer depends on their content, say what text you need instead.",
		len(items), strings.Join(items, "；"),
	)
}

func telegramChatSummary(task c.Task, text string) (string, *c.TelegramCard) {
	if task.ReplyFormat != c.ReplyTelegramCard {
		return text, nil
	}
	payload := strings.TrimSpace(text)
	if fenced, ok := strings.CutPrefix(payload, "```json\n"); ok {
		body, closed := strings.CutSuffix(fenced, "\n```")
		if !closed {
			return text, nil
		}
		payload = strings.TrimSpace(body)
	}
	if !strings.HasPrefix(payload, "{") || len(payload) > c.MaxSummaryBytes || !utf8.ValidString(payload) {
		return text, nil
	}

	var card c.TelegramCard
	decoder := json.NewDecoder(strings.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&card); err != nil {
		return text, nil
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF || !card.Valid() {
		return text, nil
	}

	var preview strings.Builder
	preview.WriteString(card.Title)
	for _, field := range card.Fields {
		preview.WriteString("\n" + field.Label + ": " + field.Value)
	}
	for _, item := range card.Checklist {
		if item.Done {
			preview.WriteString("\n☑ ")
		} else {
			preview.WriteString("\n☐ ")
		}
		preview.WriteString(item.Text)
	}
	if card.Details != "" {
		preview.WriteString("\n\n" + card.Details)
	}
	return preview.String(), &card
}
