package imgw

import (
	"strconv"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// richRender is a machine-authored RichMessage lowered into the flat text +
// entity form Telegram actually accepts. plain stays a valid fallback for
// platforms (or API versions) that reject entities.
type richRender struct {
	text     string
	plain    string
	entities []tgMessageEntity
	sticker  c.StickerAlias
}

func (r richRender) textLength() int { return telegramTextLength(r.text) }

// naiveEntityCap keeps room for the sticker caption plus the API's own limits.
const richDividerLine = "──────────"

// renderRichMessage lowers the presentation contract into Telegram entities.
// It never fails: anything it cannot express ends up as plain text, because a
// lost progress update is worse than an ugly one.
func renderRichMessage(msg c.RichMessage) richRender {
	var b strings.Builder
	var plain strings.Builder
	var entities []tgMessageEntity
	offset := 0

	writeBlock := func(text string, entityType string) {
		if offset > 0 {
			b.WriteByte('\n')
			plain.WriteByte('\n')
			offset++
		}
		start := offset
		b.WriteString(text)
		plain.WriteString(text)
		length := telegramTextLength(text)
		offset += length
		if entityType != "" && length > 0 {
			entities = append(entities, tgMessageEntity{Type: entityType, Offset: start, Length: length})
		}
	}

	title := singleCardLine(msg.Title)
	if title != "" {
		if msg.Sticker != "" {
			title = msg.Sticker.Emoji() + " " + title
		}
		writeBlock(title, "bold")
	}
	if text := strings.TrimSpace(msg.Text); text != "" && text != strings.TrimSpace(msg.Title) {
		writeBlock(text, "")
	}

	for _, block := range msg.Blocks {
		switch block.Kind {
		case c.RichBlockText:
			writeBlock(strings.TrimSpace(block.Text), "")
		case c.RichBlockFields:
			for _, item := range block.Items {
				label := singleCardLine(item.Label)
				line := label + ": " + singleCardLine(item.Value)
				if offset > 0 {
					b.WriteByte('\n')
					plain.WriteByte('\n')
					offset++
				}
				start := offset
				b.WriteString(line)
				plain.WriteString(line)
				offset += telegramTextLength(line)
				if labelLength := telegramTextLength(label); labelLength > 0 {
					entities = append(entities, tgMessageEntity{Type: "bold", Offset: start, Length: labelLength})
				}
			}
		case c.RichBlockChecklist:
			for _, item := range block.Items {
				check := "☐ "
				if item.Done {
					check = "☑ "
				}
				writeBlock(check+singleCardLine(item.Text), "")
			}
		case c.RichBlockProgress:
			value := min(max(block.Value, 0), 100)
			line := progressBar(value)
			if caption := strings.TrimSpace(block.Text); caption != "" {
				line += " " + singleCardLine(caption)
			}
			writeBlock(line, "")
		case c.RichBlockDivider:
			writeBlock(richDividerLine, "")
		case c.RichBlockCode:
			writeBlock(clampRunes(block.Text, telegramTextLimit), "code")
		}
	}

	if details := strings.TrimSpace(msg.Details); details != "" {
		if offset > 0 {
			b.WriteString("\n\n")
			plain.WriteString("\n\n")
			offset += 2
		}
		start := offset
		b.WriteString(details)
		plain.WriteString(details)
		length := telegramTextLength(details)
		offset += length
		entities = append(entities, tgMessageEntity{Type: "expandable_blockquote", Offset: start, Length: length})
	}

	rendered := richRender{
		text:     b.String(),
		plain:    plain.String(),
		entities: entities,
		sticker:  msg.Sticker,
	}
	// Telegram rejects over-long edits and entity overflow wholesale, so fall
	// back to a truncated plain body instead of losing the update.
	if rendered.textLength() > telegramTextLimit {
		rendered = richRender{
			text:    truncateTelegramText(rendered.plain),
			plain:   truncateTelegramText(rendered.plain),
			sticker: msg.Sticker,
		}
	}
	return rendered
}

// richText is the platform-neutral rendering: every adapter can display it, so
// it doubles as the fallback when native rendering is unsupported or rejected.
func richText(msg c.RichMessage) string {
	return renderRichMessage(msg).plain
}

// progressBar draws an ASCII meter so every client renders it identically.
func progressBar(value int) string {
	const width = 10
	filled := value * width / 100
	return "[" + strings.Repeat("█", filled) + strings.Repeat("░", width-filled) + "] " +
		strconv.Itoa(value) + "%"
}

// clampRunes truncates on a rune boundary within a Telegram UTF-16 budget.
func clampRunes(s string, limit int) string {
	if telegramTextLength(s) <= limit {
		return s
	}
	return truncateTelegramText(s)
}
