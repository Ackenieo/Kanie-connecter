package contracts

import (
	"encoding/json"
	"strings"
)

const (
	ReplyTelegramCard    = "telegram_card_v1"
	MaxTelegramCardBytes = 4 << 10
)

// TelegramCard carries display content. Summary remains the plain text reply.
type TelegramCard struct {
	Title     string                  `json:"title"`
	Fields    []TelegramField         `json:"fields,omitempty"`
	Checklist []TelegramChecklistItem `json:"checklist,omitempty"`
	Details   string                  `json:"details,omitempty"`
}

type TelegramField struct {
	Label string `json:"label"`
	Value string `json:"value"`
}

type TelegramChecklistItem struct {
	Text string `json:"text"`
	Done bool   `json:"done"`
}

func (c *TelegramCard) Valid() bool {
	if c == nil || len(c.Fields) > 12 || len(c.Checklist) > 12 || strings.TrimSpace(c.Title) == "" {
		return false
	}
	size := len(c.Title) + len(c.Details)
	for _, field := range c.Fields {
		if strings.TrimSpace(field.Label) == "" {
			return false
		}
		size += len(field.Label) + len(field.Value)
	}
	for _, item := range c.Checklist {
		if strings.TrimSpace(item.Text) == "" {
			return false
		}
		size += len(item.Text)
	}
	if size > MaxTelegramCardBytes {
		return false
	}
	data, err := json.Marshal(c)
	return err == nil && len(data) <= MaxTelegramCardBytes
}
