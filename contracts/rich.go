package contracts

import (
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// Rich messages are the machine -> cloud presentation contract: the executing
// machine describes *what* to show (blocks and a semantic sticker alias) and
// the IM gateway decides *how* (Telegram entities, sticker file ids, emoji).
// This keeps the cloud at zero LLM and stops vendor CLIs from carrying
// platform-specific payloads.
const (
	// MaxRichBytes bounds one encoded RichMessage so a chatty agent cannot
	// blow the 2C2G event stream budget.
	MaxRichBytes = 4 << 10
	// MaxRichBlocks bounds rendering work per message.
	MaxRichBlocks = 12
	// MaxRichItems bounds fields/checklist entries per block.
	MaxRichItems = 12
	// MaxRichTitleBytes bounds the headline line.
	MaxRichTitleBytes = 256
)

// ReplyRich is the task reply format that opts a task into streaming and final
// RichMessage output. An empty ReplyFormat keeps the legacy plain-text path.
const ReplyRich = "rich_v1"

// ValidReplyFormat reports whether a submit request may carry this format.
// Empty is the legacy plain-text path. Both card formats are top-level only:
// a delegated task inherits its parent's presentation.
func ValidReplyFormat(format string) bool {
	switch format {
	case "":
		return true
	case ReplyTelegramCard, ReplyRich:
		return true
	}
	return false
}

// RichBlockKind enumerates the visual primitives a machine may request.
type RichBlockKind string

const (
	RichBlockText      RichBlockKind = "text"      // paragraph
	RichBlockFields    RichBlockKind = "fields"    // label/value table
	RichBlockChecklist RichBlockKind = "checklist" // done/todo list
	RichBlockCode      RichBlockKind = "code"      // monospace snippet
	RichBlockProgress  RichBlockKind = "progress"  // 0..100 bar
	RichBlockDivider   RichBlockKind = "divider"   // horizontal rule
)

var richBlockKinds = map[RichBlockKind]bool{
	RichBlockText:      true,
	RichBlockFields:    true,
	RichBlockChecklist: true,
	RichBlockCode:      true,
	RichBlockProgress:  true,
	RichBlockDivider:   true,
}

// Tone is the sentiment carried by a message; the gateway maps it to colors
// or icons where the platform allows.
type Tone string

const (
	ToneNeutral Tone = "neutral"
	ToneInfo    Tone = "info"
	ToneSuccess Tone = "success"
	ToneWarning Tone = "warning"
	ToneDanger  Tone = "danger"
)

var tones = map[Tone]bool{
	ToneNeutral: true, ToneInfo: true, ToneSuccess: true,
	ToneWarning: true, ToneDanger: true,
}

// RichListItem is one row of a fields/checklist block.
type RichListItem struct {
	Label string `json:"label,omitempty"`
	Value string `json:"value,omitempty"`
	Text  string `json:"text,omitempty"`
	Done  bool   `json:"done,omitempty"`
}

// RichBlock is one visual primitive. Which fields matter depends on Kind:
//   - text/code: Text
//   - fields/checklist: Items
//   - progress: Value (0..100) and Text as the caption
//   - divider: nothing
type RichBlock struct {
	Kind     RichBlockKind  `json:"kind"`
	Text     string         `json:"text,omitempty"`
	Language string         `json:"language,omitempty"` // code only
	Items    []RichListItem `json:"items,omitempty"`
	Value    int            `json:"value,omitempty"`
}

// RichMessage is one machine-authored visual message. Text is the plain
// fallback every platform can render; Blocks, Details and Sticker are
// optional sugar.
type RichMessage struct {
	Title  string      `json:"title,omitempty"`
	Text   string      `json:"text,omitempty"`
	Tone   Tone        `json:"tone,omitempty"`
	Blocks []RichBlock `json:"blocks,omitempty"`
	// Details is long-form output the client collapses by default (logs, test
	// output). Platforms without a collapsible primitive show it inline.
	Details string `json:"details,omitempty"`
	// Sticker is a semantic alias, never a platform sticker id: the machine
	// cannot know which packs a chat has installed.
	Sticker StickerAlias `json:"sticker,omitempty"`
}

// Valid reports whether the message can be rendered without guessing.
func (m *RichMessage) Valid() bool {
	if m == nil {
		return false
	}
	if m.Tone != "" && !tones[m.Tone] {
		return false
	}
	if m.Sticker != "" && !m.Sticker.Valid() {
		return false
	}
	if len(m.Blocks) > MaxRichBlocks {
		return false
	}
	if strings.TrimSpace(m.Title) == "" && strings.TrimSpace(m.Text) == "" && len(m.Blocks) == 0 {
		return false
	}
	if len(m.Title) > MaxRichTitleBytes || len(m.Details) > MaxEventTextBytes {
		return false
	}
	for _, block := range m.Blocks {
		if !block.valid() {
			return false
		}
	}
	data, err := json.Marshal(m)
	if err != nil {
		return false
	}
	return len(data) <= MaxRichBytes && len(m.Text) <= MaxEventTextBytes
}

func (b RichBlock) valid() bool {
	if !richBlockKinds[b.Kind] {
		return false
	}
	if len(b.Items) > MaxRichItems {
		return false
	}
	switch b.Kind {
	case RichBlockText, RichBlockCode:
		return strings.TrimSpace(b.Text) != ""
	case RichBlockFields:
		if len(b.Items) == 0 {
			return false
		}
		for _, item := range b.Items {
			if strings.TrimSpace(item.Label) == "" {
				return false
			}
		}
		return true
	case RichBlockChecklist:
		if len(b.Items) == 0 {
			return false
		}
		for _, item := range b.Items {
			if strings.TrimSpace(item.Text) == "" {
				return false
			}
		}
		return true
	case RichBlockProgress:
		return b.Value >= 0 && b.Value <= 100
	case RichBlockDivider:
		return len(b.Items) == 0
	}
	return false
}

// Normalize clamps a machine-authored message into the limits above so a
// slightly oversized reply still renders instead of being dropped. It never
// invents content: invalid blocks are dropped, long text is truncated.
func (m *RichMessage) Normalize() {
	if m == nil {
		return
	}
	m.Title = clampUTF8(m.Title, MaxRichTitleBytes)
	m.Text = clampUTF8(m.Text, MaxEventTextBytes)
	m.Details = clampUTF8(m.Details, MaxEventTextBytes)
	if m.Tone != "" && !tones[m.Tone] {
		m.Tone = ToneNeutral
	}
	if m.Sticker != "" && !m.Sticker.Valid() {
		m.Sticker = ""
	}
	blocks := m.Blocks[:0]
	for _, block := range m.Blocks {
		if len(blocks) == MaxRichBlocks {
			break
		}
		if len(block.Items) > MaxRichItems {
			block.Items = block.Items[:MaxRichItems]
		}
		block.Text = clampUTF8(block.Text, MaxEventTextBytes)
		if !block.valid() {
			continue
		}
		blocks = append(blocks, block)
	}
	m.Blocks = blocks
	for len(m.Blocks) > 0 {
		data, err := json.Marshal(m)
		if err != nil || len(data) <= MaxRichBytes {
			return
		}
		m.Blocks = m.Blocks[:len(m.Blocks)-1]
	}
	for len(m.Text) > 0 {
		data, err := json.Marshal(m)
		if err != nil || len(data) <= MaxRichBytes {
			return
		}
		m.Text = clampUTF8(m.Text, len(m.Text)/2)
	}
}

// clampUTF8 truncates on a rune boundary so Telegram never receives invalid UTF-8.
func clampUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	s = s[:maxBytes]
	for len(s) > 0 && !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}
