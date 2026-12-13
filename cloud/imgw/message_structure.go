package imgw

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// MessageKind classifies a normalized inbound platform message.
type MessageKind string

const (
	MessageText     MessageKind = "text"
	MessageMedia    MessageKind = "media"
	MessageSystem   MessageKind = "system"
	MessageCallback MessageKind = "callback"
)

// mediaCommand routes an attachment-only message to the gateway's guidance
// handler instead of the task pipeline. The whitespace keeps a user from typing
// it as a slash command.
const mediaCommand = "media message"

// attachmentCaveat tells the task reader that the file itself never leaves the
// cloud in the current version.
const attachmentCaveat = "（云端可见，机器端暂不可读取文件内容）"

// Entity is one piece of message markup in Telegram's UTF-16 offset model.
type Entity struct {
	Type   string `json:"type"`
	Offset int    `json:"offset"`
	Length int    `json:"length"`
}

// Attachment is one non-text payload carried by a message: a file, a sticker,
// a location, a poll, and so on. Only the fields the kind actually uses are set.
type Attachment struct {
	Kind     string `json:"kind"`
	FileID   string `json:"file_id,omitempty"`
	FileName string `json:"file_name,omitempty"`
	MIME     string `json:"mime,omitempty"`
	Size     int64  `json:"size,omitempty"`
	Width    int    `json:"width,omitempty"`
	Height   int    `json:"height,omitempty"`
	Duration int    `json:"duration,omitempty"`
	Emoji    string `json:"emoji,omitempty"`
	// Text carries kind-specific detail: coordinates, venue, contact, poll question.
	Text string `json:"text,omitempty"`
}

var attachmentLabels = map[string]string{
	"photo":      "图片",
	"document":   "文件",
	"voice":      "语音",
	"audio":      "音频",
	"video":      "视频",
	"video_note": "视频消息",
	"sticker":    "贴纸",
	"animation":  "动图",
	"location":   "位置",
	"venue":      "地点",
	"contact":    "联系人",
	"poll":       "投票",
	"dice":       "骰子",
}

// Describe renders a short human-readable manifest line for one attachment.
func (a Attachment) Describe() string {
	label, ok := attachmentLabels[a.Kind]
	if !ok {
		label = a.Kind
	}
	var b strings.Builder
	b.WriteString(label)
	switch a.Kind {
	case "photo", "video", "animation":
		if a.Width > 0 && a.Height > 0 {
			fmt.Fprintf(&b, " %d×%d", a.Width, a.Height)
		}
		b.WriteString(durationText(a.Duration))
	case "voice", "video_note":
		b.WriteString(durationText(a.Duration))
	case "audio":
		if a.FileName != "" {
			b.WriteString(" " + a.FileName)
		}
		b.WriteString(durationText(a.Duration))
	case "document":
		if a.FileName != "" {
			b.WriteString(" " + a.FileName)
		}
		if a.MIME != "" {
			b.WriteString(" (" + a.MIME + ")")
		}
	case "sticker":
		if a.Emoji != "" {
			b.WriteString(" " + a.Emoji)
		}
	case "dice":
		if a.Emoji != "" {
			b.WriteString(" " + a.Emoji)
		}
		if a.Text != "" {
			b.WriteString(" " + a.Text)
		}
	case "location", "venue", "contact", "poll":
		if a.Text != "" {
			b.WriteString(" " + a.Text)
		}
	}
	if a.Size > 0 {
		b.WriteString(" " + humanBytes(a.Size))
	}
	return b.String()
}

func durationText(sec int) string {
	switch {
	case sec <= 0:
		return ""
	case sec < 60:
		return fmt.Sprintf(" %ds", sec)
	default:
		return fmt.Sprintf(" %d分%02d秒", sec/60, sec%60)
	}
}

func humanBytes(n int64) string {
	switch {
	case n < 1<<10:
		return fmt.Sprintf("%dB", n)
	case n < 1<<20:
		return fmt.Sprintf("%dKB", n/(1<<10))
	default:
		return fmt.Sprintf("%.1fMB", float64(n)/(1<<20))
	}
}

// Message is one inbound platform message after the adapter has normalized it.
// It keeps who/where/when/reply target, the content kind, rich text markup and
// attachments, so Telegram's wire types stay inside telegram.go and every
// message kind (text, media, service notice, button press) shares one shape.
type Message struct {
	ID      c.MessageID  `json:"id"`
	From    c.IMIdentity `json:"from"`
	Chat    c.IMChat     `json:"chat"`
	Thread  string       `json:"thread,omitempty"`
	At      time.Time    `json:"at"`
	ReplyTo *c.MessageID `json:"reply_to,omitempty"`
	Kind    MessageKind  `json:"kind"`

	// Text is the message body or, for media, the caption.
	Text     string   `json:"text,omitempty"`
	Entities []Entity `json:"entities,omitempty"`
	// Attachments holds the non-text payloads in wire order.
	Attachments []Attachment `json:"attachments,omitempty"`
	// Callback is the raw inline-keyboard payload for MessageCallback.
	Callback string `json:"callback,omitempty"`
}

// Inbound maps a message onto the command router. A leading slash selects an
// explicit command; media with a caption becomes an implicit /chat prompt that
// carries the attachment manifest; attachment-only messages go to mediaCommand
// so the caller can explain the text-only task pipeline.
func (m Message) Inbound() (c.IMInbound, bool) {
	if m.From.Platform == "" || m.From.UserID == "" || m.Chat.Platform == "" || m.Chat.ChatID == "" {
		return c.IMInbound{}, false
	}
	in := c.IMInbound{From: m.From, Chat: m.Chat}
	// Scope routing, draft selection, approval and file staging to the same topic.
	if m.Thread != "" {
		in.Chat.ChatID += "\x1f" + m.Thread
	}
	switch m.Kind {
	case MessageCallback:
		return m.callbackInbound(in)
	case MessageSystem:
		return c.IMInbound{}, false
	}
	if len(m.Attachments) == 1 {
		a := m.Attachments[0]
		if a.Kind == "document" && a.FileID != "" {
			in.Document = &c.IMDocument{FileID: a.FileID, FileName: a.FileName, Size: a.Size}
			return in, true
		}
	}
	if cmd, args, ok := parseSlashCommand(m.Text); ok {
		in.Command, in.Args = cmd, args
		return in, true
	}
	if len(m.Attachments) > 0 {
		manifest := m.attachmentManifest()
		if caption := strings.TrimSpace(m.Text); caption != "" {
			in.Command, in.Args = "chat", caption+"\n\n"+manifest+"\n"+attachmentCaveat
			return in, true
		}
		in.Command, in.Args = mediaCommand, manifest
		return in, true
	}
	prompt := strings.TrimSpace(m.Text)
	if prompt == "" {
		return c.IMInbound{}, false
	}
	in.Command, in.Args = "chat", prompt
	return in, true
}

// callbackInbound decodes the two button families the gateway emits: task
// picker navigation/selection and tier-2 approve/deny.
func (m Message) callbackInbound(in c.IMInbound) (c.IMInbound, bool) {
	if choice, ok := strings.CutPrefix(m.Callback, taskPickerPrefix); ok && choice != "" {
		in.Command, in.Args = taskPickerCommand, choice
		return in, true
	}
	var confirmID c.ConfirmID
	var approved bool
	switch {
	case strings.HasPrefix(m.Callback, "approve:"):
		confirmID = c.ConfirmID(strings.TrimPrefix(m.Callback, "approve:"))
		approved = true
	case strings.HasPrefix(m.Callback, "deny:"):
		confirmID = c.ConfirmID(strings.TrimPrefix(m.Callback, "deny:"))
	default:
		return c.IMInbound{}, false
	}
	if confirmID == "" {
		return c.IMInbound{}, false
	}
	in.Confirm, in.Approved = confirmID, approved
	return in, true
}

func (m Message) attachmentManifest() string {
	parts := make([]string, 0, len(m.Attachments))
	for _, a := range m.Attachments {
		parts = append(parts, a.Describe())
	}
	return "[附件] " + strings.Join(parts, "；")
}

// tgMessageToMessage converts a Telegram message into the gateway's neutral
// shape; Date is unix seconds (UTC) and absent metadata stays zero.
func tgMessageToMessage(msg *tgMessage) Message {
	if msg == nil {
		return Message{}
	}
	m := Message{
		ID:   c.MessageID(strconv.FormatInt(msg.MessageID, 10)),
		Text: msg.Text,
		At:   unixTime(msg.Date),
	}
	if m.Text == "" {
		m.Text = msg.Caption
	}
	if msg.MessageThreadID != 0 {
		m.Thread = strconv.FormatInt(msg.MessageThreadID, 10)
	}
	if msg.From != nil {
		m.From = c.IMIdentity{Platform: "telegram", UserID: strconv.FormatInt(msg.From.ID, 10)}
	}
	m.Chat = c.IMChat{Platform: "telegram", ChatID: strconv.FormatInt(msg.Chat.ID, 10)}
	if msg.ReplyToMessage != nil && msg.ReplyToMessage.MessageID != 0 {
		id := c.MessageID(strconv.FormatInt(msg.ReplyToMessage.MessageID, 10))
		m.ReplyTo = &id
	}
	entities := msg.Entities
	if len(entities) == 0 {
		entities = msg.CaptionEntities
	}
	m.Entities = tgEntities(entities)
	m.Attachments = tgAttachments(msg)
	m.Kind = classifyTGMessage(msg, m.Attachments)
	return m
}

func tgEntities(entities []tgMessageEntity) []Entity {
	if len(entities) == 0 {
		return nil
	}
	out := make([]Entity, 0, len(entities))
	for _, e := range entities {
		out = append(out, Entity{Type: e.Type, Offset: e.Offset, Length: e.Length})
	}
	return out
}

func classifyTGMessage(msg *tgMessage, attachments []Attachment) MessageKind {
	switch {
	case len(attachments) > 0:
		return MessageMedia
	case msg.NewChatMembers != nil, msg.LeftChatMember != nil, msg.PinnedMessage != nil,
		msg.GroupChatCreated, msg.SupergroupChatCreated, msg.ChannelChatCreated,
		msg.MigrateToChatID != 0:
		return MessageSystem
	default:
		return MessageText
	}
}

// tgAttachments picks the single content payload a Telegram message may carry.
// Photo sizes are ordered smallest first, so the last one is the largest.
func tgAttachments(msg *tgMessage) []Attachment {
	switch {
	case len(msg.Photo) > 0:
		largest := msg.Photo[len(msg.Photo)-1]
		return []Attachment{{
			Kind:   "photo",
			FileID: largest.FileID,
			Size:   largest.FileSize,
			Width:  largest.Width,
			Height: largest.Height,
		}}
	case msg.Document != nil:
		return []Attachment{tgFileAttachment("document", msg.Document)}
	case msg.Voice != nil:
		return []Attachment{tgFileAttachment("voice", msg.Voice)}
	case msg.Audio != nil:
		return []Attachment{tgFileAttachment("audio", msg.Audio)}
	case msg.Video != nil:
		return []Attachment{tgFileAttachment("video", msg.Video)}
	case msg.VideoNote != nil:
		return []Attachment{tgFileAttachment("video_note", msg.VideoNote)}
	case msg.Sticker != nil:
		return []Attachment{tgFileAttachment("sticker", msg.Sticker)}
	case msg.Animation != nil:
		return []Attachment{tgFileAttachment("animation", msg.Animation)}
	case msg.Location != nil:
		return []Attachment{{Kind: "location", Text: formatCoords(msg.Location)}}
	case msg.Venue != nil:
		return []Attachment{{Kind: "venue", Text: joinNonEmpty(msg.Venue.Title, msg.Venue.Address)}}
	case msg.Contact != nil:
		return []Attachment{{Kind: "contact", Text: joinNonEmpty(
			joinNonEmpty(msg.Contact.FirstName, msg.Contact.LastName), msg.Contact.PhoneNumber)}}
	case msg.Poll != nil:
		return []Attachment{{Kind: "poll", Text: msg.Poll.Question}}
	case msg.Dice != nil:
		return []Attachment{{Kind: "dice", Emoji: msg.Dice.Emoji, Text: fmt.Sprintf("点数 %d", msg.Dice.Value)}}
	default:
		return nil
	}
}

func tgFileAttachment(kind string, f *tgFileMedia) Attachment {
	return Attachment{
		Kind:     kind,
		FileID:   f.FileID,
		FileName: f.FileName,
		MIME:     f.MimeType,
		Size:     f.FileSize,
		Width:    f.Width,
		Height:   f.Height,
		Duration: f.Duration,
		Emoji:    f.Emoji,
	}
}

func formatCoords(loc *tgLocation) string {
	return fmt.Sprintf("%.4f,%.4f", loc.Latitude, loc.Longitude)
}

func joinNonEmpty(parts ...string) string {
	kept := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			kept = append(kept, p)
		}
	}
	return strings.Join(kept, " ")
}

func unixTime(sec int64) time.Time {
	if sec == 0 {
		return time.Time{}
	}
	return time.Unix(sec, 0).UTC()
}
