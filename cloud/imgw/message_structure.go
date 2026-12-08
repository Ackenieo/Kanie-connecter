package imgw

import (
	"strconv"
	"strings"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// Message is one inbound platform message after the adapter has normalized it.
// It keeps the fields the gateway routes on (who, where, when, reply target)
// so Telegram's wire types stay inside telegram.go.
type Message struct {
	ID      c.MessageID  `json:"id"`
	From    c.IMIdentity `json:"from"`
	Chat    c.IMChat     `json:"chat"`
	At      time.Time    `json:"at"`
	ReplyTo *c.MessageID `json:"reply_to,omitempty"`
	Text    string       `json:"text,omitempty"`
}

// Inbound maps a message onto the command router. A leading slash selects an
// explicit command; any other non-empty text becomes an implicit /chat so the
// task reply format matches an explicit /chat on the same platform.
func (m Message) Inbound() (c.IMInbound, bool) {
	if m.From.Platform == "" || m.From.UserID == "" || m.Chat.Platform == "" || m.Chat.ChatID == "" {
		return c.IMInbound{}, false
	}
	in := c.IMInbound{From: m.From, Chat: m.Chat}
	if cmd, args, ok := parseSlashCommand(m.Text); ok {
		in.Command, in.Args = cmd, args
		return in, true
	}
	prompt := strings.TrimSpace(m.Text)
	if prompt == "" {
		return c.IMInbound{}, false
	}
	in.Command, in.Args = "chat", prompt
	return in, true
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
	if msg.From != nil {
		m.From = c.IMIdentity{Platform: "telegram", UserID: strconv.FormatInt(msg.From.ID, 10)}
	}
	m.Chat = c.IMChat{Platform: "telegram", ChatID: strconv.FormatInt(msg.Chat.ID, 10)}
	if msg.ReplyToMessage != nil && msg.ReplyToMessage.MessageID != 0 {
		id := c.MessageID(strconv.FormatInt(msg.ReplyToMessage.MessageID, 10))
		m.ReplyTo = &id
	}
	return m
}

func unixTime(sec int64) time.Time {
	if sec == 0 {
		return time.Time{}
	}
	return time.Unix(sec, 0).UTC()
}
