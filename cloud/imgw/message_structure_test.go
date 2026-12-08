package imgw

import (
	"testing"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func TestMessageInbound(t *testing.T) {
	from := c.IMIdentity{Platform: "telegram", UserID: "555"}
	chat := c.IMChat{Platform: "telegram", ChatID: "777"}
	tests := []struct {
		name string
		msg  Message
		want c.IMInbound
		ok   bool
	}{
		{
			name: "plain text becomes implicit chat prompt",
			msg:  Message{From: from, Chat: chat, Text: "  deploy api \n"},
			want: c.IMInbound{From: from, Chat: chat, Command: "chat", Args: "deploy api"},
			ok:   true,
		},
		{
			name: "slash command keeps name and args",
			msg:  Message{From: from, Chat: chat, Text: "/task@mesh_bot deploy api"},
			want: c.IMInbound{From: from, Chat: chat, Command: "task", Args: "deploy api"},
			ok:   true,
		},
		{
			name: "slash command without args",
			msg:  Message{From: from, Chat: chat, Text: "/status"},
			want: c.IMInbound{From: from, Chat: chat, Command: "status"},
			ok:   true,
		},
		{
			name: "empty text dropped",
			msg:  Message{From: from, Chat: chat, Text: " \n\t"},
			ok:   false,
		},
		{
			name: "missing sender dropped",
			msg:  Message{Chat: chat, Text: "/status"},
			ok:   false,
		},
		{
			name: "missing chat dropped",
			msg:  Message{From: from, Text: "/status"},
			ok:   false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := tc.msg.Inbound()
			if ok != tc.ok {
				t.Fatalf("Inbound() ok = %v, want %v (got %+v)", ok, tc.ok, got)
			}
			if got != tc.want {
				t.Fatalf("Inbound() = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestParseMessageInboundMetadata(t *testing.T) {
	msg := &tgMessage{
		MessageID:      42,
		From:           &tgUser{ID: 555},
		Chat:           tgChat{ID: 777},
		Text:           "/chat hello",
		Date:           1700000000,
		ReplyToMessage: &tgMessage{MessageID: 41},
	}

	m := tgMessageToMessage(msg)
	if m.ID != c.MessageID("42") {
		t.Fatalf("ID = %q, want 42", m.ID)
	}
	if m.From != (c.IMIdentity{Platform: "telegram", UserID: "555"}) {
		t.Fatalf("From = %+v", m.From)
	}
	if m.Chat != (c.IMChat{Platform: "telegram", ChatID: "777"}) {
		t.Fatalf("Chat = %+v", m.Chat)
	}
	if want := time.Unix(1700000000, 0).UTC(); !m.At.Equal(want) {
		t.Fatalf("At = %s, want %s", m.At, want)
	}
	if m.ReplyTo == nil || *m.ReplyTo != c.MessageID("41") {
		t.Fatalf("ReplyTo = %v, want 41", m.ReplyTo)
	}

	inbound, ok := parseMessageInbound(msg)
	if !ok || inbound.Command != "chat" || inbound.Args != "hello" {
		t.Fatalf("parseMessageInbound = %+v, %v", inbound, ok)
	}

	bare := tgMessageToMessage(&tgMessage{MessageID: 1, Chat: tgChat{ID: 1}, Text: "hi"})
	if !bare.At.IsZero() || bare.ReplyTo != nil {
		t.Fatalf("absent metadata leaked: at=%s reply=%v", bare.At, bare.ReplyTo)
	}
	if _, ok := parseMessageInbound(&tgMessage{MessageID: 2, Chat: tgChat{ID: 1}, Text: "hi"}); ok {
		t.Fatal("message without a sender must not route")
	}
}
