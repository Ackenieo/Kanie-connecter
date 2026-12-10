package imgw

import (
	"strings"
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

func TestTGMessageNormalization(t *testing.T) {
	base := func() *tgMessage {
		return &tgMessage{MessageID: 10, From: &tgUser{ID: 5}, Chat: tgChat{ID: 9}, Date: 1700000000}
	}

	photo := base()
	photo.Caption = "修一下这个报错"
	photo.CaptionEntities = []tgMessageEntity{{Type: "bold", Offset: 0, Length: 2}}
	photo.MessageThreadID = 77
	photo.Photo = []tgPhotoSize{
		{FileID: "small", Width: 90, Height: 90},
		{FileID: "big", FileSize: 2048, Width: 1280, Height: 720},
	}
	m := tgMessageToMessage(photo)
	if m.Kind != MessageMedia || m.Text != "修一下这个报错" || m.Thread != "77" {
		t.Fatalf("unexpected photo message: %+v", m)
	}
	if len(m.Entities) != 1 || m.Entities[0].Type != "bold" {
		t.Fatalf("caption entities lost: %+v", m.Entities)
	}
	if len(m.Attachments) != 1 {
		t.Fatalf("expected one attachment, got %+v", m.Attachments)
	}
	a := m.Attachments[0]
	if a.Kind != "photo" || a.FileID != "big" || a.Width != 1280 || a.Height != 720 {
		t.Fatalf("expected the largest photo rendition, got %+v", a)
	}
	if got, want := a.Describe(), "图片 1280×720 2KB"; got != want {
		t.Fatalf("photo describe = %q, want %q", got, want)
	}

	in, ok := m.Inbound()
	if !ok || in.Command != "chat" {
		t.Fatalf("captioned media should become a chat prompt, got %+v ok=%v", in, ok)
	}
	for _, want := range []string{"修一下这个报错", "[附件] 图片 1280×720", attachmentCaveat} {
		if !strings.Contains(in.Args, want) {
			t.Fatalf("prompt %q missing %q", in.Args, want)
		}
	}

	photo.Caption = ""
	photo.CaptionEntities = nil
	plain := tgMessageToMessage(photo)
	in, ok = plain.Inbound()
	if !ok || in.Command != mediaCommand || !strings.Contains(in.Args, "[附件] 图片") {
		t.Fatalf("attachment-only message should route to %q, got %+v ok=%v", mediaCommand, in, ok)
	}

	for _, tc := range []struct {
		name   string
		msg    *tgMessage
		kind   MessageKind
		check  string
		expect string
	}{
		{
			name: "document",
			msg: &tgMessage{Document: &tgFileMedia{
				FileID: "doc1", FileName: "report.pdf", MimeType: "application/pdf", FileSize: 1536,
			}},
			kind: MessageMedia, expect: "文件 report.pdf (application/pdf)",
		},
		{
			name: "voice",
			msg:  &tgMessage{Voice: &tgFileMedia{FileID: "v1", Duration: 75, FileSize: 1024}},
			kind: MessageMedia, expect: "语音 1分15秒",
		},
		{
			name: "sticker",
			msg:  &tgMessage{Sticker: &tgFileMedia{FileID: "s1", Emoji: "😀"}},
			kind: MessageMedia, expect: "贴纸 😀",
		},
		{
			name: "location",
			msg:  &tgMessage{Location: &tgLocation{Latitude: 31.2304, Longitude: 121.4737}},
			kind: MessageMedia, expect: "位置 31.2304,121.4737",
		},
		{
			name: "poll",
			msg:  &tgMessage{Poll: &tgPoll{Question: "继续吗？"}},
			kind: MessageMedia, expect: "投票 继续吗？",
		},
		{
			name: "group service notice",
			msg:  &tgMessage{NewChatMembers: []tgUser{{ID: 6}}},
			kind: MessageSystem,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := base()
			raw.Document, raw.Voice, raw.Sticker = tc.msg.Document, tc.msg.Voice, tc.msg.Sticker
			raw.Location, raw.Poll, raw.NewChatMembers = tc.msg.Location, tc.msg.Poll, tc.msg.NewChatMembers
			got := tgMessageToMessage(raw)
			if got.Kind != tc.kind {
				t.Fatalf("kind = %q, want %q (%+v)", got.Kind, tc.kind, got)
			}
			if tc.expect != "" {
				if len(got.Attachments) != 1 || !strings.Contains(got.Attachments[0].Describe(), tc.expect) {
					t.Fatalf("describe = %+v, want %q", got.Attachments, tc.expect)
				}
			}
			if tc.kind == MessageSystem {
				if _, ok := got.Inbound(); ok {
					t.Fatal("service notices must not reach the router")
				}
			}
		})
	}
}

func TestMessageCallbackInbound(t *testing.T) {
	from := c.IMIdentity{Platform: "telegram", UserID: "555"}
	chat := c.IMChat{Platform: "telegram", ChatID: "777"}
	m := Message{Kind: MessageCallback, From: from, Chat: chat}

	m.Callback = "approve:cfm_1"
	if in, ok := m.Inbound(); !ok || in.Confirm != "cfm_1" || !in.Approved {
		t.Fatalf("approve callback = %+v ok=%v", in, ok)
	}
	m.Callback = "deny:cfm_2"
	if in, ok := m.Inbound(); !ok || in.Confirm != "cfm_2" || in.Approved {
		t.Fatalf("deny callback = %+v ok=%v", in, ok)
	}
	m.Callback = taskPickerPrefix + "draft1:machine1"
	if in, ok := m.Inbound(); !ok || in.Command != taskPickerCommand || in.Args != "draft1:machine1" {
		t.Fatalf("picker callback = %+v ok=%v", in, ok)
	}
	for _, data := range []string{"unknown", "approve:", taskPickerPrefix} {
		m.Callback = data
		if _, ok := m.Inbound(); ok {
			t.Fatalf("callback %q must not route", data)
		}
	}

	cb := &tgCallbackQuery{
		ID: "cb_1", From: tgUser{ID: 555},
		Message: &tgMessage{MessageID: 42, Chat: tgChat{ID: 777}},
		Data:    "approve:cfm_3",
	}
	got, ok := tgCallbackToMessage(cb).Inbound()
	if !ok || got.Confirm != "cfm_3" || got.Chat.ChatID != "777" || got.From.UserID != "555" {
		t.Fatalf("tg callback normalization = %+v ok=%v", got, ok)
	}
	if tgCallbackToMessage(nil).Kind != "" {
		t.Fatal("nil callback must normalize to zero message")
	}
}
