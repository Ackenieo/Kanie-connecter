package imgw

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

// newTelegramRecorder spins a fake Bot API that records every method call so
// tests can assert on stickers, entities and plain text separately.
func newTelegramRecorder(t *testing.T) (*httptest.Server, func() []recordedCall) {
	var mu sync.Mutex
	var calls []recordedCall
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			http.Error(w, "bad request", 400)
			return
		}
		method := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
		mu.Lock()
		calls = append(calls, recordedCall{method: method, body: body})
		mu.Unlock()
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":42}}`))
	}))
	t.Cleanup(srv.Close)
	return srv, func() []recordedCall {
		mu.Lock()
		defer mu.Unlock()
		return append([]recordedCall(nil), calls...)
	}
}

type recordedCall struct {
	method string
	body   map[string]json.RawMessage
}

func (r recordedCall) string(t *testing.T, key string) string {
	t.Helper()
	var out string
	if raw, ok := r.body[key]; ok {
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode %s of %s: %v", key, r.method, err)
		}
	}
	return out
}

func (r recordedCall) number(t *testing.T, key string) int64 {
	t.Helper()
	var out int64
	if raw, ok := r.body[key]; ok {
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode %s of %s: %v", key, r.method, err)
		}
	}
	return out
}

func TestRenderRichMessageProducesEntities(t *testing.T) {
	msg := c.RichMessage{
		Title:   "构建完成",
		Text:    "构建完成",
		Tone:    c.ToneSuccess,
		Sticker: c.StickerSuccess,
		Details: "go test ./...\nok  	all packages",
		Blocks: []c.RichBlock{
			{Kind: c.RichBlockFields, Items: []c.RichListItem{{Label: "状态", Value: "通过"}}},
			{Kind: c.RichBlockChecklist, Items: []c.RichListItem{
				{Text: "编译", Done: true},
				{Text: "测试", Done: false},
			}},
			{Kind: c.RichBlockProgress, Value: 80, Text: "部署"},
			{Kind: c.RichBlockDivider},
			{Kind: c.RichBlockCode, Text: "go test ./...", Language: "go"},
			{Kind: c.RichBlockText, Text: "全部通过"},
		},
	}
	rendered := renderRichMessage(msg)
	text := rendered.text
	for _, want := range []string{"构建完成", "状态: 通过", "☑ 编译", "☐ 测试", "部署", "go test ./...", "全部通过"} {
		if !strings.Contains(text, want) {
			t.Fatalf("rendered text missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "─") == false {
		t.Fatalf("divider not rendered:\n%s", text)
	}

	types := map[string]int{}
	for _, e := range rendered.entities {
		types[e.Type]++
		if e.Offset < 0 || e.Length <= 0 {
			t.Fatalf("bad entity span: %+v", e)
		}
	}
	for _, want := range []string{"bold", "code", "expandable_blockquote"} {
		if types[want] == 0 {
			t.Fatalf("missing %s entity: %+v", want, rendered.entities)
		}
	}
	if rendered.sticker != c.StickerSuccess {
		t.Fatalf("sticker alias = %q, want success", rendered.sticker)
	}
	if rendered.textLength() > telegramTextLimit {
		t.Fatalf("rendered text exceeds Telegram limit: %d", rendered.textLength())
	}
}

func TestRenderRichMessageFallsBackToPlainText(t *testing.T) {
	rendered := renderRichMessage(c.RichMessage{
		Title:  "标题",
		Blocks: []c.RichBlock{{Kind: c.RichBlockText, Text: "正文"}},
	})
	if len(rendered.entities) != 1 || rendered.entities[0].Type != "bold" {
		t.Fatalf("only the title should be bold: %+v", rendered.entities)
	}
	if rendered.plain == "" {
		t.Fatal("plain fallback must be populated")
	}
}

func TestNotifyRichSendsStickerThenEdits(t *testing.T) {
	srv, calls := newTelegramRecorder(t)
	g := NewGateway(Config{}, Deps{
		IM: NewTelegram("test", srv.URL, srv.Client()),
		StickerFileIDs: map[c.StickerAlias]string{
			c.StickerSuccess: "FILEID_SUCCESS",
		},
	})
	ref := c.IMMessageRef{Chat: c.IMChat{Platform: "telegram", ChatID: "2"}, MessageID: "42"}
	if err := g.NotifyRichMessage(context.Background(), ref, c.RichMessage{
		Title: "完成", Text: "完成", Tone: c.ToneSuccess, Sticker: c.StickerSuccess,
	}); err != nil {
		t.Fatal(err)
	}

	got := calls()
	if len(got) != 2 {
		t.Fatalf("expected sticker then edit, got %d calls: %+v", len(got), got)
	}
	if got[0].method != "sendSticker" || got[0].string(t, "sticker") != "FILEID_SUCCESS" {
		t.Fatalf("first call = %s %v", got[0].method, got[0].body)
	}
	if got[1].method != "editMessageText" || got[1].number(t, "message_id") != 42 {
		t.Fatalf("second call = %s %v", got[1].method, got[1].body)
	}
	if !strings.Contains(got[1].string(t, "text"), "完成") {
		t.Fatalf("edit text = %q", got[1].string(t, "text"))
	}
}

func TestNotifyRichUsesEmojiWhenStickerUnconfigured(t *testing.T) {
	srv, calls := newTelegramRecorder(t)
	g := NewGateway(Config{}, Deps{IM: NewTelegram("test", srv.URL, srv.Client())})
	ref := c.IMMessageRef{Chat: c.IMChat{Platform: "telegram", ChatID: "2"}, MessageID: "42"}
	if err := g.NotifyRichMessage(context.Background(), ref, c.RichMessage{
		Title: "失败", Text: "失败", Tone: c.ToneDanger, Sticker: c.StickerFailure,
	}); err != nil {
		t.Fatal(err)
	}
	got := calls()
	if len(got) != 1 || got[0].method != "editMessageText" {
		t.Fatalf("expected a single edit, got %+v", got)
	}
	text := got[0].string(t, "text")
	if !strings.Contains(text, c.StickerFailure.Emoji()) {
		t.Fatalf("emoji fallback missing from %q", text)
	}
}

func TestRichMessageRejectsOversized(t *testing.T) {
	im := fakes.NewIM()
	g := NewGateway(Config{}, Deps{IM: im})
	ref := c.IMMessageRef{Chat: c.IMChat{Platform: "telegram", ChatID: "2"}, MessageID: "42"}
	msg := c.RichMessage{Title: "t", Text: strings.Repeat("x", c.MaxRichBytes+1)}
	if err := g.NotifyRichMessage(context.Background(), ref, msg); err == nil {
		t.Fatal("oversized message accepted")
	}
}
