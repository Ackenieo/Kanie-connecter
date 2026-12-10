package imgw_test

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ackenieo/ssrconnecter/cloud/imgw"
	c "github.com/Ackenieo/ssrconnecter/contracts"
)

type feishuWebhook interface {
	ServeWebhook(http.ResponseWriter, *http.Request)
}

func TestFeishuAdapterSendEditConfirm(t *testing.T) {
	var mu sync.Mutex
	var sends []map[string]string
	var patches []map[string]string
	var auths []string
	var tokenFetches atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/open-apis/auth/v3/tenant_access_token/internal":
			tokenFetches.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "tenant_access_token": "t-1", "expire": 7200})
		case r.URL.Path == "/open-apis/im/v1/messages" && r.Method == http.MethodPost:
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			sends = append(sends, body)
			auths = append(auths, r.Header.Get("Authorization"))
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "data": map[string]any{"message_id": "om_1"}})
		case strings.HasPrefix(r.URL.Path, "/open-apis/im/v1/messages/") && r.Method == http.MethodPatch:
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			patches = append(patches, body)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 0})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	im := imgw.NewFeishu("app", "secret", "vt", "", srv.URL, srv.Client())
	ctx := context.Background()
	chat := c.IMChat{Platform: "feishu", ChatID: "oc_1"}

	ref, err := im.Send(ctx, chat, "hello")
	if err != nil || ref.MessageID != "om_1" {
		t.Fatalf("Send failed: ref=%+v err=%v", ref, err)
	}
	if err := im.Edit(ctx, ref, "progress"); err != nil {
		t.Fatalf("Edit failed: %v", err)
	}
	confirm := c.NewConfirmID()
	confirmRef, err := im.AskConfirm(ctx, c.ConfirmPrompt{Confirm: confirm, Chat: chat, Text: "Promote?"})
	if err != nil || confirmRef.MessageID != "om_1" {
		t.Fatalf("AskConfirm failed: ref=%+v err=%v", confirmRef, err)
	}

	mu.Lock()
	first, card := sends[0], sends[1]
	patch := patches[0]
	auth := auths[0]
	mu.Unlock()
	if first["receive_id"] != "oc_1" || first["msg_type"] != "text" {
		t.Fatalf("unexpected text send: %+v", first)
	}
	var textPayload struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal([]byte(first["content"]), &textPayload); err != nil || textPayload.Text != "hello" {
		t.Fatalf("unexpected text content: %q (%v)", first["content"], err)
	}
	if patchText := patch["content"]; !strings.Contains(patchText, `"progress"`) {
		t.Fatalf("unexpected patch content: %q", patchText)
	}
	if card["msg_type"] != "interactive" ||
		!strings.Contains(card["content"], "approve:"+string(confirm)) ||
		!strings.Contains(card["content"], "deny:"+string(confirm)) {
		t.Fatalf("confirm card missing approve/deny buttons: %q", card["content"])
	}
	if auth != "Bearer t-1" {
		t.Fatalf("unexpected authorization header %q", auth)
	}

	// The tenant token is cached: one token fetch for three API calls.
	if n := tokenFetches.Load(); n != 1 {
		t.Fatalf("expected cached tenant token, got %d fetches", n)
	}
}

func TestFeishuWebhookPlainMode(t *testing.T) {
	im := imgw.NewFeishu("app", "secret", "vt", "", "", nil)
	hook := im.(feishuWebhook)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	inbounds := make(chan c.IMInbound, 8)
	go func() {
		_ = im.Run(ctx, func(_ context.Context, in c.IMInbound) { inbounds <- in })
	}()

	post := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/im/webhook/feishu", strings.NewReader(body))
		rec := httptest.NewRecorder()
		hook.ServeWebhook(rec, req)
		return rec
	}

	// URL verification echoes the challenge.
	rec := post(`{"type":"url_verification","challenge":"ch-1","token":"vt"}`)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"challenge":"ch-1"`) {
		t.Fatalf("url verification failed: %d %s", rec.Code, rec.Body.String())
	}
	if got := post(`{"type":"url_verification","challenge":"ch-1","token":"wrong"}`); got.Code != http.StatusUnauthorized {
		t.Fatalf("expected bad verification token rejected, got %d", got.Code)
	}

	messageEvent := `{"schema":"2.0","header":{"event_type":"im.message.receive_v1","token":"vt","app_id":"app"},` +
		`"event":{"sender":{"sender_id":{"open_id":"ou_alice"}},` +
		`"message":{"message_id":"om_9","chat_id":"oc_1","message_type":"text",` +
		`"content":"{\"text\":\"/task hi\"}","create_time":"1700000000000"}}}`

	var last *httptest.ResponseRecorder
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		last = post(messageEvent)
		if last.Code == http.StatusOK && strings.Contains(last.Body.String(), `"code":0`) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if last.Code != http.StatusOK {
		t.Fatalf("expected message event accepted, got %d", last.Code)
	}
	select {
	case in := <-inbounds:
		if in.Command != "task" || in.Args != "hi" || in.From.UserID != "ou_alice" || in.Chat.ChatID != "oc_1" {
			t.Fatalf("unexpected message inbound: %+v", in)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Feishu message inbound")
	}

	confirm := c.NewConfirmID()
	cardEvent := `{"schema":"2.0","header":{"event_type":"card.action.trigger","token":"vt"},` +
		`"event":{"operator":{"open_id":"ou_alice"},"action":{"tag":"button","value":{"data":"approve:` + string(confirm) + `"}},` +
		`"context":{"open_message_id":"om_1","open_chat_id":"oc_1"}}}`
	if got := post(cardEvent); got.Code != http.StatusOK {
		t.Fatalf("card action rejected: %d", got.Code)
	}
	select {
	case in := <-inbounds:
		if in.Confirm != confirm || !in.Approved || in.Chat.ChatID != "oc_1" {
			t.Fatalf("unexpected card action inbound: %+v", in)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Feishu card action")
	}

	if got := post(`{"schema":"2.0","header":{"event_type":"im.message.receive_v1","token":"wrong"},"event":{}}`); got.Code != http.StatusUnauthorized {
		t.Fatalf("expected wrong event token rejected, got %d", got.Code)
	}
}

func TestFeishuWebhookEncryptedMode(t *testing.T) {
	const encryptKey = "enc-key"
	im := imgw.NewFeishu("app", "secret", "vt", encryptKey, "", nil)
	hook := im.(feishuWebhook)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	inbounds := make(chan c.IMInbound, 4)
	go func() {
		_ = im.Run(ctx, func(_ context.Context, in c.IMInbound) { inbounds <- in })
	}()

	plain := []byte(`{"schema":"2.0","header":{"event_type":"im.message.receive_v1","token":"vt","app_id":"app"},` +
		`"event":{"sender":{"sender_id":{"open_id":"ou_bob"}},` +
		`"message":{"message_id":"om_2","chat_id":"oc_2","message_type":"text",` +
		`"content":"{\"text\":\"/bind ABC\"}","create_time":"1700000000000"}}}`)
	body, timestamp, nonce, signature := feishuEncrypt(encryptKey, plain)

	post := func(payload []byte, stamp, nonceValue, sig string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/im/webhook/feishu", bytes.NewReader(payload))
		req.Header.Set("X-Lark-Request-Timestamp", stamp)
		req.Header.Set("X-Lark-Request-Nonce", nonceValue)
		req.Header.Set("X-Lark-Signature", sig)
		rec := httptest.NewRecorder()
		hook.ServeWebhook(rec, req)
		return rec
	}

	var last *httptest.ResponseRecorder
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		last = post(body, timestamp, nonce, signature)
		if last.Code == http.StatusOK && strings.Contains(last.Body.String(), `"code":0`) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if last.Code != http.StatusOK {
		t.Fatalf("expected encrypted event accepted, got %d: %s", last.Code, last.Body.String())
	}
	select {
	case in := <-inbounds:
		if in.Command != "bind" || in.Args != "ABC" || in.From.UserID != "ou_bob" {
			t.Fatalf("unexpected encrypted inbound: %+v", in)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for encrypted Feishu inbound")
	}

	if got := post(body, timestamp, nonce, "deadbeef"); got.Code != http.StatusUnauthorized {
		t.Fatalf("expected bad signature rejected, got %d", got.Code)
	}
}

// feishuEncrypt produces Feishu's AES-256-CBC envelope plus signature headers.
func feishuEncrypt(encryptKey string, plain []byte) (body []byte, timestamp, nonce, signature string) {
	timestamp, nonce = "1700000000", "nonce-1"
	key := sha256.Sum256([]byte(encryptKey))
	block, _ := aes.NewCipher(key[:])
	iv := []byte("0123456789abcdef")
	padding := aes.BlockSize - len(plain)%aes.BlockSize
	padded := append(append([]byte(nil), plain...), bytes.Repeat([]byte{byte(padding)}, padding)...)
	ciphertext := make([]byte, len(padded))
	cipher.NewCBCEncrypter(block, iv).CryptBlocks(ciphertext, padded)
	encoded := base64.StdEncoding.EncodeToString(append(append([]byte(nil), iv...), ciphertext...))

	body, _ = json.Marshal(map[string]string{"encrypt": encoded})
	sum := sha256.Sum256([]byte(timestamp + nonce + encryptKey + string(body)))
	return body, timestamp, nonce, hex.EncodeToString(sum[:])
}
