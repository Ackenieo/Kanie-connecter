package imgw_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ackenieo/ssrconnecter/cloud/imgw"
	c "github.com/Ackenieo/ssrconnecter/contracts"
)

type oneBotWebhook interface {
	ServeWebhook(http.ResponseWriter, *http.Request)
}

func TestOneBotAdapter(t *testing.T) {
	const apiToken = "onebot-api-token"
	const secret = "report-secret"
	var mu sync.Mutex
	var sent []map[string]any
	var authHeaders []string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/send_msg" {
			http.NotFound(w, r)
			return
		}
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		sent = append(sent, body)
		authHeaders = append(authHeaders, r.Header.Get("Authorization"))
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "ok", "retcode": 0, "data": map[string]any{"message_id": 101},
		})
	}))
	defer srv.Close()

	im := imgw.NewOneBot(srv.URL, apiToken, secret, srv.Client())
	ctx := context.Background()

	ref, err := im.Send(ctx, c.IMChat{Platform: "onebot", ChatID: "group:42"}, "hello")
	if err != nil || ref.MessageID != "101" {
		t.Fatalf("Send failed: ref=%+v err=%v", ref, err)
	}
	if err := im.Edit(ctx, ref, "progress"); err != nil {
		t.Fatalf("Edit should degrade to a follow-up message: %v", err)
	}
	confirm := c.NewConfirmID()
	if _, err := im.AskConfirm(ctx, c.ConfirmPrompt{Confirm: confirm, Chat: c.IMChat{Platform: "onebot", ChatID: "private:7"}, Text: "Promote?"}); err != nil {
		t.Fatalf("AskConfirm failed: %v", err)
	}

	mu.Lock()
	first, second, third := sent[0], sent[1], sent[2]
	auths := append([]string(nil), authHeaders...)
	mu.Unlock()
	if first["message"] != "hello" || first["message_type"] != "group" || first["group_id"] != float64(42) || first["auto_escape"] != true {
		t.Fatalf("unexpected group send payload: %+v", first)
	}
	if second["message"] != "progress" {
		t.Fatalf("Edit must resend progress text: %+v", second)
	}
	if third["message_type"] != "private" || third["user_id"] != float64(7) {
		t.Fatalf("unexpected private send payload: %+v", third)
	}
	if body, _ := third["message"].(string); !strings.Contains(body, "approve "+string(confirm)) {
		t.Fatalf("AskConfirm must explain text approval, got %q", body)
	}
	for _, auth := range auths {
		if auth != "Bearer "+apiToken {
			t.Fatalf("unexpected authorization header %q", auth)
		}
	}

	if _, err := im.Send(ctx, c.IMChat{Platform: "onebot", ChatID: "42"}, "x"); !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("expected invalid chat id error, got %v", err)
	}
	if _, err := im.Send(ctx, c.IMChat{Platform: "onebot", ChatID: "group:abc"}, "x"); !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("expected numeric chat id error, got %v", err)
	}

	hook, ok := im.(oneBotWebhook)
	if !ok {
		t.Fatal("onebot adapter must accept webhook pushes")
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	inbounds := make(chan c.IMInbound, 8)
	go func() {
		_ = im.Run(runCtx, func(_ context.Context, in c.IMInbound) { inbounds <- in })
	}()

	event := []byte(`{"post_type":"message","message_type":"group","message_id":900,"group_id":42,` +
		`"user_id":7,"self_id":1,"time":1700000000,` +
		`"message":[{"type":"text","data":{"file":"/task deploy"}}]}`)

	post := func(body []byte, signature bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/im/webhook/onebot", strings.NewReader(string(body)))
		if signature {
			req.Header.Set("X-Signature", oneBotSign(secret, body))
		}
		rec := httptest.NewRecorder()
		hook.ServeWebhook(rec, req)
		return rec
	}

	var rec *httptest.ResponseRecorder
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rec = post(event, true)
		if rec.Code == http.StatusNoContent {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if rec.Code != http.StatusNoContent {
		t.Fatalf("expected 204 once the gateway is running, got %d", rec.Code)
	}

	select {
	case in := <-inbounds:
		if in.Command != "task" || in.Args != "deploy" || in.From.UserID != "7" ||
			in.Chat.ChatID != "group:42" || in.From.Platform != "onebot" {
			t.Fatalf("unexpected inbound: %+v", in)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OneBot inbound")
	}

	if got := post(event, false); got.Code != http.StatusUnauthorized {
		t.Fatalf("expected unsigned report rejected, got %d", got.Code)
	}
	if got := post([]byte(`{"post_type":"meta_event","meta_event_type":"heartbeat"}`), true); got.Code != http.StatusNoContent {
		t.Fatalf("expected heartbeat ignored, got %d", got.Code)
	}
	select {
	case in := <-inbounds:
		t.Fatalf("heartbeat must not become an inbound: %+v", in)
	case <-time.After(50 * time.Millisecond):
	}
}

func oneBotSign(secret string, body []byte) string {
	mac := hmac.New(sha1.New, []byte(secret))
	mac.Write(body)
	return "sha1=" + hex.EncodeToString(mac.Sum(nil))
}
