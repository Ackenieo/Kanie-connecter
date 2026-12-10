package imgw_test

import (
	"context"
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

func TestMatrixAdapter(t *testing.T) {
	const token = "matrix-secret-token"
	var mu sync.Mutex
	var sent []map[string]any
	var sendPaths []string
	var polls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer "+token {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.URL.Path == "/_matrix/client/v3/account/whoami":
			_ = json.NewEncoder(w).Encode(map[string]string{"user_id": "@bot:mx"})
		case r.URL.Path == "/_matrix/client/v3/sync":
			if r.URL.Query().Get("since") == "" {
				_ = json.NewEncoder(w).Encode(map[string]any{"next_batch": "s1"})
				return
			}
			if polls.Add(1) > 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{"next_batch": "s2"})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"next_batch": "s2",
				"rooms": map[string]any{"join": map[string]any{
					"!room:mx": map[string]any{"timeline": map[string]any{"events": []any{
						map[string]any{
							"type": "m.room.message", "event_id": "$own", "sender": "@bot:mx",
							"origin_server_ts": 1700000000000,
							"content":          map[string]any{"msgtype": "m.text", "body": "/task self"},
						},
						map[string]any{
							"type": "m.room.message", "event_id": "$t1", "sender": "@alice:mx",
							"origin_server_ts": 1700000001000,
							"content":          map[string]any{"msgtype": "m.text", "body": "/task deploy"},
						},
						map[string]any{
							"type": "m.room.message", "event_id": "$img", "sender": "@alice:mx",
							"origin_server_ts": 1700000002000,
							"content": map[string]any{
								"msgtype": "m.image", "body": "cat.png",
								"info": map[string]any{"mimetype": "image/png", "size": 2048, "w": 100, "h": 50},
							},
						},
						map[string]any{
							"type": "m.room.message", "event_id": "$edit", "sender": "@alice:mx",
							"origin_server_ts": 1700000003000,
							"content": map[string]any{
								"msgtype": "m.text", "body": "* edited",
								"m.relates_to": map[string]any{"rel_type": "m.replace", "event_id": "$t1"},
							},
						},
						map[string]any{
							"type": "m.room.encrypted", "event_id": "$enc", "sender": "@alice:mx",
							"content": map[string]any{},
						},
					}}},
				}},
			})
		case strings.HasPrefix(r.URL.Path, "/_matrix/client/v3/rooms/"):
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			sent = append(sent, body)
			sendPaths = append(sendPaths, r.URL.Path)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]string{"event_id": "$sent1"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	im := imgw.NewMatrix(srv.URL, token, "", srv.Client())
	ctx := context.Background()
	chat := c.IMChat{Platform: "matrix", ChatID: "!room:mx"}

	ref, err := im.Send(ctx, chat, "hello")
	if err != nil || ref.MessageID != "$sent1" {
		t.Fatalf("Send failed: ref=%+v err=%v", ref, err)
	}
	if err := im.Edit(ctx, ref, "updated"); err != nil {
		t.Fatalf("Edit failed: %v", err)
	}
	confirm := c.NewConfirmID()
	if _, err := im.AskConfirm(ctx, c.ConfirmPrompt{Confirm: confirm, Chat: chat, Text: "Promote?"}); err != nil {
		t.Fatalf("AskConfirm failed: %v", err)
	}

	mu.Lock()
	first, second, third := sent[0], sent[1], sent[2]
	paths := append([]string(nil), sendPaths...)
	mu.Unlock()
	if first["msgtype"] != "m.text" || first["body"] != "hello" {
		t.Fatalf("unexpected first send: %+v", first)
	}
	related, _ := second["m.relates_to"].(map[string]any)
	replacement, _ := second["m.new_content"].(map[string]any)
	if related["rel_type"] != "m.replace" || related["event_id"] != "$sent1" || replacement["body"] != "updated" {
		t.Fatalf("unexpected edit payload: %+v", second)
	}
	if body, _ := third["body"].(string); !strings.Contains(body, "approve "+string(confirm)) {
		t.Fatalf("AskConfirm must explain text approval, got %q", body)
	}
	if len(paths) != 3 || !strings.Contains(paths[0], "/rooms/!room:mx/send/m.room.message/") {
		t.Fatalf("unexpected send paths: %v", paths)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var inbounds []c.IMInbound
	gotTwo := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- im.Run(runCtx, func(_ context.Context, in c.IMInbound) {
			inbounds = append(inbounds, in)
			if len(inbounds) == 2 {
				close(gotTwo)
				cancel()
			}
		})
	}()
	select {
	case <-gotTwo:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Matrix sync events")
	}
	if err := <-done; err != nil {
		t.Fatalf("Run returned error: %v", err)
	}

	if len(inbounds) != 2 {
		t.Fatalf("expected own/edited/encrypted events to be skipped, got %+v", inbounds)
	}
	if inbounds[0].Command != "task" || inbounds[0].Args != "deploy" ||
		inbounds[0].From.UserID != "@alice:mx" || inbounds[0].Chat.ChatID != "!room:mx" {
		t.Fatalf("unexpected text inbound: %+v", inbounds[0])
	}
	if inbounds[1].Command != "media message" || !strings.Contains(inbounds[1].Args, "图片 100×50") {
		t.Fatalf("unexpected media inbound: %+v", inbounds[1])
	}
}

func TestMatrixRejectsBadToken(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"errcode":"M_UNKNOWN_TOKEN","error":"bad token"}`))
	}))
	defer srv.Close()

	im := imgw.NewMatrix(srv.URL, "leak-me-not", "", srv.Client())
	_, err := im.Send(context.Background(), c.IMChat{Platform: "matrix", ChatID: "!room:mx"}, "hi")
	if !c.IsCode(err, c.CodeUnauthenticated) || strings.Contains(err.Error(), "leak-me-not") {
		t.Fatalf("expected sanitized unauthenticated error, got %v", err)
	}
}
