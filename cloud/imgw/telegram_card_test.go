package imgw

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

func TestTelegramChatCardFinalEdit(t *testing.T) {
	ctx := context.Background()
	who := c.IMIdentity{Platform: "telegram", UserID: "1"}
	chat := c.IMChat{Platform: "telegram", ChatID: "2"}
	dir := fakes.NewDirectory()
	clock := fakes.NewClock()
	tasks := fakes.NewTasks(clock, dir)
	user, err := dir.CreateUser(ctx, "owner", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	code, err := dir.CreateBindCode(ctx, user.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dir.BindIM(ctx, code, who); err != nil {
		t.Fatal(err)
	}
	machine, _, err := dir.RegisterMachine(ctx, "host", user.ID)
	if err != nil {
		t.Fatal(err)
	}

	edits := make(chan map[string]json.RawMessage, 5)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
			http.Error(w, "bad request", 400)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/editMessageText") {
			edits <- payload
		}
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":42}}`))
	}))
	defer srv.Close()
	g := NewGateway(Config{DefaultProject: c.NewProjectID()}, Deps{
		Dir: dir, Tasks: tasks, Clock: clock, IM: NewTelegram("test", srv.URL, srv.Client()),
	})
	g.handleInbound(ctx, c.IMInbound{From: who, Chat: chat, Command: "chat", Args: "show the build"})
	for id := range g.taskDrafts {
		g.handleInbound(ctx, c.IMInbound{From: who, Chat: chat, Command: taskPickerCommand, Args: id + ":auto"})
	}
	list, err := tasks.ListByUser(ctx, user.ID, true)
	if err != nil || len(list) != 1 || list[0].ReplyFormat != c.ReplyTelegramCard {
		t.Fatalf("chat reply format did not survive the picker: %+v, %v", list, err)
	}
	task := list[0]
	claimed, err := tasks.Claim(ctx, machine.ID, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	epoch := claimed.Lease.Epoch
	if err := tasks.Start(ctx, machine.ID, task.ID, epoch); err != nil {
		t.Fatal(err)
	}
	if err := tasks.Transition(ctx, machine.ID, task.ID, epoch, c.TaskSucceeded, &c.TaskResult{
		Summary: "complete",
		TelegramCard: &c.TelegramCard{
			Title: "🚀发布", Fields: []c.TelegramField{{Label: "状态", Value: "通过"}},
			Checklist: []c.TelegramChecklistItem{{Text: "构建", Done: true}}, Details: "详情🚀",
		},
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-edits: // Initial edit replacing the picker.
	default:
		t.Fatal("picker message was not edited after dispatch")
	}
	g.refreshSubmittedTasks(ctx)
	if err := g.NotifyTaskProgress(ctx, task.ID, "late progress"); err != nil {
		t.Fatal(err)
	}
	if len(edits) != 0 {
		t.Fatal("final reply bypassed progress debounce")
	}
	clock.Advance(ProgressDebounce + time.Millisecond)
	if err := g.FlushProgress(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case edit := <-edits:
		var text string
		_ = json.Unmarshal(edit["text"], &text)
		if !strings.Contains(text, "状态: 通过") || !strings.Contains(text, "☑ 构建") || !strings.Contains(text, "详情🚀") {
			t.Fatalf("expected recognizable card content, got %q", text)
		}
		var entities []struct {
			Type           string
			Offset, Length int
		}
		if err := json.Unmarshal(edit["entities"], &entities); err != nil || len(entities) != 3 {
			t.Fatalf("missing entities: %s, %v", edit["entities"], err)
		}
		if entities[0].Type != "bold" || entities[0].Offset != 0 || entities[0].Length != 4 {
			t.Fatalf("title length must use UTF-16 units: %+v", entities[0])
		}
		if detail := entities[2]; detail.Type != "expandable_blockquote" || detail.Offset != 18 || detail.Length != 4 {
			t.Fatalf("wrong expandable details span: %+v", detail)
		}
	default:
		t.Fatal("final card did not go through the Telegram edit")
	}
}

func TestTelegramCardFallsBackAfterEntityRejection(t *testing.T) {
	requests := make(chan map[string]json.RawMessage, 2)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
		}
		requests <- body
		if body["entities"] != nil {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"ok":false,"error_code":400,"description":"unsupported entity"}`))
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	g := NewGateway(Config{}, Deps{IM: NewTelegram("test", srv.URL, srv.Client())})
	ref := c.IMMessageRef{Chat: c.IMChat{Platform: "telegram", ChatID: "2"}, MessageID: "42"}
	message := g.taskProgressMessage(c.Task{
		State: c.TaskSucceeded, ReplyFormat: c.ReplyTelegramCard,
		Result: &c.TaskResult{Summary: "complete", TelegramCard: &c.TelegramCard{Title: "Card"}},
	})
	if err := g.editProgress(context.Background(), c.NewTaskID(), ref, message); err != nil {
		t.Fatal(err)
	}
	if len(requests) != 2 {
		t.Fatalf("expected rich edit and plain fallback, got %d requests", len(requests))
	}
	rich, fallback := <-requests, <-requests
	if rich["entities"] == nil || fallback["entities"] != nil || !strings.Contains(string(fallback["text"]), "summary=complete") {
		t.Fatalf("unexpected rich or fallback edit: %v, %v", rich, fallback)
	}
}
