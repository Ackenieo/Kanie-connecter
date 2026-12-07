package imgw_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Ackenieo/ssrconnecter/cloud/imgw"
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

type pickerButton struct {
	Text string `json:"text"`
	Data string `json:"callback_data"`
}

func TestTelegramTaskMachinePicker(t *testing.T) {
	for _, tc := range []struct {
		name, button    string
		revoke, expires bool
	}{
		{name: "selected", button: "GPU 主机"},
		{name: "automatic", button: "自动分配"},
		{name: "revoked", button: "GPU 主机", revoke: true},
		{name: "expired", button: "GPU 主机", expires: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			clk := fakes.NewClock()
			dir := fakes.NewDirectory()
			tasks := fakes.NewTasks(clk, dir)
			alice, err := dir.CreateUser(ctx, "alice", c.RoleMember)
			if err != nil {
				t.Fatal(err)
			}
			bob, err := dir.CreateUser(ctx, "bob", c.RoleMember)
			if err != nil {
				t.Fatal(err)
			}
			bindPickerUser(t, ctx, dir, alice.ID, "10")
			bindPickerUser(t, ctx, dir, bob.ID, "20")
			gpu, _, err := dir.RegisterMachine(ctx, "GPU 主机", alice.ID)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := dir.RegisterMachine(ctx, "Bob 的机器", bob.ID); err != nil {
				t.Fatal(err)
			}

			finished := make(chan struct{})
			bot := newPickerBot(tc.button, func() {
				if tc.revoke {
					if err := dir.RevokeMachine(ctx, gpu.ID); err != nil {
						t.Error(err)
					}
				}
				if tc.expires {
					clk.Advance(6 * time.Minute)
				}
			}, finished)
			srv := httptest.NewServer(bot)
			defer srv.Close()
			proj := c.NewProjectID()
			gw := imgw.NewGateway(imgw.Config{DefaultProject: proj}, imgw.Deps{
				Dir: dir, Tasks: tasks, Clock: clk, IM: imgw.NewTelegram("test", srv.URL, srv.Client()),
			})
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- gw.Run(ctx) }()
			select {
			case <-finished:
				cancel()
			case <-ctx.Done():
				t.Error("Telegram bot did not finish processing updates")
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if len(bot.buttons) != 2 || bot.buttons["GPU 主机"] == "" || bot.buttons["自动分配"] == "" {
				t.Fatalf("expected only eligible machine and automatic option, got %v", bot.buttons)
			}
			if n := len(bot.buttons["GPU 主机"]); n > 64 {
				t.Fatalf("Telegram callback is %d bytes", n)
			}

			got, err := tasks.ListByUser(context.Background(), alice.ID, true)
			if err != nil {
				t.Fatal(err)
			}
			if tc.revoke || tc.expires {
				if len(got) != 0 {
					t.Fatalf("stale selection submitted a task: %+v", got)
				}
				return
			}
			want := gpu.ID
			if tc.button == "自动分配" {
				want = ""
			}
			if len(got) != 1 || got[0].TargetMachine != want || got[0].Prompt != "run tests" || got[0].Project != proj {
				t.Fatalf("unexpected submitted tasks: %+v", got)
			}
			bobTasks, err := tasks.ListByUser(context.Background(), bob.ID, true)
			if err != nil || len(bobTasks) != 0 {
				t.Fatalf("another group member submitted a task: %+v, %v", bobTasks, err)
			}
		})
	}
}

func bindPickerUser(t *testing.T, ctx context.Context, dir *fakes.Directory, user c.UserID, telegramID string) {
	t.Helper()
	code, err := dir.CreateBindCode(ctx, user)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dir.BindIM(ctx, code, c.IMIdentity{Platform: "telegram", UserID: telegramID}); err != nil {
		t.Fatal(err)
	}
}

type pickerBot struct {
	buttons     map[string]string
	selected    string
	beforeClick func()
	finished    chan struct{}
	nextMessage int
}

func newPickerBot(selected string, beforeClick func(), finished chan struct{}) *pickerBot {
	return &pickerBot{buttons: make(map[string]string), selected: selected, beforeClick: beforeClick, finished: finished}
}

func (b *pickerBot) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var result any = true
	switch r.URL.Path {
	case "/bottest/sendMessage", "/bottest/editMessageText":
		var body struct {
			ReplyMarkup struct {
				Buttons [][]pickerButton `json:"inline_keyboard"`
			} `json:"reply_markup"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for _, row := range body.ReplyMarkup.Buttons {
			for _, btn := range row {
				b.buttons[btn.Text] = btn.Data
			}
		}
		b.nextMessage++
		result = map[string]any{"message_id": 41 + b.nextMessage}
	case "/bottest/getUpdates":
		var body struct{ Offset int }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		result = b.updates(r.Context(), body.Offset)
	case "/bottest/answerCallbackQuery":
	default:
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": result})
}

func (b *pickerBot) updates(ctx context.Context, offset int) []any {
	switch offset {
	case 0:
		return []any{map[string]any{
			"update_id": 1,
			"message": map[string]any{"message_id": 70, "from": map[string]int{"id": 10},
				"chat": map[string]int{"id": -99}, "text": "/task run tests"},
		}}
	case 2:
		b.beforeClick()
		data := b.buttons[b.selected]
		return []any{pickerClick(2, 20, -99, data), pickerClick(3, 10, -88, data),
			pickerClick(4, 10, -99, data), pickerClick(5, 10, -99, data)}
	default:
		close(b.finished)
		<-ctx.Done()
		return nil
	}
}

func pickerClick(update, user, chat int, data string) map[string]any {
	return map[string]any{"update_id": update, "callback_query": map[string]any{
		"from": map[string]int{"id": user}, "id": "test-callback", "data": data,
		"message": map[string]any{"message_id": 42, "chat": map[string]int{"id": chat}},
	}}
}
