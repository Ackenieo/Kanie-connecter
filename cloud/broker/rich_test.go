package broker_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func richJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// waitForRich polls the hook because the broker forwards progress off the
// session reader goroutine.
func waitForRich(t *testing.T, p *richProgress) error {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		p.mu.Lock()
		n := len(p.rich)
		p.mu.Unlock()
		if n > 0 {
			return nil
		}
		time.Sleep(5 * time.Millisecond)
	}
	return context.DeadlineExceeded
}

// richProgress records what the broker forwarded so the test can prove the
// structured payload survives instead of being flattened into a status line.
type richProgress struct {
	mu   sync.Mutex
	rich []c.RichMessage
	text []string
}

func (p *richProgress) collectText(_ context.Context, _ c.TaskID, text string) {
	p.mu.Lock()
	p.text = append(p.text, text)
	p.mu.Unlock()
}

func (p *richProgress) collectRich(_ context.Context, _ c.TaskID, msg c.RichMessage) {
	p.mu.Lock()
	p.rich = append(p.rich, msg)
	p.mu.Unlock()
}

func TestTaskEventRichReachesProgressHook(t *testing.T) {
	env := newTestEnv(t)
	progress := &richProgress{}
	env.router.SetOnTaskProgress(progress.collectText)
	env.router.SetOnTaskRichProgress(progress.collectRich)

	ctx := context.Background()
	user, _ := env.dir.CreateUser(ctx, "owner", c.RoleMember)
	task, err := env.tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: user.ID, Project: c.NewProjectID(), Prompt: "build",
	})
	if err != nil {
		t.Fatal(err)
	}
	machine, token, err := env.dir.RegisterMachine(ctx, "host", user.ID)
	if err != nil {
		t.Fatal(err)
	}
	conn, _ := dialMachine(t, env.httpSrv.URL, token, c.Hello{Machine: machine.ID, Capabilities: []string{"os:linux"}})
	writeEnv(t, conn, c.MsgTaskClaim, c.TaskClaim{Task: task.ID})
	var claimed c.TaskClaimed
	_ = readEnv(t, conn).Decode(&claimed)
	epoch := claimed.Lease.Epoch
	writeEnv(t, conn, c.MsgTaskStart, c.TaskStart{Task: task.ID, Epoch: epoch})

	msg := c.RichMessage{
		Title:   "build finished",
		Text:    "build finished",
		Tone:    c.ToneSuccess,
		Sticker: c.StickerSuccess,
		Blocks:  []c.RichBlock{{Kind: c.RichBlockText, Text: "3 files updated"}},
	}
	writeEnv(t, conn, c.MsgTaskEvent, c.TaskEvent{
		Task: task.ID, Epoch: epoch, Seq: 1, Kind: c.EventRich,
		At: env.clk.Now(), Data: richJSON(t, msg),
	})
	if err := waitForRich(t, progress); err != nil {
		t.Fatal(err)
	}

	progress.mu.Lock()
	defer progress.mu.Unlock()
	if len(progress.rich) != 1 {
		t.Fatalf("rich hook got %d messages", len(progress.rich))
	}
	got := progress.rich[0]
	if got.Title != msg.Title || got.Sticker != c.StickerSuccess || len(got.Blocks) != 1 {
		t.Fatalf("rich payload lost structure: %+v", got)
	}
	for _, text := range progress.text {
		if text == msg.Title {
			t.Fatalf("rich event was flattened into plain text: %q", text)
		}
	}
}

func TestTaskEventRichRejectsInvalidPayload(t *testing.T) {
	env := newTestEnv(t)
	progress := &richProgress{}
	env.router.SetOnTaskRichProgress(progress.collectRich)

	ctx := context.Background()
	user, _ := env.dir.CreateUser(ctx, "owner", c.RoleMember)
	task, _ := env.tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: user.ID, Project: c.NewProjectID(), Prompt: "build",
	})
	machine, token, _ := env.dir.RegisterMachine(ctx, "host", user.ID)
	conn, _ := dialMachine(t, env.httpSrv.URL, token, c.Hello{Machine: machine.ID})
	writeEnv(t, conn, c.MsgTaskClaim, c.TaskClaim{Task: task.ID})
	var claimed c.TaskClaimed
	_ = readEnv(t, conn).Decode(&claimed)
	epoch := claimed.Lease.Epoch
	writeEnv(t, conn, c.MsgTaskStart, c.TaskStart{Task: task.ID, Epoch: epoch})

	writeEnv(t, conn, c.MsgTaskEvent, c.TaskEvent{
		Task: task.ID, Epoch: epoch, Seq: 1, Kind: c.EventRich,
		At: env.clk.Now(), Data: []byte(`{"title":"","sticker":"doge"}`),
	})
	if got := readEnv(t, conn); got.Type != c.MsgError {
		t.Fatalf("expected error reply for invalid rich payload, got %s", got.Type)
	}
	progress.mu.Lock()
	defer progress.mu.Unlock()
	if len(progress.rich) != 0 {
		t.Fatalf("invalid rich message forwarded: %+v", progress.rich)
	}
}
