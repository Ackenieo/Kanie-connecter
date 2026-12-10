package imgw_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Ackenieo/ssrconnecter/cloud/imgw"
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

// platformFake is an in-memory adapter that names its platform for MultiIM.
type platformFake struct {
	*fakes.IM
	platform string
}

func (p *platformFake) Platform() string { return p.platform }

// webhookFake records the raw body routed to it through MultiIM's HTTP entry.
type webhookFake struct {
	*platformFake
	hits chan string
}

func newWebhookFake(platform string) *webhookFake {
	return &webhookFake{
		platformFake: &platformFake{IM: fakes.NewIM(), platform: platform},
		hits:         make(chan string, 4),
	}
}

func (w *webhookFake) ServeWebhook(rw http.ResponseWriter, r *http.Request) {
	raw, _ := io.ReadAll(r.Body)
	w.hits <- string(raw)
	rw.WriteHeader(http.StatusNoContent)
}

func TestMultiIMRoutingAndFallback(t *testing.T) {
	alpha := &platformFake{IM: fakes.NewIM(), platform: "alpha"}
	beta := &platformFake{IM: fakes.NewIM(), platform: "beta"}
	multi := imgw.NewMultiIM(alpha, beta)
	ctx := context.Background()

	if got := multi.Platforms(); len(got) != 2 || got[0] != "alpha" || got[1] != "beta" {
		t.Fatalf("unexpected platform order: %v", got)
	}
	if err := multi.Add(&platformFake{IM: fakes.NewIM(), platform: "alpha"}); !c.IsCode(err, c.CodeConflict) {
		t.Fatalf("expected duplicate platform conflict, got %v", err)
	}

	chat := c.IMChat{Platform: "beta", ChatID: "room"}
	ref, err := multi.Send(ctx, chat, "hello")
	if err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if got := beta.Messages(); len(got) != 1 || got[0].Text != "hello" {
		t.Fatalf("beta adapter did not receive message: %+v", got)
	}
	if got := alpha.Messages(); len(got) != 0 {
		t.Fatalf("alpha adapter received a beta message: %+v", got)
	}

	if err := multi.Edit(ctx, ref, "updated"); err != nil {
		t.Fatalf("Edit failed: %v", err)
	}
	if got := beta.Messages(); len(got) != 1 || got[0].Text != "updated" || got[0].Edits != 1 {
		t.Fatalf("beta adapter did not receive edit: %+v", got)
	}

	confirm := c.NewConfirmID()
	if _, err := multi.AskConfirm(ctx, c.ConfirmPrompt{Confirm: confirm, Chat: chat, Text: "ok?"}); err != nil {
		t.Fatalf("AskConfirm failed: %v", err)
	}
	if got := beta.Messages(); len(got) != 2 || got[1].Confirm != confirm {
		t.Fatalf("beta adapter did not receive confirm: %+v", got)
	}

	// An empty platform falls back to the first registered adapter.
	if _, err := multi.Send(ctx, c.IMChat{ChatID: "unknown"}, "fallback"); err != nil {
		t.Fatalf("fallback Send failed: %v", err)
	}
	if got := alpha.Messages(); len(got) != 1 || got[0].Text != "fallback" {
		t.Fatalf("expected fallback on alpha adapter: %+v", got)
	}

	if _, err := multi.Send(ctx, c.IMChat{Platform: "gamma", ChatID: "x"}, "nope"); !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("expected unknown platform error, got %v", err)
	}
}

func TestMultiIMRunsEveryAdapter(t *testing.T) {
	alpha := &platformFake{IM: fakes.NewIM(), platform: "alpha"}
	beta := &platformFake{IM: fakes.NewIM(), platform: "beta"}
	multi := imgw.NewMultiIM(alpha, beta)

	runCtx, cancel := context.WithCancel(context.Background())
	inbound := make(chan c.IMInbound, 4)
	done := make(chan error, 1)
	go func() {
		done <- multi.Run(runCtx, func(_ context.Context, in c.IMInbound) { inbound <- in })
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		alpha.SimulateInbound(runCtx, c.IMInbound{From: c.IMIdentity{Platform: "alpha", UserID: "1"}, Chat: c.IMChat{Platform: "alpha", ChatID: "c"}})
		select {
		case in := <-inbound:
			if in.From.Platform != "alpha" {
				t.Fatalf("unexpected inbound: %+v", in)
			}
		case <-time.After(5 * time.Millisecond):
			continue
		}
		break
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run returned error: %v", err)
	}
}

func TestMultiIMWebhookHandlerRouting(t *testing.T) {
	hook := newWebhookFake("webby")
	multi := imgw.NewMultiIM(hook, &platformFake{IM: fakes.NewIM(), platform: "poller"})
	if !multi.HasWebhooks() {
		t.Fatal("expected webhook-capable adapter")
	}

	handler := multi.WebhookHandler()
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/im/webhook/webby", strings.NewReader(`{"hello":1}`)))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("expected 204, got %d", rec.Code)
	}
	if body := <-hook.hits; body != `{"hello":1}` {
		t.Fatalf("unexpected routed body: %q", body)
	}

	for _, tc := range []struct {
		name, path, method string
		code               int
	}{
		{name: "unknown platform", path: "/im/webhook/missing", method: http.MethodPost, code: http.StatusNotFound},
		{name: "polling adapter", path: "/im/webhook/poller", method: http.MethodPost, code: http.StatusNotImplemented},
		{name: "wrong method", path: "/im/webhook/webby", method: http.MethodGet, code: http.StatusMethodNotAllowed},
		{name: "no platform", path: "/im/webhook/", method: http.MethodPost, code: http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
			if rec.Code != tc.code {
				t.Fatalf("expected %d, got %d", tc.code, rec.Code)
			}
		})
	}
}

func TestGatewayTextConfirmFallback(t *testing.T) {
	env := newTestEnv(c.NewProjectID())
	ctx := startGateway(t, env.gw)

	alice, _ := env.dir.CreateUser(ctx, "alice", c.RoleMember)
	aliceIM := c.IMIdentity{Platform: "matrix", UserID: "@alice:mx"}
	aliceChat := c.IMChat{Platform: "matrix", ChatID: "!room:mx"}
	bindThroughGateway(t, ctx, env, alice, aliceIM, aliceChat)

	machine, _, err := env.dir.RegisterMachine(ctx, "alice-box", alice.ID)
	if err != nil {
		t.Fatal(err)
	}
	task := c.Task{
		ID: c.NewTaskID(), CreatedBy: alice.ID, Project: c.NewProjectID(),
		HeadChangeset: c.ChangesetFromHash("cafe1234"),
	}
	confirm := c.NewConfirmID()
	results := make(chan c.ConfirmResult, 1)
	go func() {
		res, err := env.gw.RequestConfirm(ctx, c.ConfirmRequest{
			Confirm: confirm, Task: task.ID, Epoch: 1, Tool: c.ToolPromote, Summary: "promote",
		}, task, machine)
		if err != nil {
			t.Errorf("RequestConfirm failed: %v", err)
		}
		results <- res
	}()
	<-env.im.asked

	env.im.SimulateInbound(ctx, c.IMInbound{
		From: aliceIM, Chat: aliceChat, Command: "approve", Args: string(confirm),
	})

	select {
	case res := <-results:
		if !res.Approved || res.By != alice.ID || res.Grant == "" {
			t.Fatalf("expected approved grant, got %+v", res)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("text approve did not resolve the confirmation")
	}
}

func TestGatewayAutoAssignsWhenPickerUnsupported(t *testing.T) {
	clk := fakes.NewClock()
	dir := fakes.NewDirectory()
	tasks := fakes.NewTasks(clk, dir)
	fake := fakes.NewIM()
	multi := imgw.NewMultiIM(&platformFake{IM: fake, platform: "onebot"})
	proj := c.NewProjectID()
	gw := imgw.NewGateway(imgw.Config{DefaultProject: proj}, imgw.Deps{
		IM: multi, Dir: dir, Tasks: tasks, Clock: clk,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = gw.Run(ctx) }()

	alice, err := dir.CreateUser(ctx, "alice", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	code, err := dir.CreateBindCode(ctx, alice.ID)
	if err != nil {
		t.Fatal(err)
	}
	who := c.IMIdentity{Platform: "onebot", UserID: "42"}
	chat := c.IMChat{Platform: "onebot", ChatID: "group:7"}
	if _, err := dir.BindIM(ctx, code, who); err != nil {
		t.Fatal(err)
	}

	// Wait until the adapter's receive loop published the inbound handler.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		fake.SimulateInbound(ctx, c.IMInbound{From: who, Chat: chat, Command: "start"})
		if len(fake.Messages()) > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if len(fake.Messages()) == 0 {
		t.Fatal("gateway did not attach the MultiIM handler")
	}

	fake.SimulateInbound(ctx, c.IMInbound{From: who, Chat: chat, Command: "task", Args: "run tests"})
	listed, err := tasks.ListByUser(ctx, alice.ID, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 || listed[0].Prompt != "run tests" || listed[0].TargetMachine != "" {
		t.Fatalf("expected auto-assigned task, got %+v", listed)
	}
}
