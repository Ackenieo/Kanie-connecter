package scheduler_test

import (
	"context"
	"testing"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func TestPostgresTelegramCardResult(t *testing.T) {
	ctx := context.Background()
	tasks, dir, _ := newTestEnv(t, 10)
	user, err := dir.CreateUser(ctx, "chat-user", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	machine, _, err := dir.RegisterMachine(ctx, "chat-machine", user.ID)
	if err != nil {
		t.Fatal(err)
	}
	project := c.NewProjectID()

	for _, tc := range []struct {
		name       string
		format     string
		state      c.TaskState
		cardTitle  string
		wantStored bool
	}{
		{name: "chat success keeps card", format: c.ReplyTelegramCard, state: c.TaskSucceeded, cardTitle: "Done", wantStored: true},
		{name: "plain task drops card", state: c.TaskSucceeded, cardTitle: "Done"},
		{name: "invalid card keeps its summary", format: c.ReplyTelegramCard, state: c.TaskSucceeded, cardTitle: " "},
		{name: "failed task drops card", format: c.ReplyTelegramCard, state: c.TaskFailed, cardTitle: "Done"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, err := tasks.Submit(ctx, c.SubmitRequest{
				CreatedBy: user.ID, Project: project, Prompt: "hello", ReplyFormat: tc.format,
			})
			if err != nil {
				t.Fatal(err)
			}
			claimed, err := tasks.Claim(ctx, machine.ID, task.ID)
			if err != nil {
				t.Fatal(err)
			}
			if claimed.ReplyFormat != tc.format {
				t.Fatalf("claimed reply format: got %q, want %q", claimed.ReplyFormat, tc.format)
			}
			epoch := claimed.Lease.Epoch
			if err := tasks.Start(ctx, machine.ID, task.ID, epoch); err != nil {
				t.Fatal(err)
			}
			result := &c.TaskResult{
				Summary: "Plain reply", TelegramCard: &c.TelegramCard{Title: tc.cardTitle},
			}
			if err := tasks.Transition(ctx, machine.ID, task.ID, epoch, tc.state, result); err != nil {
				t.Fatal(err)
			}
			got, err := tasks.Get(ctx, task.ID)
			if err != nil {
				t.Fatal(err)
			}
			if got.Result == nil || got.Result.Summary != "Plain reply" {
				t.Fatalf("plain summary not available: %+v", got.Result)
			}
			card := got.Result.TelegramCard
			if tc.wantStored {
				if card == nil || card.Title != "Done" {
					t.Fatalf("card not preserved: %+v", card)
				}
			} else if card != nil {
				t.Fatalf("unexpected stored card: %+v", card)
			}
		})
	}
}
