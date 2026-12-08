package scheduler

import (
	"context"
	"testing"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

func TestSubmitRejectsUnsupportedReplyFormat(t *testing.T) {
	store := NewPostgres(nil, nil, fakes.NewDirectory(), Config{})
	_, err := store.Submit(context.Background(), c.SubmitRequest{
		Project: c.NewProjectID(), Prompt: "hello", ReplyFormat: "unsupported",
	})
	if !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("unsupported reply format: got %v, want invalid_argument", err)
	}
}

func TestSubmitRejectsReplyFormatForDelegatedTask(t *testing.T) {
	store := NewPostgres(nil, nil, fakes.NewDirectory(), Config{})
	_, err := store.Submit(context.Background(), c.SubmitRequest{
		Project: c.NewProjectID(), Prompt: "hello", ParentID: c.NewTaskID(),
		ReplyFormat: c.ReplyTelegramCard,
	})
	if !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("delegated reply format: got %v, want invalid_argument", err)
	}
}

func TestValidReplyFormat(t *testing.T) {
	for _, format := range []string{"", c.ReplyTelegramCard, c.ReplyRich} {
		if !c.ValidReplyFormat(format) {
			t.Fatalf("format %q rejected", format)
		}
	}
	for _, format := range []string{"unsupported", "rich", "RICH_V1"} {
		if c.ValidReplyFormat(format) {
			t.Fatalf("format %q accepted", format)
		}
	}
}

// A rich task must reach the machine with its format intact; the daemon keys
// the whole streaming path off ReplyFormat.
func TestSubmitAcceptsRichReplyFormat(t *testing.T) {
	ctx := context.Background()
	dir := fakes.NewDirectory()
	user, err := dir.CreateUser(ctx, "rich-user", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	tasks := fakes.NewTasks(fakes.NewClock(), dir)
	task, err := tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy: user.ID, Project: c.NewProjectID(), Prompt: "hello", ReplyFormat: c.ReplyRich,
	})
	if err != nil {
		t.Fatalf("rich submit: %v", err)
	}
	if task.ReplyFormat != c.ReplyRich {
		t.Fatalf("reply format = %q, want %q", task.ReplyFormat, c.ReplyRich)
	}
}
