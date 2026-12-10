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
