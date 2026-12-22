package main

import (
	"context"
	"fmt"
	"testing"

	"github.com/machine-mesh/mesh/cloud/scheduler"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func TestUserQuotaDefaultsUnlimitedAndRespectsPositiveLimit(t *testing.T) {
	ctx := context.Background()
	app, err := buildMeshApp(ctx, appConfig{
		ReposRoot:   t.TempDir(),
		InMemory:    true,
		MaxGitPacks: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer app.close()

	u, err := app.dir.CreateUser(ctx, "alice", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	proj := c.NewProjectID()
	for i := range c.DefaultUserQuota + 2 {
		if _, err := app.tasks.Submit(ctx, c.SubmitRequest{
			CreatedBy: u.ID,
			Project:   proj,
			Prompt:    fmt.Sprintf("task-%d", i+1),
		}); err != nil {
			t.Fatalf("default meshd unlimited quota rejected task %d: %v", i+1, err)
		}
	}

	clk := fakes.NewClock()
	dir := fakes.NewDirectory()
	alice, err := dir.CreateUser(ctx, "alice", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	limited := scheduler.NewInMemory(clk, dir, 2)
	for i := range 2 {
		if _, err := limited.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: fmt.Sprintf("l-%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := limited.Submit(ctx, c.SubmitRequest{CreatedBy: alice.ID, Project: proj, Prompt: "l-overflow"}); !c.IsCode(err, c.CodeQuotaExceeded) {
		t.Fatalf("expected quota_exceeded when UserQuota=2, got %v", err)
	}
}
