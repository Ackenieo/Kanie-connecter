package memory_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cloud/memory"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func TestSnippetStoreTTLCapLRUAndIsolation(t *testing.T) {
	ctx := context.Background()
	clk := fakes.NewClock()
	store := memory.NewInMemorySnippets(clk)

	alice := c.NewUserID()
	bob := c.NewUserID()

	// 1. Reject TTL > 20 minutes cleanly.
	_, err := store.Put(ctx, c.SnippetPutRequest{
		UserID:  alice,
		Label:   "too-long",
		Content: "hello",
		TTL:     21 * time.Minute,
	})
	if !c.IsCode(err, c.CodeInvalidArgument) {
		t.Fatalf("expected CodeInvalidArgument for 21m TTL, got %v", err)
	}

	// 2. Default TTL is 20m; reads do NOT extend absolute ExpiresAt.
	snp, err := store.Put(ctx, c.SnippetPutRequest{
		UserID:  alice,
		Label:   "arch-brief",
		Title:   "Architecture",
		Content: "step 1 -> step 2",
		Tags:    []string{"arch"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !snp.ExpiresAt.Equal(clk.Now().UTC().Add(20 * time.Minute)) {
		t.Fatalf("unexpected default ExpiresAt: %v", snp.ExpiresAt)
	}

	// Per-user isolation: bob must not see alice's snippet.
	if _, err := store.Get(ctx, bob, "arch-brief"); !c.IsCode(err, c.CodeNotFound) {
		t.Fatalf("expected CodeNotFound for cross-user read, got %v", err)
	}

	// Advance 15m, read refreshes HitCount + LastAccessedAt, NOT ExpiresAt.
	clk.Advance(15 * time.Minute)
	got, err := store.Get(ctx, alice, "arch-brief")
	if err != nil {
		t.Fatal(err)
	}
	if got.HitCount != 1 || !got.ExpiresAt.Equal(snp.ExpiresAt) {
		t.Fatalf("read altered ExpiresAt or missed HitCount: %+v", got)
	}

	// Advance another 5m (20m total since put): must expire!
	clk.Advance(5 * time.Minute)
	if _, err := store.Get(ctx, alice, "arch-brief"); !c.IsCode(err, c.CodeNotFound) {
		t.Fatalf("expected hard 20m expiry, got %v", err)
	}
	removed, err := store.SweepExpired(ctx)
	if err != nil || removed != 1 {
		t.Fatalf("expected SweepExpired removed=1, got removed=%d err=%v", removed, err)
	}

	// 3. LRU eviction by count (MaxSnippetsPerUser = 64).
	for i := 0; i < c.MaxSnippetsPerUser; i++ {
		clk.Advance(time.Second)
		if _, err := store.Put(ctx, c.SnippetPutRequest{
			UserID:  alice,
			Label:   fmt.Sprintf("item-%02d", i),
			Content: "payload",
			TTL:     10 * time.Minute,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Access item-00 so it becomes MRU; item-01 is now oldest LRU.
	clk.Advance(time.Second)
	if _, err := store.Get(ctx, alice, "item-00"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	if _, err := store.Put(ctx, c.SnippetPutRequest{
		UserID:  alice,
		Label:   "item-64",
		Content: "payload",
		TTL:     10 * time.Minute,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(ctx, alice, "item-00"); err != nil {
		t.Fatalf("MRU item-00 should survive LRU eviction: %v", err)
	}
	if _, err := store.Get(ctx, alice, "item-01"); !c.IsCode(err, c.CodeNotFound) {
		t.Fatalf("LRU item-01 should have been evicted, got %v", err)
	}

	// 4. LRU eviction by byte cap (512 KiB).
	big := strings.Repeat("x", c.MaxSnippetBytes) // 32 KiB each; 16 fit in 512 KiB
	for i := 0; i < 18; i++ {
		clk.Advance(time.Second)
		if _, err := store.Put(ctx, c.SnippetPutRequest{
			UserID:  bob,
			Label:   fmt.Sprintf("big-%02d", i),
			Content: big,
			TTL:     20 * time.Minute,
		}); err != nil {
			t.Fatal(err)
		}
	}
	meta, err := store.List(ctx, bob, "", 64)
	if err != nil {
		t.Fatal(err)
	}
	if len(meta) != 16 {
		t.Fatalf("expected 16x32KiB = 512KiB retained for bob, got %d", len(meta))
	}
}
