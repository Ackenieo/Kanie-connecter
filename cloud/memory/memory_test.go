package memory

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgxpool"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/contracttest"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

func openTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("pool.Ping: %v", err)
	}
	if _, err := pool.Exec(ctx, `TRUNCATE TABLE memories`); err != nil {
		t.Fatalf("truncate memories: %v", err)
	}
	return pool
}

func TestInMemoryContract(t *testing.T) {
	contracttest.RunMemory(t, NewInMemory(fakes.NewClock()))
}

func TestPostgresContract(t *testing.T) {
	pool := openTestPool(t)
	contracttest.RunMemory(t, NewPostgres(pool, fakes.NewClock()))
}

func TestPostgresWriteValidationAndTruncation(t *testing.T) {
	pool := openTestPool(t)
	clk := fakes.NewClock()
	mem := NewPostgres(pool, clk)
	ctx := context.Background()
	uid := c.NewUserID()

	tests := []struct {
		name     string
		entry    c.MemoryEntry
		wantCode c.Code
	}{
		{
			name: "invalid scope kind",
			entry: c.MemoryEntry{
				Scope:     c.MemoryScope{Kind: "global", Ref: "all"},
				Text:      "hello",
				CreatedBy: uid,
			},
			wantCode: c.CodeInvalidArgument,
		},
		{
			name: "empty scope ref",
			entry: c.MemoryEntry{
				Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: ""},
				Text:      "hello",
				CreatedBy: uid,
			},
			wantCode: c.CodeInvalidArgument,
		},
		{
			name: "empty text",
			entry: c.MemoryEntry{
				Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: string(uid)},
				Text:      "",
				CreatedBy: uid,
			},
			wantCode: c.CodeInvalidArgument,
		},
		{
			name: "empty created_by",
			entry: c.MemoryEntry{
				Scope: c.MemoryScope{Kind: c.ScopeUser, Ref: string(uid)},
				Text:  "hello",
			},
			wantCode: c.CodeInvalidArgument,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := mem.Write(ctx, tc.entry)
			if !c.IsCode(err, tc.wantCode) {
				t.Fatalf("got err=%v, want code=%s", err, tc.wantCode)
			}
		})
	}

	// Multi-byte UTF-8 text exceeding MaxMemoryEntryBytes must be truncated cleanly.
	longText := strings.Repeat("中", 2000) // 6000 bytes > 4096 bytes
	id, err := mem.Write(ctx, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: string(uid)},
		Text:      longText,
		CreatedBy: uid,
	})
	if err != nil {
		t.Fatalf("Write long utf8: %v", err)
	}
	if !strings.HasPrefix(string(id), c.PrefixMemory) {
		t.Fatalf("expected generated MemoryID, got %q", id)
	}

	got, err := mem.Search(ctx, c.MemoryQuery{
		Scopes: []c.MemoryScope{{Kind: c.ScopeUser, Ref: string(uid)}},
	})
	if err != nil || len(got) != 1 {
		t.Fatalf("Search after truncated write: got=%d err=%v", len(got), err)
	}
	if len(got[0].Text) > c.MaxMemoryEntryBytes {
		t.Fatalf("stored text exceeded MaxMemoryEntryBytes: %d > %d", len(got[0].Text), c.MaxMemoryEntryBytes)
	}
	if !utf8.ValidString(got[0].Text) {
		t.Fatalf("truncated text is invalid UTF-8")
	}
	if !got[0].CreatedAt.Equal(clk.Now()) {
		t.Fatalf("CreatedAt=%v, want %v", got[0].CreatedAt, clk.Now())
	}

	// Duplicate ID must return CodeConflict.
	if _, err := mem.Write(ctx, c.MemoryEntry{
		ID:        id,
		Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: string(uid)},
		Text:      "duplicate",
		CreatedBy: uid,
	}); !c.IsCode(err, c.CodeConflict) {
		t.Fatalf("duplicate Write got err=%v, want CodeConflict", err)
	}
}

func TestPostgresSearchIsolationAndRetrieval(t *testing.T) {
	pool := openTestPool(t)
	clk := fakes.NewClock()
	mem := NewPostgres(pool, clk)
	ctx := context.Background()

	alice := c.NewUserID()
	bob := c.NewUserID()
	mach1 := c.NewMachineID()
	proj1 := c.NewProjectID()

	// Empty scopes returns empty slice immediately.
	emptyRes, err := mem.Search(ctx, c.MemoryQuery{Text: "anything"})
	if err != nil || len(emptyRes) != 0 {
		t.Fatalf("empty scopes Search: got=%d err=%v", len(emptyRes), err)
	}

	writeAt := func(offset time.Duration, e c.MemoryEntry) c.MemoryID {
		e.CreatedAt = clk.Now().Add(offset)
		id, err := mem.Write(ctx, e)
		if err != nil {
			t.Fatalf("seed Write: %v", err)
		}
		return id
	}

	idFTS := writeAt(1*time.Second, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeProject, Ref: string(proj1)},
		Text:      "postgresql migrations live under deploy/migrations",
		Tags:      []string{"postgres", "schema"},
		CreatedBy: alice,
	})
	idTrgm := writeAt(2*time.Second, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeMachine, Ref: string(mach1)},
		Text:      "windows toolchain requires mingw64 gcc for race detector",
		CreatedBy: alice,
	})
	idBob := writeAt(3*time.Second, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: string(bob)},
		Text:      "bob private postgresql migrations secret",
		CreatedBy: bob,
	})
	idRecent := writeAt(4*time.Second, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: string(alice)},
		Text:      "alice prefers concise status updates",
		CreatedBy: alice,
	})

	tests := []struct {
		name        string
		query       c.MemoryQuery
		wantFirst   c.MemoryID
		mustExclude c.MemoryID
	}{
		{
			name: "fts match isolated from bob",
			query: c.MemoryQuery{
				Scopes: []c.MemoryScope{
					{Kind: c.ScopeUser, Ref: string(alice)},
					{Kind: c.ScopeProject, Ref: string(proj1)},
				},
				Text: "postgresql migrations",
			},
			wantFirst:   idFTS,
			mustExclude: idBob,
		},
		{
			name: "trigram fuzzy match on typo",
			query: c.MemoryQuery{
				Scopes: []c.MemoryScope{
					{Kind: c.ScopeMachine, Ref: string(mach1)},
					{Kind: c.ScopeUser, Ref: string(alice)},
				},
				Text: "mingw64 toolchan detectr",
			},
			wantFirst:   idTrgm,
			mustExclude: idBob,
		},
		{
			name: "empty text returns newest first",
			query: c.MemoryQuery{
				Scopes: []c.MemoryScope{
					{Kind: c.ScopeUser, Ref: string(alice)},
					{Kind: c.ScopeMachine, Ref: string(mach1)},
					{Kind: c.ScopeProject, Ref: string(proj1)},
				},
			},
			wantFirst:   idRecent,
			mustExclude: idBob,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res, err := mem.Search(ctx, tc.query)
			if err != nil {
				t.Fatalf("Search: %v", err)
			}
			if len(res) == 0 {
				t.Fatalf("expected at least 1 result")
			}
			if res[0].ID != tc.wantFirst {
				t.Fatalf("first result=%s, want %s (all=%+v)", res[0].ID, tc.wantFirst, res)
			}
			for _, r := range res {
				if r.ID == tc.mustExclude {
					t.Fatalf("cross-scope leak: returned %s", r.ID)
				}
			}
		})
	}

	// Default limit 20 when Limit <= 0.
	for i := 0; i < 25; i++ {
		writeAt(time.Duration(10+i)*time.Second, c.MemoryEntry{
			Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: string(alice)},
			Text:      fmt.Sprintf("recent note %02d", i),
			CreatedBy: alice,
		})
	}
	defaultPage, err := mem.Search(ctx, c.MemoryQuery{
		Scopes: []c.MemoryScope{{Kind: c.ScopeUser, Ref: string(alice)}},
	})
	if err != nil {
		t.Fatalf("Search default limit: %v", err)
	}
	if len(defaultPage) != 20 {
		t.Fatalf("default limit got %d entries, want 20", len(defaultPage))
	}
	limitedPage, err := mem.Search(ctx, c.MemoryQuery{
		Scopes: []c.MemoryScope{{Kind: c.ScopeUser, Ref: string(alice)}},
		Limit:  5,
	})
	if err != nil {
		t.Fatalf("Search explicit limit: %v", err)
	}
	if len(limitedPage) != 5 {
		t.Fatalf("explicit limit 5 got %d entries", len(limitedPage))
	}
}

func TestPostgresCompileBudgetAndScopeIsolation(t *testing.T) {
	pool := openTestPool(t)
	clk := fakes.NewClock()
	mem := NewPostgres(pool, clk)
	ctx := context.Background()

	alice := c.NewUserID()
	bob := c.NewUserID()
	machA := c.NewMachineID()
	machB := c.NewMachineID()
	projA := c.NewProjectID()
	projB := c.NewProjectID()
	cs := c.ChangesetFromHash("abcdef123456")

	seed := func(offset time.Duration, e c.MemoryEntry) c.MemoryID {
		e.CreatedAt = clk.Now().Add(offset)
		id, err := mem.Write(ctx, e)
		if err != nil {
			t.Fatalf("seed Write: %v", err)
		}
		return id
	}

	idProj := seed(1*time.Second, c.MemoryEntry{
		Scope:           c.MemoryScope{Kind: c.ScopeProject, Ref: string(projA)},
		Text:            "migration scripts require pg_trgm extension",
		SourceChangeset: cs,
		CreatedBy:       alice,
	})
	idMach := seed(2*time.Second, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeMachine, Ref: string(machA)},
		Text:      "windows host caches go modules locally",
		CreatedBy: alice,
	})
	idUser := seed(3*time.Second, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: string(alice)},
		Text:      "alice wants strict error codes",
		CreatedBy: alice,
	})
	// Out-of-scope entries that must never appear in Alice's brief on machA/projA.
	seed(4*time.Second, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: string(bob)},
		Text:      "LEAK_USER pg_trgm",
		CreatedBy: bob,
	})
	seed(5*time.Second, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeMachine, Ref: string(machB)},
		Text:      "LEAK_MACHINE pg_trgm",
		CreatedBy: alice,
	})
	seed(6*time.Second, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeProject, Ref: string(projB)},
		Text:      "LEAK_PROJECT pg_trgm",
		CreatedBy: alice,
	})

	tests := []struct {
		name       string
		budget     int
		wantMax    int
		wantChange bool
	}{
		{name: "tight budget 110", budget: 110, wantMax: 110, wantChange: true},
		{name: "tiny budget 20 fits nothing", budget: 20, wantMax: 20, wantChange: false},
		{name: "zero budget uses default", budget: 0, wantMax: c.DefaultBriefBudget, wantChange: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			brief, err := mem.Compile(ctx, c.BriefRequest{
				Task: c.Task{
					ID:        c.NewTaskID(),
					CreatedBy: alice,
					Project:   projA,
					Prompt:    "pg_trgm migration",
				},
				Machine:     machA,
				BudgetBytes: tc.budget,
			})
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			if len(brief.Text) > tc.wantMax {
				t.Fatalf("brief exceeded budget: %d > %d", len(brief.Text), tc.wantMax)
			}
			for _, leak := range []string{"LEAK_USER", "LEAK_MACHINE", "LEAK_PROJECT"} {
				if strings.Contains(brief.Text, leak) {
					t.Fatalf("brief leaked out-of-scope memory %q: %s", leak, brief.Text)
				}
			}
			if tc.wantChange && !strings.Contains(brief.Text, string(cs)) {
				t.Fatalf("expected changeset citation %s in brief: %s", cs, brief.Text)
			}
			if tc.budget == 0 {
				// Full budget should include all 3 allowed scope entries without duplicates.
				if len(brief.Entries) != 3 {
					t.Fatalf("expected 3 entries in full brief, got %v", brief.Entries)
				}
				for _, wantID := range []c.MemoryID{idProj, idMach, idUser} {
					if !strings.Contains(brief.Text, string(wantID)) {
						t.Fatalf("missing entry %s in brief", wantID)
					}
				}
			}
		})
	}
}

func TestPostgresDeleteAuth(t *testing.T) {
	pool := openTestPool(t)
	mem := NewPostgres(pool, fakes.NewClock())
	ctx := context.Background()

	alice := c.User{ID: c.NewUserID(), Name: "alice", Role: c.RoleMember}
	bob := c.User{ID: c.NewUserID(), Name: "bob", Role: c.RoleMember}
	admin := c.User{ID: c.NewUserID(), Name: "root", Role: c.RoleAdmin}
	disabledOwner := c.User{ID: alice.ID, Name: "alice", Role: c.RoleMember, Disabled: true}

	id1, err := mem.Write(ctx, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: string(alice.ID)},
		Text:      "alice note 1",
		CreatedBy: alice.ID,
	})
	if err != nil {
		t.Fatalf("Write id1: %v", err)
	}
	id2, err := mem.Write(ctx, c.MemoryEntry{
		Scope:     c.MemoryScope{Kind: c.ScopeUser, Ref: string(alice.ID)},
		Text:      "alice note 2",
		CreatedBy: alice.ID,
	})
	if err != nil {
		t.Fatalf("Write id2: %v", err)
	}

	tests := []struct {
		name     string
		id       c.MemoryID
		by       c.User
		wantCode c.Code
	}{
		{name: "not found", id: c.NewMemoryID(), by: alice, wantCode: c.CodeNotFound},
		{name: "non-owner denied", id: id1, by: bob, wantCode: c.CodeDenied},
		{name: "disabled user denied", id: id1, by: disabledOwner, wantCode: c.CodeDenied},
		{name: "owner deletes own", id: id1, by: alice, wantCode: ""},
		{name: "re-delete returns not found", id: id1, by: alice, wantCode: c.CodeNotFound},
		{name: "admin deletes others", id: id2, by: admin, wantCode: ""},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := mem.Delete(ctx, tc.id, tc.by)
			if tc.wantCode == "" {
				if err != nil {
					t.Fatalf("Delete unexpected error: %v", err)
				}
				return
			}
			if !c.IsCode(err, tc.wantCode) {
				t.Fatalf("Delete got err=%v, want code=%s", err, tc.wantCode)
			}
		})
	}
}
