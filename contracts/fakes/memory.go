package fakes

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// Memory is an in-memory contracts.Memory with substring/token matching
// (standing in for Postgres FTS + pg_trgm; zero LLM).
type Memory struct {
	mu      sync.Mutex
	clock   c.Clock
	entries map[c.MemoryID]c.MemoryEntry
	order   []c.MemoryID
}

var _ c.Memory = (*Memory)(nil)

func NewMemory(clock c.Clock) *Memory {
	return &Memory{clock: clock, entries: map[c.MemoryID]c.MemoryEntry{}}
}

func validScope(s c.MemoryScope) bool {
	switch s.Kind {
	case c.ScopeUser, c.ScopeMachine, c.ScopeProject:
		return s.Ref != ""
	}
	return false
}

func (m *Memory) Write(_ context.Context, e c.MemoryEntry) (c.MemoryID, error) {
	if !validScope(e.Scope) {
		return "", c.Errorf(c.CodeInvalidArgument, "invalid memory scope %+v", e.Scope)
	}
	if e.Text == "" || len(e.Text) > c.MaxMemoryEntryBytes {
		return "", c.Errorf(c.CodeInvalidArgument, "memory text must be 1..%d bytes", c.MaxMemoryEntryBytes)
	}
	if !e.CreatedBy.Valid() {
		return "", c.Errorf(c.CodeInvalidArgument, "created_by required")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if e.ID == "" {
		e.ID = c.NewMemoryID()
	}
	e.Tags = slices.Clone(e.Tags)
	e.CreatedAt = m.clock.Now()
	m.entries[e.ID] = e
	m.order = append(m.order, e.ID)
	return e.ID, nil
}

func matchesQuery(e c.MemoryEntry, text string) bool {
	if text == "" {
		return true
	}
	hay := strings.ToLower(e.Text + " " + strings.Join(e.Tags, " "))
	for _, tok := range strings.Fields(strings.ToLower(text)) {
		if strings.Contains(hay, tok) {
			return true
		}
	}
	return false
}

func (m *Memory) Search(_ context.Context, q c.MemoryQuery) ([]c.MemoryEntry, error) {
	if len(q.Scopes) == 0 {
		return nil, nil
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 50
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []c.MemoryEntry
	// Newest first.
	for i := len(m.order) - 1; i >= 0 && len(out) < limit; i-- {
		e, ok := m.entries[m.order[i]]
		if !ok {
			continue
		}
		if !slices.Contains(q.Scopes, e.Scope) {
			continue
		}
		if !matchesQuery(e, q.Text) {
			continue
		}
		cp := e
		cp.Tags = slices.Clone(e.Tags)
		out = append(out, cp)
	}
	return out, nil
}

func (m *Memory) Compile(ctx context.Context, req c.BriefRequest) (c.Brief, error) {
	budget := req.BudgetBytes
	if budget <= 0 {
		budget = c.DefaultBriefBudget
	}
	scopes := []c.MemoryScope{
		{Kind: c.ScopeProject, Ref: string(req.Task.Project)},
		{Kind: c.ScopeMachine, Ref: string(req.Machine)},
		{Kind: c.ScopeUser, Ref: string(req.Task.CreatedBy)},
	}
	// First try keyword-matched entries, then fill remaining budget with recent entries.
	matched, err := m.Search(ctx, c.MemoryQuery{Scopes: scopes, Text: req.Task.Prompt, Limit: 50})
	if err != nil {
		return c.Brief{}, err
	}
	recent, err := m.Search(ctx, c.MemoryQuery{Scopes: scopes, Limit: 50})
	if err != nil {
		return c.Brief{}, err
	}
	seen := map[c.MemoryID]bool{}
	var b strings.Builder
	var ids []c.MemoryID
	appendEntry := func(e c.MemoryEntry) {
		if seen[e.ID] {
			return
		}
		line := fmt.Sprintf("[%s:%s] %s\n", e.Scope.Kind, e.ID, e.Text)
		if b.Len()+len(line) > budget {
			return
		}
		seen[e.ID] = true
		b.WriteString(line)
		ids = append(ids, e.ID)
	}
	for _, e := range matched {
		appendEntry(e)
	}
	for _, e := range recent {
		appendEntry(e)
	}
	return c.Brief{Text: b.String(), Entries: ids}, nil
}

func (m *Memory) Delete(_ context.Context, id c.MemoryID, by c.User) error {
	if by.Disabled {
		return c.Errorf(c.CodeDenied, "user disabled")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return c.Errorf(c.CodeNotFound, "memory %s", id)
	}
	if by.Role != c.RoleAdmin && e.CreatedBy != by.ID {
		return c.Errorf(c.CodeDenied, "user %s cannot delete memory %s", by.ID, id)
	}
	delete(m.entries, id)
	return nil
}
