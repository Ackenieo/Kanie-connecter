package contracts

import (
	"context"
	"time"
)

// MemoryScopeKind selects who a memory belongs to.
type MemoryScopeKind string

const (
	ScopeUser    MemoryScopeKind = "user"    // private to one human
	ScopeMachine MemoryScopeKind = "machine" // facts about a machine (toolchains, quirks)
	ScopeProject MemoryScopeKind = "project" // shared project knowledge
)

type MemoryScope struct {
	Kind MemoryScopeKind `json:"kind"`
	Ref  string          `json:"ref"` // UserID / MachineID / ProjectID
}

type MemoryEntry struct {
	ID              MemoryID    `json:"id"`
	Scope           MemoryScope `json:"scope"`
	Text            string      `json:"text"` // <= MaxMemoryEntryBytes
	Tags            []string    `json:"tags,omitempty"`
	SourceTask      TaskID      `json:"source_task,omitempty"`
	SourceChangeset ChangesetID `json:"source_changeset,omitempty"` // code version the memory was derived from
	CreatedBy       UserID      `json:"created_by"`
	CreatedAt       time.Time   `json:"created_at"`
}

const (
	MaxMemoryEntryBytes = 4 << 10
	DefaultBriefBudget  = 8 << 10
)

type MemoryQuery struct {
	Scopes []MemoryScope `json:"scopes"`
	Text   string        `json:"text,omitempty"` // full-text; empty = most recent
	Limit  int           `json:"limit,omitempty"`
}

type BriefRequest struct {
	Task        Task      `json:"task"`
	Machine     MachineID `json:"machine"`
	BudgetBytes int       `json:"budget_bytes,omitempty"` // 0 = DefaultBriefBudget
}

// Brief is the compiled memory handed to an agent at claim time.
type Brief struct {
	Text    string     `json:"text"`
	Entries []MemoryID `json:"entries"`
}

// Memory runs in the 2C2G cloud: no LLM, no embeddings. Retrieval is
// Postgres full-text + pg_trgm. LLM-based compaction is done by agents on
// machines, which write the compacted result back via Write.
//
// Invariants (contracttest.Memory):
//   - Compile output never exceeds the budget.
//   - Compile only includes: user scope == task.CreatedBy, machine scope ==
//     req.Machine, project scope == task.Project.
//   - Search never returns entries outside the requested scopes.
type Memory interface {
	Write(ctx context.Context, e MemoryEntry) (MemoryID, error)
	Search(ctx context.Context, q MemoryQuery) ([]MemoryEntry, error)
	Compile(ctx context.Context, req BriefRequest) (Brief, error)
	// Delete is allowed for the creator or an admin.
	Delete(ctx context.Context, id MemoryID, by User) error
}
