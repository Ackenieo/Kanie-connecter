package contracts

import (
	"context"
	"time"
)

// Workspace is the abstraction over the version-control backend. v1 is
// implemented with git (cloud bare repos + partial clone + sparse checkout);
// later Scion. Callers must not depend on anything git-specific.
//
// Invariants (enforced by contracttest.Workspace):
//   - Changesets are immutable and content-addressed: same tree + parent +
//     meta => same ID is NOT required, but an ID never changes meaning.
//   - Snapshot with no changes returns the current head and Created=false.
//   - Restore(c) followed by Snapshot yields a tree identical to c.
//     Restore discards unsnapshotted changes; the workspace_restore TOOL
//     snapshots first, the interface does not.
//   - Sparse workspaces: files outside Paths are carried over unchanged
//     into every snapshot (never deleted by omission).
//   - Diff needs two changesets; working-tree diffs = Snapshot then Diff.
//   - Tags are immutable: re-tagging an existing name is CodeConflict, even
//     to the same changeset.
//   - Nothing in this interface deletes history. Deletion/GC is an admin
//     operation outside the agent's credentials.
type Workspace interface {
	// Open materialises a workspace for a task, sparse over Paths (empty =
	// whole project), starting at Base (empty = project main).
	Open(ctx context.Context, req OpenRequest) (WorkspaceHandle, error)
	Snapshot(ctx context.Context, ws WorkspaceID, meta SnapshotMeta) (SnapshotResult, error)
	Restore(ctx context.Context, ws WorkspaceID, to ChangesetID) error
	Diff(ctx context.Context, project ProjectID, from, to ChangesetID) (Diff, error)
	Get(ctx context.Context, project ProjectID, id ChangesetID) (Changeset, error)
	Tag(ctx context.Context, project ProjectID, id ChangesetID, name string) error
	ResolveTag(ctx context.Context, project ProjectID, name string) (ChangesetID, error)
	// Close releases local resources. Unsnapshotted changes are snapshotted
	// first unless discard is true.
	Close(ctx context.Context, ws WorkspaceID, discard bool) error
}

// Promoter moves a protected ref (e.g. main). Cloud-side only; requires a
// grant from an approved ConfirmResult.
type Promoter interface {
	Promote(ctx context.Context, project ProjectID, id ChangesetID, target string, grant string) error
}

// OpenRequest. Task/Machine/User are defaults for SnapshotMeta fields left
// empty by later Snapshot calls.
type OpenRequest struct {
	Project ProjectID   `json:"project"`
	Base    ChangesetID `json:"base,omitempty"`
	Paths   []string    `json:"paths,omitempty"`
	Task    TaskID      `json:"task"`
	Machine MachineID   `json:"machine"`
	User    UserID      `json:"user"`
}

type WorkspaceHandle struct {
	ID      WorkspaceID `json:"id"`
	Project ProjectID   `json:"project"`
	Root    string      `json:"root"` // absolute local path; "" for in-memory fakes
	Base    ChangesetID `json:"base"`
}

// SnapshotMeta is stored with every changeset; it doubles as audit.
type SnapshotMeta struct {
	Task     TaskID     `json:"task"`
	Machine  MachineID  `json:"machine"`
	Agent    AgentID    `json:"agent,omitempty"`
	User     UserID     `json:"user"`
	ToolCall ToolCallID `json:"tool_call,omitempty"`
	Reason   string     `json:"reason"`
}

type SnapshotResult struct {
	Changeset ChangesetID `json:"changeset"`
	Parent    ChangesetID `json:"parent,omitempty"`
	Created   bool        `json:"created"`
	// Pending is true when offline: recorded locally, upload queued.
	Pending bool `json:"pending,omitempty"`
}

type Changeset struct {
	ID        ChangesetID  `json:"id"`
	Project   ProjectID    `json:"project"`
	Parent    ChangesetID  `json:"parent,omitempty"`
	Meta      SnapshotMeta `json:"meta"`
	CreatedAt time.Time    `json:"created_at"`
}

type FileOp string

const (
	FileAdded    FileOp = "added"
	FileModified FileOp = "modified"
	FileDeleted  FileOp = "deleted"
)

type FileChange struct {
	Path string `json:"path"`
	Op   FileOp `json:"op"`
}

type Diff struct {
	Files     []FileChange `json:"files"`
	Patch     string       `json:"patch"` // unified diff, <= MaxToolOutput
	Truncated bool         `json:"truncated"`
}
