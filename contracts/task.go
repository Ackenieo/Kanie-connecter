package contracts

import (
	"encoding/json"
	"time"
)

// TaskState is the lifecycle state of a task. The transition table below is
// normative.
type TaskState string

const (
	TaskQueued          TaskState = "queued"
	TaskLeased          TaskState = "leased"           // claimed, execution not started
	TaskRunning         TaskState = "running"          // side effects may have happened
	TaskDelegated       TaskState = "delegated"        // waiting for a child task
	TaskAwaitingConfirm TaskState = "awaiting_confirm" // waiting for IM approval of a tier-2 action
	TaskSucceeded       TaskState = "succeeded"
	TaskFailed          TaskState = "failed"
	TaskCancelled       TaskState = "cancelled"
	// TaskOutcomeUnknown: the executing machine vanished after side effects
	// could have started. Terminal. Never re-queued; a human may create a new
	// task with RetryOf pointing here and BaseChangeset = last known head.
	TaskOutcomeUnknown TaskState = "outcome_unknown"
)

// TaskTransitions is the complete set of legal transitions.
var TaskTransitions = map[TaskState][]TaskState{
	TaskQueued:          {TaskLeased, TaskCancelled},
	TaskLeased:          {TaskRunning, TaskQueued /* lease expired before start */, TaskCancelled},
	TaskRunning:         {TaskDelegated, TaskAwaitingConfirm, TaskSucceeded, TaskFailed, TaskCancelled, TaskOutcomeUnknown},
	TaskDelegated:       {TaskRunning, TaskCancelled, TaskOutcomeUnknown},
	TaskAwaitingConfirm: {TaskRunning, TaskFailed, TaskCancelled, TaskOutcomeUnknown},
}

// CanTransition reports whether from -> to is legal.
func CanTransition(from, to TaskState) bool {
	for _, s := range TaskTransitions[from] {
		if s == to {
			return true
		}
	}
	return false
}

// Terminal reports whether s has no outgoing transitions.
func (s TaskState) Terminal() bool { return len(TaskTransitions[s]) == 0 }

// OnLeaseExpiry returns the state a task moves to when its lease expires
// without renewal. ok=false means the state holds no lease.
func OnLeaseExpiry(s TaskState) (next TaskState, ok bool) {
	switch s {
	case TaskLeased:
		return TaskQueued, true // nothing executed yet: safe to re-queue
	case TaskRunning, TaskDelegated, TaskAwaitingConfirm:
		return TaskOutcomeUnknown, true // side effects possible: never re-queue
	}
	return "", false
}

// Lease grants one machine the right to execute a task. Epoch is a fencing
// token: it increases on every new lease, and every machine->cloud update
// for the task must carry the current epoch or it is rejected (lease_lost).
type Lease struct {
	Holder    MachineID `json:"holder"`
	Epoch     int64     `json:"epoch"`
	ExpiresAt time.Time `json:"expires_at"`
}

// Tier classifies how dangerous an action is.
type Tier int

const (
	Tier0ReadOnly       Tier = 0 // no confirmation
	Tier1WorkspaceWrite Tier = 1 // no sandbox; recoverable via snapshots
	Tier2External       Tier = 2 // outside workspace / irreversible: IM confirmation + short-lived grant
)

// TaskSource identifies the originator of a task for quota and RBAC enforcement.
type TaskSource string

const (
	SourceUser       TaskSource = "user"
	SourceDelegate   TaskSource = "delegate"
	SourceHookWorker TaskSource = "hook_worker"
)

// Task is the scheduler's record.
type Task struct {
	ID       TaskID `json:"id"`
	ParentID TaskID `json:"parent_id,omitempty"`
	RetryOf  TaskID `json:"retry_of,omitempty"`
	// Depth is 0 for user-submitted tasks, parent.Depth+1 for delegated ones.
	Depth           int           `json:"depth"`
	Source          TaskSource    `json:"source,omitempty"`
	WorkflowRunID   WorkflowRunID `json:"workflow_run_id,omitempty"`
	WorkflowStepID  string        `json:"workflow_step_id,omitempty"`
	IMSessionID     IMSessionID   `json:"im_session_id,omitempty"`
	ResumeSessionID string        `json:"resume_session_id,omitempty"`
	InjectedContext string        `json:"injected_context,omitempty"`
	CreatedBy       UserID        `json:"created_by"` // always the human; inherited by children
	Project         ProjectID     `json:"project"`
	Prompt          string        `json:"prompt"`

	// Placement.
	TargetMachine MachineID `json:"target_machine,omitempty"` // pinned; empty = scheduler chooses
	RequiredCaps  []string  `json:"required_caps,omitempty"`
	Client        string    `json:"client,omitempty"`
	Model         string    `json:"model,omitempty"`
	Effort        string    `json:"effort,omitempty"`
	Assigned      MachineID `json:"assigned,omitempty"`

	BaseChangeset ChangesetID `json:"base_changeset,omitempty"`
	HeadChangeset ChangesetID `json:"head_changeset,omitempty"` // last snapshot reported

	State     TaskState   `json:"state"`
	Lease     *Lease      `json:"lease,omitempty"`
	Result    *TaskResult `json:"result,omitempty"`
	CreatedAt time.Time   `json:"created_at"`
	UpdatedAt time.Time   `json:"updated_at"`
}

// TaskResult is the final outcome reported by the executing machine.
type TaskResult struct {
	Summary           string      `json:"summary"` // <= MaxSummaryBytes
	Changeset         ChangesetID `json:"changeset,omitempty"`
	ProviderSessionID string      `json:"provider_session_id,omitempty"`
	ContextBytes      int         `json:"context_bytes,omitempty"`
	Error             *Error      `json:"error,omitempty"`
}

// SubmitRequest creates a task. ParentID set => delegation.
type SubmitRequest struct {
	CreatedBy       UserID        `json:"created_by"`
	Project         ProjectID     `json:"project"`
	Prompt          string        `json:"prompt"`
	Source          TaskSource    `json:"source,omitempty"`
	WorkflowRunID   WorkflowRunID `json:"workflow_run_id,omitempty"`
	WorkflowStepID  string        `json:"workflow_step_id,omitempty"`
	IMSessionID     IMSessionID   `json:"im_session_id,omitempty"`
	ResumeSessionID string        `json:"resume_session_id,omitempty"`
	InjectedContext string        `json:"injected_context,omitempty"`
	TargetMachine   MachineID     `json:"target_machine,omitempty"`
	RequiredCaps    []string      `json:"required_caps,omitempty"`
	Client          string        `json:"client,omitempty"`
	Model           string        `json:"model,omitempty"`
	Effort          string        `json:"effort,omitempty"`
	BaseChangeset   ChangesetID   `json:"base_changeset,omitempty"`
	ParentID        TaskID        `json:"parent_id,omitempty"`
	RetryOf         TaskID        `json:"retry_of,omitempty"`
}

// TaskEventKind enumerates streaming events from the executing machine.
type TaskEventKind string

const (
	EventProgress TaskEventKind = "progress" // human-readable status line
	EventLog      TaskEventKind = "log"      // truncated tool output
	EventSnapshot TaskEventKind = "snapshot" // Data = SnapshotEvent
	EventToolCall TaskEventKind = "tool_call"
)

// TaskEvent is appended to a task's event stream. Seq is per (task, epoch),
// strictly increasing, so the cloud can dedupe after reconnects.
type TaskEvent struct {
	Task  TaskID          `json:"task"`
	Epoch int64           `json:"epoch"`
	Seq   int64           `json:"seq"`
	Kind  TaskEventKind   `json:"kind"`
	At    time.Time       `json:"at"`
	Text  string          `json:"text,omitempty"` // <= MaxEventTextBytes
	Data  json.RawMessage `json:"data,omitempty"`
}

// SnapshotEvent is the Data of an EventSnapshot.
type SnapshotEvent struct {
	Changeset ChangesetID `json:"changeset"`
	Parent    ChangesetID `json:"parent,omitempty"`
	Reason    string      `json:"reason"`
}

// Size limits that keep the 2C2G cloud healthy. Larger payloads stay on the
// machine or go to a git artifact ref.
const (
	MaxSummaryBytes   = 8 << 10
	MaxEventTextBytes = 16 << 10
	MaxPromptBytes    = 64 << 10
	MaxToolOutput     = 64 << 10
	MaxAuditDetail    = 4 << 10
)

// Default timings.
const (
	HeartbeatInterval = 15 * time.Second
	LeaseDuration     = 60 * time.Second
	DefaultUserQuota  = 3 // concurrent non-terminal tasks per user
)
