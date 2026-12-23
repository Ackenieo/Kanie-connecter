package contracts

import (
	"context"
	"time"
)

// Clock is injected everywhere time matters so lease logic is testable.
type Clock interface{ Now() time.Time }

type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now().UTC() }

// Directory is the read side of identity: users, machines, peer rules.
// Implemented by cloud/identity.
type Directory interface {
	User(ctx context.Context, id UserID) (User, error)
	Machine(ctx context.Context, id MachineID) (Machine, error)
	Machines(ctx context.Context) ([]Machine, error)
	PeerRules(ctx context.Context) ([]PeerRule, error)
	ResolveIM(ctx context.Context, who IMIdentity) (User, error)
	// AuthenticateMachine maps a bearer token to a non-revoked machine.
	AuthenticateMachine(ctx context.Context, token string) (Machine, error)
}

// DirectoryAdmin is the write side, used by meshctl (admin) and /bind.
type DirectoryAdmin interface {
	CreateUser(ctx context.Context, name string, role Role) (User, error)
	// CreateBindCode returns a single-use code (TTL ~10 min) for user.
	CreateBindCode(ctx context.Context, user UserID) (string, error)
	BindIM(ctx context.Context, code string, who IMIdentity) (User, error)
	// RegisterMachine returns the machine and its bearer token (shown once).
	RegisterMachine(ctx context.Context, name string, owner UserID) (Machine, string, error)
	UpdateMachine(ctx context.Context, m Machine) error
	// RevokeMachine is the kill switch: token invalid, broker sends MsgKill.
	RevokeMachine(ctx context.Context, id MachineID) error
}

// PeerPolicyStore manages write-once machine Ed25519 identity keys and
// target-signed PeerPolicyManifests. Admins cannot mutate policies here.
type PeerPolicyStore interface {
	BindMachinePubKey(ctx context.Context, id MachineID, pubKey []byte) error
	UpsertPeerPolicy(ctx context.Context, manifest PeerPolicyManifest) error
	PeerPolicy(ctx context.Context, target MachineID) (PeerPolicyManifest, error)
	ListPeerPolicies(ctx context.Context) ([]PeerPolicyManifest, error)
}

// TaskService is the scheduler. Implemented by cloud/scheduler.
//
// Invariants (contracttest.TaskService):
//   - Only TaskTransitions are ever applied.
//   - Every machine-originated mutation carries (machine, epoch); a mismatch
//     with the current lease is CodeLeaseLost and changes nothing.
//   - Claim is exclusive: concurrent claims => exactly one Granted.
//   - ExpireLeases applies OnLeaseExpiry; running tasks are NEVER re-queued.
//   - Submit enforces CheckSubmit / CheckDelegate.
//   - RecordEvent is idempotent on (task, epoch, seq).
type TaskService interface {
	Submit(ctx context.Context, req SubmitRequest) (Task, error)
	Get(ctx context.Context, id TaskID) (Task, error)
	ListByUser(ctx context.Context, user UserID, includeTerminal bool) ([]Task, error)

	// Offers lists queued tasks machine m is eligible for, best first.
	Offers(ctx context.Context, m MachineID) ([]Task, error)
	Claim(ctx context.Context, m MachineID, id TaskID) (Task, error)
	Start(ctx context.Context, m MachineID, id TaskID, epoch int64) error
	// Renew extends leases held by m; returns renewed expiries and tasks m
	// must abandon (its lease was lost or the task was cancelled).
	Renew(ctx context.Context, m MachineID, running []RunningTask) (HeartbeatAck, error)
	// Transition is used by the executing machine for every non-claim move
	// (delegated, awaiting_confirm, back to running, terminal states).
	Transition(ctx context.Context, m MachineID, id TaskID, epoch int64, to TaskState, result *TaskResult) error
	RecordEvent(ctx context.Context, m MachineID, ev TaskEvent) error
	// Events returns events in arrival order starting at cursor (0 = start)
	// and the cursor to use next time.
	Events(ctx context.Context, id TaskID, cursor int) ([]TaskEvent, int, error)

	Cancel(ctx context.Context, id TaskID, by User) error
	// ExpireLeases sweeps expired leases; returns affected task IDs.
	ExpireLeases(ctx context.Context) ([]TaskID, error)
}

// CanCancel: the creator, the assigned machine's owner, or an admin.
func CanCancel(by User, t Task, assigned *Machine) bool {
	if by.Disabled {
		return false
	}
	if by.Role == RoleAdmin || by.ID == t.CreatedBy {
		return true
	}
	return assigned != nil && assigned.Owner == by.ID
}

// Broker routes frames to connected machines. Implemented by cloud/broker.
type Broker interface {
	Online(m MachineID) bool
	// Send delivers a frame or returns CodeMachineOffline/CodeUnavailable.
	Send(ctx context.Context, m MachineID, env Envelope) error
	// Call performs an authorized machine_call from caller. Errors follow the
	// delivery semantics in errors.go (outcome_unknown after delivery).
	Call(ctx context.Context, caller MachineID, req CallRequest) (*ToolResult, error)
}

// GrantScope binds a single-use tier-2 approval grant to an exact action.
type GrantScope struct {
	Project    ProjectID   `json:"project"`
	Changeset  ChangesetID `json:"changeset"`
	Target     string      `json:"target"`
	ApprovedBy UserID      `json:"approved_by,omitempty"`
}

// GrantStore issues and atomically consumes single-use short-lived grants.
// Only SHA-256 hashes of grants are stored.
type GrantStore interface {
	Issue(ctx context.Context, scope GrantScope, ttl time.Duration) (rawToken string, expiresAt time.Time, err error)
	Consume(ctx context.Context, scope GrantScope, rawToken string) error
}

// ConfirmGate requests human approval for a tier-2 action (e.g. via IM).
type ConfirmGate interface {
	RequestConfirm(ctx context.Context, req ConfirmRequest, task Task, machine Machine) (ConfirmResult, error)
}

// VCSAdmin exposes cloud-side repository promotion and milestone tagging.
type VCSAdmin interface {
	Promoter
	Tag(ctx context.Context, project ProjectID, id ChangesetID, name string) error
	ResolveTag(ctx context.Context, project ProjectID, name string) (ChangesetID, error)
}

// UserTokenInfo describes a revocable user-level API token (without its secret).
type UserTokenInfo struct {
	ID        string    `json:"id"`
	UserID    UserID    `json:"user_id"`
	Name      string    `json:"name"`
	Revoked   bool      `json:"revoked"`
	CreatedAt time.Time `json:"created_at"`
}

// UserTokenStore manages SHA-256-hashed user bearer tokens (ut_...) for
// non-machine IDE/CLI clients hitting /v1/user/* endpoints.
type UserTokenStore interface {
	CreateUserToken(ctx context.Context, user UserID, name string) (UserTokenInfo, string, error)
	AuthenticateUser(ctx context.Context, rawToken string) (User, error)
	ListUserTokens(ctx context.Context, user UserID) ([]UserTokenInfo, error)
	RevokeUserToken(ctx context.Context, tokenID string) error
}
