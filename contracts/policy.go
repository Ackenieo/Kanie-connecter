package contracts

import (
	"slices"
	"time"
)

// Role is a user's team-wide role.
type Role string

const (
	RoleAdmin  Role = "admin"
	RoleMember Role = "member"
	RoleViewer Role = "viewer"
)

// User is a human team member.
type User struct {
	ID       UserID `json:"id"`
	Name     string `json:"name"`
	Role     Role   `json:"role"`
	Disabled bool   `json:"disabled,omitempty"`
}

// Machine is a registered machine.
type Machine struct {
	ID    MachineID `json:"id"`
	Name  string    `json:"name"`
	Owner UserID    `json:"owner"`
	// Shared machines accept tasks from any member.
	Shared bool `json:"shared,omitempty"`
	// Dispatchers may submit tasks to this machine in addition to the owner.
	Dispatchers   []UserID           `json:"dispatchers,omitempty"`
	Capabilities  []string           `json:"capabilities,omitempty"` // e.g. "os:windows", "gpu", "provider:claude"
	ClientCatalog []ClientCapability `json:"client_catalog,omitempty"`
	Tools         []string           `json:"tools,omitempty"`        // local tool names it exposes
	AuthPubKey    []byte             `json:"auth_pub_key,omitempty"` // pinned Ed25519 identity key (write-once)
	Revoked       bool               `json:"revoked,omitempty"`      // kill switch
	CreatedAt     time.Time          `json:"created_at,omitempty"`
}

// PeerRule allows machine From to machine_call tools on machine To.
// Tools may contain "*". Absent rule = deny (default closed).
type PeerRule struct {
	From  MachineID `json:"from"`
	To    MachineID `json:"to"`
	Tools []string  `json:"tools"`
}

// MaxDelegationDepth: user tasks are depth 0; their children depth 1; depth-1
// tasks cannot delegate further. Same idea as the no-transitive-call rule.
const MaxDelegationDepth = 1

// CanDispatch reports whether u may run work on m (submit, delegate to, or
// machine_call it on u's behalf).
func CanDispatch(u User, m Machine) bool {
	if u.Disabled || m.Revoked || u.Role == RoleViewer {
		return false
	}
	return u.Role == RoleAdmin || m.Owner == u.ID || m.Shared || slices.Contains(m.Dispatchers, u.ID)
}

// CheckSubmit validates a user submitting a top-level task. target is nil
// when the scheduler will choose; activeTopLevel counts the user's
// non-terminal depth-0 tasks (children do not count, to avoid deadlock).
func CheckSubmit(u User, target *Machine, activeTopLevel, quota int) error {
	if u.Disabled || u.Role == RoleViewer {
		return Errorf(CodeDenied, "user %s may not create tasks", u.ID)
	}
	if target != nil && !CanDispatch(u, *target) {
		return Errorf(CodeDenied, "user %s may not dispatch to machine %s", u.ID, target.ID)
	}
	if quota > 0 && activeTopLevel >= quota {
		return Errorf(CodeQuotaExceeded, "user %s already has %d active tasks (limit %d)", u.ID, activeTopLevel, quota)
	}
	return nil
}

// CheckDelegate validates parent (running on its machine) creating a child
// task, optionally pinned to target.
func CheckDelegate(creator User, parent Task, target *Machine) error {
	if parent.Depth >= MaxDelegationDepth {
		return Errorf(CodeDenied, "task %s at depth %d may not delegate", parent.ID, parent.Depth)
	}
	if parent.State != TaskRunning {
		return Errorf(CodeConflict, "task %s is %s, must be running to delegate", parent.ID, parent.State)
	}
	if target != nil && !CanDispatch(creator, *target) {
		return Errorf(CodeDenied, "user %s may not dispatch to machine %s", creator.ID, target.ID)
	}
	return nil
}

// CallContext describes one machine_call attempt as seen by the broker.
type CallContext struct {
	OnBehalfOf User    // task creator, propagated end to end
	Caller     Machine // machine whose agent issued the call
	Target     Machine
	Tool       string
	// Hop is 0 when the call originates from an agent running a task, 1 when
	// it originates from inside a remotely invoked tool. Hop>0 is always denied.
	Hop          int
	Peers        []PeerRule
	TargetPolicy *PeerPolicyManifest
	Now          time.Time
}

// AuthorizeCall is the normative machine_call policy. All three must hold:
// peer policy allows Caller->Target:Tool, the human may dispatch to Target,
// and the call is not transitive.
func AuthorizeCall(c CallContext) error {
	if c.Hop > 0 {
		return Errorf(CodeDenied, "transitive machine_call is not allowed")
	}
	if c.Caller.Revoked {
		return Errorf(CodeDenied, "caller machine %s is revoked", c.Caller.ID)
	}
	if !slices.Contains(c.Target.Tools, c.Tool) {
		return Errorf(CodeNotFound, "machine %s does not expose tool %q", c.Target.ID, c.Tool)
	}
	now := c.Now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if !PeerReachableWithPolicy(c.Caller, c.Target, c.TargetPolicy, c.Peers, c.Tool, now) {
		return Errorf(CodeDenied, "no peer rule %s -> %s for %q", c.Caller.ID, c.Target.ID, c.Tool)
	}
	if !CanDispatch(c.OnBehalfOf, c.Target) {
		return Errorf(CodeDenied, "user %s may not use machine %s", c.OnBehalfOf.ID, c.Target.ID)
	}
	return nil
}

// PeerReachable reports whether caller may reach tool on target at the
// machine level: self, same owner (one person's fleet is one trust domain),
// or an explicit PeerRule. Human authorization (CanDispatch) is separate.
func PeerReachable(caller, target Machine, rules []PeerRule, tool string) bool {
	if caller.ID == target.ID {
		return true
	}
	if caller.Owner != "" && caller.Owner == target.Owner {
		return true
	}
	return peerAllows(rules, caller.ID, target.ID, tool)
}

func peerAllows(rules []PeerRule, from, to MachineID, tool string) bool {
	for _, r := range rules {
		if r.From == from && r.To == to && (slices.Contains(r.Tools, "*") || slices.Contains(r.Tools, tool)) {
			return true
		}
	}
	return false
}

// CanConfirm reports whether approver may approve a tier-2 action of task
// running on m. Admins cannot approve on others' behalf: only the person who
// asked for the work, or the owner of the affected machine.
func CanConfirm(approver User, t Task, m Machine) bool {
	if approver.Disabled || approver.Role == RoleViewer {
		return false
	}
	return approver.ID == t.CreatedBy || approver.ID == m.Owner
}

// AuthorizeTransfer enforces cross-machine file transfer authorization using
// legacy fallback rules when no signed target policy is supplied.
func AuthorizeTransfer(caller, target Machine, onBehalfOf User, rules []PeerRule) error {
	return AuthorizeTransferWithPolicy(caller, target, onBehalfOf, nil, rules, time.Now().UTC())
}

// AuthorizeTransferWithPolicy enforces cross-machine file transfer authorization:
// neither machine may be revoked, peer reachability must hold for "file_transfer"
// under targetPolicy (or fallbackRules when nil), and onBehalfOf must be allowed
// to use target.
func AuthorizeTransferWithPolicy(caller, target Machine, onBehalfOf User, targetPolicy *PeerPolicyManifest, fallbackRules []PeerRule, now time.Time) error {
	if caller.Revoked {
		return Errorf(CodeDenied, "caller machine %s is revoked", caller.ID)
	}
	if target.Revoked {
		return Errorf(CodeDenied, "target machine %s is revoked", target.ID)
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if !PeerReachableWithPolicy(caller, target, targetPolicy, fallbackRules, "file_transfer", now) {
		return Errorf(CodeDenied, "no peer rule %s -> %s for file_transfer", caller.ID, target.ID)
	}
	if !CanDispatch(onBehalfOf, target) {
		return Errorf(CodeDenied, "user %s may not transfer files to machine %s", onBehalfOf.ID, target.ID)
	}
	return nil
}

// CallerRole classifies the caller's session authority for team-lead-only memory and history tools.
type CallerRole string

const (
	RoleTeamLead   CallerRole = "team_lead"
	RoleSubagent   CallerRole = "subagent"
	RoleHookWorker CallerRole = "hook_worker"
)

// ResolveCallerRole determines effective session role under Option B:
//   - Callers may downgrade themselves (e.g. native subagent env markers), never escalate.
//   - OriginLocal without downgrade is a local team lead.
//   - OriginTask is team lead only when depth == 0 and source is user (or legacy empty).
func ResolveCallerRole(origin CallOrigin, task *Task, declaredRole CallerRole) CallerRole {
	if declaredRole == RoleHookWorker {
		return RoleHookWorker
	}
	if task != nil {
		if task.Source == SourceHookWorker {
			return RoleHookWorker
		}
		if task.Depth > 0 || task.Source == SourceDelegate || declaredRole == RoleSubagent {
			return RoleSubagent
		}
		if task.Depth == 0 && (task.Source == "" || task.Source == SourceUser) {
			return RoleTeamLead
		}
		return RoleSubagent
	}
	if declaredRole == RoleSubagent {
		return RoleSubagent
	}
	if origin == OriginLocal {
		return RoleTeamLead
	}
	return RoleSubagent
}

// CanUseTeamLeadMemory reports whether role may access team-lead snippet and session history tools.
func CanUseTeamLeadMemory(role CallerRole) bool {
	return role == RoleTeamLead
}
