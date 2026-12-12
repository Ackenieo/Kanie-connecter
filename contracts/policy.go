package contracts

import "slices"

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
	Dispatchers  []UserID `json:"dispatchers,omitempty"`
	Capabilities []string `json:"capabilities,omitempty"` // e.g. "os:windows", "gpu", "provider:claude"
	Tools        []string `json:"tools,omitempty"`        // local tool names it exposes
	// AllowedProjects restricts this machine to the listed projects when non-empty.
	AllowedProjects []ProjectID `json:"allowed_projects,omitempty"`
	// DeniedTools blocks specific local tools (or "*" for all) regardless of reported Tools or PeerRules.
	DeniedTools []string `json:"denied_tools,omitempty"`
	Revoked     bool     `json:"revoked,omitempty"` // kill switch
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

// CanAccessProject reports whether machine m is allowed to access project.
// An empty AllowedProjects list means no project restriction.
func CanAccessProject(m Machine, project ProjectID) bool {
	if m.Revoked {
		return false
	}
	if len(m.AllowedProjects) == 0 {
		return true
	}
	if project == "" {
		return false
	}
	return slices.Contains(m.AllowedProjects, project)
}

// CheckMachineProject validates that machine m may access project.
func CheckMachineProject(m Machine, project ProjectID) error {
	if m.Revoked {
		return Errorf(CodeDenied, "machine %s is revoked", m.ID)
	}
	if !CanAccessProject(m, project) {
		return Errorf(CodeDenied, "machine %s is not permitted on project %s", m.ID, project)
	}
	return nil
}

// ToolAllowedOnMachine reports whether tool may be invoked on machine m,
// factoring in revocation, DeniedTools ("*" or exact name), and reported Tools.
func ToolAllowedOnMachine(m Machine, tool string) bool {
	if m.Revoked || tool == "" {
		return false
	}
	if isToolDenied(m.DeniedTools, tool) {
		return false
	}
	return slices.Contains(m.Tools, tool)
}

func isToolDenied(denied []string, tool string) bool {
	return slices.Contains(denied, "*") || slices.Contains(denied, tool)
}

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
	OnBehalfOf User // task creator, propagated end to end
	Caller     Machine
	Target     Machine
	Project    ProjectID // optional project scope of the active task
	Tool       string
	// Hop is 0 when the call originates from an agent running a task, 1 when
	// it originates from inside a remotely invoked tool. Hop>0 is always denied.
	Hop   int
	Peers []PeerRule
}

// AuthorizeCall is the normative machine_call policy. All must hold:
// non-transitive, neither machine revoked, tool exposed & not denied on Target,
// project allowed on Target, peer rule allows Caller->Target:Tool, and human may dispatch to Target.
func AuthorizeCall(c CallContext) error {
	if c.Hop > 0 {
		return Errorf(CodeDenied, "transitive machine_call is not allowed")
	}
	if c.Caller.Revoked {
		return Errorf(CodeDenied, "caller machine %s is revoked", c.Caller.ID)
	}
	if c.Target.Revoked {
		return Errorf(CodeDenied, "target machine %s is revoked", c.Target.ID)
	}
	if isToolDenied(c.Target.DeniedTools, c.Tool) {
		return Errorf(CodeDenied, "tool %q is denied on machine %s", c.Tool, c.Target.ID)
	}
	if !slices.Contains(c.Target.Tools, c.Tool) {
		return Errorf(CodeNotFound, "machine %s does not expose tool %q", c.Target.ID, c.Tool)
	}
	if c.Project != "" && !CanAccessProject(c.Target, c.Project) {
		return Errorf(CodeDenied, "machine %s is not permitted on project %s", c.Target.ID, c.Project)
	}
	if !PeerReachable(c.Caller, c.Target, c.Peers, c.Tool) {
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

// AuthorizeTransfer enforces cross-machine file transfer authorization:
// neither machine may be revoked, peer reachability must hold for
// "file_transfer" (self, same owner, or explicit PeerRule), and onBehalfOf
// must be allowed to use target.
func AuthorizeTransfer(caller, target Machine, onBehalfOf User, rules []PeerRule) error {
	if caller.Revoked {
		return Errorf(CodeDenied, "caller machine %s is revoked", caller.ID)
	}
	if target.Revoked {
		return Errorf(CodeDenied, "target machine %s is revoked", target.ID)
	}
	if isToolDenied(target.DeniedTools, "file_transfer") {
		return Errorf(CodeDenied, "tool %q is denied on machine %s", "file_transfer", target.ID)
	}
	if !PeerReachable(caller, target, rules, "file_transfer") {
		return Errorf(CodeDenied, "no peer rule %s -> %s for file_transfer", caller.ID, target.ID)
	}
	if !CanDispatch(onBehalfOf, target) {
		return Errorf(CodeDenied, "user %s may not transfer files to machine %s", onBehalfOf.ID, target.ID)
	}
	return nil
}
