package contracts

import (
	"crypto/rand"
	"strings"
	"time"
)

// ID prefixes. Every entity ID is "<prefix><26 chars>", time-sortable.
// ChangesetID is the exception: its body is opaque and owned by the
// workspace backend (git commit SHA today, Scion changeset hash later).
const (
	PrefixUser        = "usr_"
	PrefixMachine     = "mch_"
	PrefixAgent       = "agt_"
	PrefixTask        = "tsk_"
	PrefixProject     = "prj_"
	PrefixToolCall    = "tcl_"
	PrefixWorkspace   = "wsp_"
	PrefixAudit       = "aud_"
	PrefixMemory      = "mem_"
	PrefixMessage     = "msg_"
	PrefixConfirm     = "cfm_"
	PrefixConsole     = "cns_"
	PrefixTransfer    = "xfr_"
	PrefixWorkflow    = "wfl_"
	PrefixWorkflowRun = "wfr_"
	PrefixSnippet     = "snp_"
	PrefixTunnel      = "tun_"
	PrefixIMSession   = "ims_"
	PrefixChangeset   = "chg_"
)

type (
	UserID        string
	MachineID     string
	AgentID       string
	TaskID        string
	ProjectID     string
	ToolCallID    string
	WorkspaceID   string
	AuditID       string
	MemoryID      string
	MessageID     string
	ConfirmID     string
	ConsoleID     string
	TransferID    string
	WorkflowID    string
	WorkflowRunID string
	SnippetID     string
	TunnelID      string
	IMSessionID   string
	// ChangesetID is content-addressed and opaque: "chg_" + backend hash.
	ChangesetID string
)

func NewUserID() UserID               { return UserID(newID(PrefixUser)) }
func NewMachineID() MachineID         { return MachineID(newID(PrefixMachine)) }
func NewAgentID() AgentID             { return AgentID(newID(PrefixAgent)) }
func NewTaskID() TaskID               { return TaskID(newID(PrefixTask)) }
func NewProjectID() ProjectID         { return ProjectID(newID(PrefixProject)) }
func NewToolCallID() ToolCallID       { return ToolCallID(newID(PrefixToolCall)) }
func NewWorkspaceID() WorkspaceID     { return WorkspaceID(newID(PrefixWorkspace)) }
func NewAuditID() AuditID             { return AuditID(newID(PrefixAudit)) }
func NewMemoryID() MemoryID           { return MemoryID(newID(PrefixMemory)) }
func NewMessageID() MessageID         { return MessageID(newID(PrefixMessage)) }
func NewConfirmID() ConfirmID         { return ConfirmID(newID(PrefixConfirm)) }
func NewConsoleID() ConsoleID         { return ConsoleID(newID(PrefixConsole)) }
func NewTransferID() TransferID       { return TransferID(newID(PrefixTransfer)) }
func NewWorkflowID() WorkflowID       { return WorkflowID(newID(PrefixWorkflow)) }
func NewWorkflowRunID() WorkflowRunID { return WorkflowRunID(newID(PrefixWorkflowRun)) }
func NewSnippetID() SnippetID         { return SnippetID(newID(PrefixSnippet)) }
func NewTunnelID() TunnelID           { return TunnelID(newID(PrefixTunnel)) }
func NewIMSessionID() IMSessionID     { return IMSessionID(newID(PrefixIMSession)) }

// ChangesetFromHash wraps a backend hash (e.g. git SHA) as a ChangesetID.
func ChangesetFromHash(hash string) ChangesetID {
	return ChangesetID(PrefixChangeset + strings.ToLower(hash))
}

// Hash returns the backend hash inside a ChangesetID.
func (c ChangesetID) Hash() string { return strings.TrimPrefix(string(c), PrefixChangeset) }

func (id UserID) Valid() bool        { return validID(PrefixUser, string(id)) }
func (id MachineID) Valid() bool     { return validID(PrefixMachine, string(id)) }
func (id AgentID) Valid() bool       { return validID(PrefixAgent, string(id)) }
func (id TaskID) Valid() bool        { return validID(PrefixTask, string(id)) }
func (id ProjectID) Valid() bool     { return validID(PrefixProject, string(id)) }
func (id ToolCallID) Valid() bool    { return validID(PrefixToolCall, string(id)) }
func (id WorkspaceID) Valid() bool   { return validID(PrefixWorkspace, string(id)) }
func (id ConfirmID) Valid() bool     { return validID(PrefixConfirm, string(id)) }
func (id ConsoleID) Valid() bool     { return validID(PrefixConsole, string(id)) }
func (id TransferID) Valid() bool    { return validID(PrefixTransfer, string(id)) }
func (id WorkflowID) Valid() bool    { return validID(PrefixWorkflow, string(id)) }
func (id WorkflowRunID) Valid() bool { return validID(PrefixWorkflowRun, string(id)) }
func (id SnippetID) Valid() bool     { return validID(PrefixSnippet, string(id)) }
func (id TunnelID) Valid() bool      { return validID(PrefixTunnel, string(id)) }
func (id IMSessionID) Valid() bool   { return validID(PrefixIMSession, string(id)) }
func (c ChangesetID) Valid() bool {
	h := c.Hash()
	if !strings.HasPrefix(string(c), PrefixChangeset) || len(h) == 0 || len(h) > 128 {
		return false
	}
	for _, r := range h {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'z') {
			return false
		}
	}
	return true
}

const crockford = "0123456789abcdefghjkmnpqrstvwxyz"

// newID returns prefix + 10 chars of millisecond time + 16 random chars (80 bits).
func newID(prefix string) string {
	var out [26]byte
	ms := uint64(time.Now().UnixMilli())
	for i := 9; i >= 0; i-- {
		out[i] = crockford[ms&31]
		ms >>= 5
	}
	var rnd [16]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		panic("contracts: crypto/rand failed: " + err.Error())
	}
	for i := 0; i < 16; i++ {
		out[10+i] = crockford[rnd[i]&31]
	}
	return prefix + string(out[:])
}

func validID(prefix, s string) bool {
	if !strings.HasPrefix(s, prefix) || len(s) != len(prefix)+26 {
		return false
	}
	for _, r := range s[len(prefix):] {
		if !strings.ContainsRune(crockford, r) {
			return false
		}
	}
	return true
}
