package contracts

import "encoding/json"

// Tool names exposed to the authority agent (Claude Code) by the daemon's
// local MCP server. Names follow ^[a-z0-9_]{1,64}$ for client compatibility.
//
// Local tools run on the machine itself and may also be invoked remotely via
// mesh_machine_call (subject to AuthorizeCall). Mesh tools are proxied to the
// cloud and are never remotely invocable.
const (
	// Local: console & agent CLI management (Multica-like).
	ToolConsoleExec  = "console_exec"
	ToolConsoleOpen  = "console_open"
	ToolConsoleWrite = "console_write"
	ToolConsoleRead  = "console_read"
	ToolConsoleClose = "console_close"
	ToolAgentSpawn   = "agent_spawn"
	ToolAgentList    = "agent_list"
	ToolAgentStatus  = "agent_status"
	ToolAgentCancel  = "agent_cancel"

	// Local: workspace.
	ToolWorkspaceSnapshot = "workspace_snapshot"
	ToolWorkspaceRestore  = "workspace_restore"
	ToolWorkspaceDiff     = "workspace_diff"

	// Mesh (cloud-proxied).
	ToolMachineList          = "mesh_machine_list"
	ToolMachineCall          = "mesh_machine_call"
	ToolDelegate             = "mesh_delegate"
	ToolTaskStatus           = "mesh_task_status"
	ToolMilestone            = "mesh_milestone_tag"
	ToolPromote              = "mesh_promote" // tier 2
	ToolMemoryWrite          = "mesh_memory_write"
	ToolFilePush             = "mesh_file_push"
	ToolFilePull             = "mesh_file_pull"
	ToolWorkflowSave         = "mesh_workflow_save"
	ToolWorkflowList         = "mesh_workflow_list"
	ToolWorkflowGet          = "mesh_workflow_get"
	ToolWorkflowDelete       = "mesh_workflow_delete"
	ToolWorkflowRun          = "mesh_workflow_run"
	ToolWorkflowStatus       = "mesh_workflow_status"
	ToolSnippetPut           = "mesh_snippet_put"
	ToolSnippetList          = "mesh_snippet_list"
	ToolSnippetGet           = "mesh_snippet_get"
	ToolSnippetDelete        = "mesh_snippet_delete"
	ToolSessionHistoryList   = "session_history_list"
	ToolSessionHistoryRead   = "session_history_read"
	ToolSessionHistoryInject = "session_history_inject"
)

// ToolTiers is normative. Note console_exec is tier 1: without a sandbox we
// cannot classify shell commands, so tier 2 is enforced by withholding
// credentials, not by inspecting commands (docs/adr/0004).
var ToolTiers = map[string]Tier{
	ToolConsoleExec:          Tier1WorkspaceWrite,
	ToolConsoleOpen:          Tier1WorkspaceWrite,
	ToolConsoleWrite:         Tier1WorkspaceWrite,
	ToolConsoleRead:          Tier0ReadOnly,
	ToolConsoleClose:         Tier1WorkspaceWrite,
	ToolAgentSpawn:           Tier1WorkspaceWrite,
	ToolAgentList:            Tier0ReadOnly,
	ToolAgentStatus:          Tier0ReadOnly,
	ToolAgentCancel:          Tier1WorkspaceWrite,
	ToolWorkspaceSnapshot:    Tier1WorkspaceWrite,
	ToolWorkspaceRestore:     Tier1WorkspaceWrite,
	ToolWorkspaceDiff:        Tier0ReadOnly,
	ToolMachineList:          Tier0ReadOnly,
	ToolMachineCall:          Tier1WorkspaceWrite, // effective tier = tier of the remote tool
	ToolDelegate:             Tier1WorkspaceWrite,
	ToolTaskStatus:           Tier0ReadOnly,
	ToolMilestone:            Tier1WorkspaceWrite,
	ToolPromote:              Tier2External,
	ToolMemoryWrite:          Tier1WorkspaceWrite,
	ToolFilePush:             Tier1WorkspaceWrite,
	ToolFilePull:             Tier1WorkspaceWrite,
	ToolWorkflowSave:         Tier1WorkspaceWrite,
	ToolWorkflowList:         Tier0ReadOnly,
	ToolWorkflowGet:          Tier0ReadOnly,
	ToolWorkflowDelete:       Tier1WorkspaceWrite,
	ToolWorkflowRun:          Tier1WorkspaceWrite,
	ToolWorkflowStatus:       Tier0ReadOnly,
	ToolSnippetPut:           Tier0ReadOnly,
	ToolSnippetList:          Tier0ReadOnly,
	ToolSnippetGet:           Tier0ReadOnly,
	ToolSnippetDelete:        Tier0ReadOnly,
	ToolSessionHistoryList:   Tier0ReadOnly,
	ToolSessionHistoryRead:   Tier0ReadOnly,
	ToolSessionHistoryInject: Tier0ReadOnly,
}

// LocalTools are invocable remotely through mesh_machine_call.
var LocalTools = []string{
	ToolConsoleExec, ToolConsoleOpen, ToolConsoleWrite, ToolConsoleRead, ToolConsoleClose,
	ToolAgentSpawn, ToolAgentList, ToolAgentStatus, ToolAgentCancel,
	ToolWorkspaceSnapshot, ToolWorkspaceRestore, ToolWorkspaceDiff,
	ToolSessionHistoryList, ToolSessionHistoryRead, ToolSessionHistoryInject,
}

// TeamLeadOnlyTools require RoleTeamLead (local main session or top-level user task).
var TeamLeadOnlyTools = []string{
	ToolSnippetPut, ToolSnippetList, ToolSnippetGet, ToolSnippetDelete,
	ToolSessionHistoryList, ToolSessionHistoryRead, ToolSessionHistoryInject,
}

// ---- Arguments and results. JSON tags must match ToolSpecs schemas (tested).

type ConsoleExecArgs struct {
	Command  string            `json:"command"`
	Cwd      string            `json:"cwd,omitempty"`
	Stdin    string            `json:"stdin,omitempty"`
	TimeoutS int               `json:"timeout_s,omitempty"`
	Env      map[string]string `json:"env,omitempty"`
}

type ConsoleExecResult struct {
	ExitCode  int    `json:"exit_code"`
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	Truncated bool   `json:"truncated"`
}

type ConsoleOpenArgs struct {
	Shell string            `json:"shell,omitempty"`
	Cwd   string            `json:"cwd,omitempty"`
	Cols  int               `json:"cols,omitempty"`
	Rows  int               `json:"rows,omitempty"`
	Env   map[string]string `json:"env,omitempty"`
}

type ConsoleOpenResult struct {
	Session ConsoleID `json:"session"`
}

type ConsoleWriteArgs struct {
	Session ConsoleID `json:"session"`
	Data    string    `json:"data"`
}

type ConsoleWriteResult struct {
	Written int `json:"written"`
}

type ConsoleReadArgs struct {
	Session  ConsoleID `json:"session"`
	WaitMS   int       `json:"wait_ms,omitempty"`
	MaxBytes int       `json:"max_bytes,omitempty"`
}

type ConsoleReadResult struct {
	Data     string `json:"data"`
	EOF      bool   `json:"eof"`
	Exited   bool   `json:"exited"`
	ExitCode *int   `json:"exit_code,omitempty"`
}

type ConsoleCloseArgs struct {
	Session ConsoleID `json:"session"`
}

type ConsoleCloseResult struct {
	Closed   bool `json:"closed"`
	ExitCode *int `json:"exit_code,omitempty"`
}

type AgentSpawnArgs struct {
	Provider      string      `json:"provider"` // "agy" | "claude" | "codex" | "opencode" | "gemini"
	Prompt        string      `json:"prompt"`
	Project       ProjectID   `json:"project,omitempty"`
	BaseChangeset ChangesetID `json:"base_changeset,omitempty"`
	SnippetLabels []string    `json:"snippet_labels,omitempty"`
}

type AgentSession struct {
	SessionID string      `json:"session_id"`
	Provider  string      `json:"provider"`
	State     string      `json:"state"` // running | exited | cancelled
	Workspace WorkspaceID `json:"workspace,omitempty"`
	Head      ChangesetID `json:"head,omitempty"`
	ExitCode  *int        `json:"exit_code,omitempty"`
}

type AgentRefArgs struct {
	SessionID string `json:"session_id"`
}

type WorkspaceSnapshotArgs struct {
	Reason string `json:"reason"`
}

type WorkspaceRestoreArgs struct {
	Changeset ChangesetID `json:"changeset"`
}

type WorkspaceDiffArgs struct {
	From ChangesetID `json:"from"`
	To   ChangesetID `json:"to,omitempty"` // empty = working tree
}

type MachineListArgs struct {
	Capability string `json:"capability,omitempty"`
	OnlineOnly bool   `json:"online_only,omitempty"`
}

type MachineInfo struct {
	ID            MachineID          `json:"id"`
	Name          string             `json:"name"`
	Owner         UserID             `json:"owner"`
	Online        bool               `json:"online"`
	Capabilities  []string           `json:"capabilities"`
	ClientCatalog []ClientCapability `json:"client_catalog,omitempty"`
	Tools         []string           `json:"tools"` // only tools the caller may invoke
	RunningTasks  int                `json:"running_tasks"`
}

type MachineCallArgs struct {
	Machine   MachineID       `json:"machine"`
	Tool      string          `json:"tool"`
	Arguments json.RawMessage `json:"arguments"`
	TimeoutS  int             `json:"timeout_s,omitempty"`
}

type DelegateArgs struct {
	Prompt        string      `json:"prompt"`
	Machine       MachineID   `json:"machine,omitempty"`
	RequiredCaps  []string    `json:"required_caps,omitempty"`
	BaseChangeset ChangesetID `json:"base_changeset"`
	SnippetLabels []string    `json:"snippet_labels,omitempty"`
}

type TaskStatusArgs struct {
	Task  TaskID `json:"task"`
	WaitS int    `json:"wait_s,omitempty"` // long-poll up to this many seconds for a terminal state
}

type MilestoneArgs struct {
	Changeset ChangesetID `json:"changeset"`
	Name      string      `json:"name"`
}

type PromoteArgs struct {
	Changeset ChangesetID `json:"changeset"`
	Target    string      `json:"target"` // e.g. "main"
}

type MemoryWriteArgs struct {
	Scope MemoryScopeKind `json:"scope"`
	Text  string          `json:"text"`
	Tags  []string        `json:"tags,omitempty"`
}

type FilePushArgs struct {
	Target       MachineID `json:"target"`
	Src          string    `json:"src"`
	Dst          string    `json:"dst"`
	AllowOffline bool      `json:"allow_offline,omitempty"`
}

type FilePullArgs struct {
	Target MachineID `json:"target"`
	Src    string    `json:"src"`
	Dst    string    `json:"dst"`
}

type FileTransferResult struct {
	Transfer TransferID    `json:"transfer"`
	SHA256   string        `json:"sha256,omitempty"`
	Size     int64         `json:"size"`
	Dst      string        `json:"dst,omitempty"`
	State    TransferState `json:"state"`
}

type WorkflowRefArgs struct {
	Name string `json:"name"`
}

type WorkflowRunArgs struct {
	Name    string    `json:"name"`
	Prompt  string    `json:"prompt"`
	Project ProjectID `json:"project,omitempty"`
}

type WorkflowStatusArgs struct {
	RunID WorkflowRunID `json:"run_id"`
}

type SnippetPutArgs struct {
	Label         string   `json:"label"`
	Title         string   `json:"title,omitempty"`
	Summary       string   `json:"summary,omitempty"`
	Content       string   `json:"content"`
	Tags          []string `json:"tags,omitempty"`
	TTLMinutes    int      `json:"ttl_minutes,omitempty"`
	SourceClient  string   `json:"source_client,omitempty"`
	SourceSession string   `json:"source_session,omitempty"`
}

type SnippetListArgs struct {
	Tag   string `json:"tag,omitempty"`
	Limit int    `json:"limit,omitempty"`
}

type SnippetGetArgs struct {
	Label  string   `json:"label,omitempty"`
	Labels []string `json:"labels,omitempty"`
}

type SnippetDeleteArgs struct {
	Label string `json:"label"`
}

type SessionHistoryListArgs struct {
	Client string `json:"client,omitempty"`
	Cwd    string `json:"cwd,omitempty"`
	Limit  int    `json:"limit,omitempty"`
}

type SessionHistoryReadArgs struct {
	Client    string `json:"client"`
	SessionID string `json:"session_id"`
	Cwd       string `json:"cwd,omitempty"`
	MaxBytes  int    `json:"max_bytes,omitempty"`
}

type SessionHistoryInjectArgs struct {
	Client        string   `json:"client"`
	SessionID     string   `json:"session_id,omitempty"`
	Cwd           string   `json:"cwd,omitempty"`
	Mode          string   `json:"mode,omitempty"` // "fork" (default) | "append" | "brief_mount"
	TargetClient  string   `json:"target_client,omitempty"`
	SnippetLabels []string `json:"snippet_labels,omitempty"`
	Text          string   `json:"text,omitempty"`
}

// ToolResult mirrors MCP CallToolResult (text content only in v1).
type ToolResult struct {
	Content []ToolContent `json:"content"`
	IsError bool          `json:"isError,omitempty"`
}

type ToolContent struct {
	Type string `json:"type"` // "text"
	Text string `json:"text"`
}

// ToolSpec is what the daemon returns from MCP tools/list.
type ToolSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
	// Args is a zero value of the argument struct (used by schema tests).
	Args any `json:"-"`
}

// ToolSpecs is the normative MCP tool surface.
var ToolSpecs = []ToolSpec{
	{ToolConsoleExec, "Run a shell command on this machine as the agent OS user. No sandbox; output truncated.",
		raw(`{"type":"object","required":["command"],"properties":{"command":{"type":"string"},"cwd":{"type":"string"},"stdin":{"type":"string"},"timeout_s":{"type":"integer","minimum":1,"maximum":3600},"env":{"type":"object","additionalProperties":{"type":"string"}}}}`),
		ConsoleExecArgs{}},
	{ToolConsoleOpen, "Open a persistent interactive console session on this machine.",
		raw(`{"type":"object","properties":{"shell":{"type":"string"},"cwd":{"type":"string"},"cols":{"type":"integer","minimum":1,"maximum":1000},"rows":{"type":"integer","minimum":1,"maximum":1000},"env":{"type":"object","additionalProperties":{"type":"string"}}}}`),
		ConsoleOpenArgs{}},
	{ToolConsoleWrite, "Write input bytes to an interactive console session.",
		raw(`{"type":"object","required":["session","data"],"properties":{"session":{"type":"string"},"data":{"type":"string"}}}`),
		ConsoleWriteArgs{}},
	{ToolConsoleRead, "Read buffered output from an interactive console session, optionally waiting for new data.",
		raw(`{"type":"object","required":["session"],"properties":{"session":{"type":"string"},"wait_ms":{"type":"integer","minimum":0,"maximum":30000},"max_bytes":{"type":"integer","minimum":1,"maximum":16384}}}`),
		ConsoleReadArgs{}},
	{ToolConsoleClose, "Close an interactive console session and terminate its process tree.",
		raw(`{"type":"object","required":["session"],"properties":{"session":{"type":"string"}}}`),
		ConsoleCloseArgs{}},
	{ToolAgentSpawn, "Start a coding agent CLI session (agy/claude/codex/opencode/gemini) in a fresh workspace.",
		raw(`{"type":"object","required":["provider","prompt"],"properties":{"provider":{"type":"string","enum":["agy","claude","codex","opencode","gemini"]},"prompt":{"type":"string"},"project":{"type":"string"},"base_changeset":{"type":"string"},"snippet_labels":{"type":"array","items":{"type":"string"}}}}`),
		AgentSpawnArgs{}},
	{ToolAgentList, "List agent CLI sessions on this machine.",
		raw(`{"type":"object","properties":{}}`), struct{}{}},
	{ToolAgentStatus, "Get one agent CLI session.",
		raw(`{"type":"object","required":["session_id"],"properties":{"session_id":{"type":"string"}}}`), AgentRefArgs{}},
	{ToolAgentCancel, "Cancel an agent CLI session and confirm its process tree is gone.",
		raw(`{"type":"object","required":["session_id"],"properties":{"session_id":{"type":"string"}}}`), AgentRefArgs{}},
	{ToolWorkspaceSnapshot, "Record the current workspace as a changeset. Automatic after writes; call explicitly before risky steps.",
		raw(`{"type":"object","required":["reason"],"properties":{"reason":{"type":"string"}}}`), WorkspaceSnapshotArgs{}},
	{ToolWorkspaceRestore, "Reset the workspace to a changeset (a snapshot of the current state is taken first).",
		raw(`{"type":"object","required":["changeset"],"properties":{"changeset":{"type":"string"}}}`), WorkspaceRestoreArgs{}},
	{ToolWorkspaceDiff, "Diff two changesets, or a changeset against the working tree.",
		raw(`{"type":"object","required":["from"],"properties":{"from":{"type":"string"},"to":{"type":"string"}}}`), WorkspaceDiffArgs{}},
	{ToolMachineList, "List machines in the mesh you may use, with the tools you may call on each.",
		raw(`{"type":"object","properties":{"capability":{"type":"string"},"online_only":{"type":"boolean"}}}`), MachineListArgs{}},
	{ToolMachineCall, "Invoke a local tool on another machine. On outcome_unknown, do NOT retry blindly: inspect state first.",
		raw(`{"type":"object","required":["machine","tool","arguments"],"properties":{"machine":{"type":"string"},"tool":{"type":"string"},"arguments":{"type":"object"},"timeout_s":{"type":"integer","minimum":1,"maximum":600}}}`),
		MachineCallArgs{}},
	{ToolDelegate, "Hand a sub-task to another machine's authority agent, starting from a changeset. Returns a task id.",
		raw(`{"type":"object","required":["prompt","base_changeset"],"properties":{"prompt":{"type":"string"},"machine":{"type":"string"},"required_caps":{"type":"array","items":{"type":"string"}},"base_changeset":{"type":"string"},"snippet_labels":{"type":"array","items":{"type":"string"}}}}`),
		DelegateArgs{}},
	{ToolTaskStatus, "Get a task's state and result; optionally wait for it to finish.",
		raw(`{"type":"object","required":["task"],"properties":{"task":{"type":"string"},"wait_s":{"type":"integer","minimum":0,"maximum":300}}}`), TaskStatusArgs{}},
	{ToolMilestone, "Tag a changeset as a named milestone (immutable).",
		raw(`{"type":"object","required":["changeset","name"],"properties":{"changeset":{"type":"string"},"name":{"type":"string","pattern":"^[A-Za-z0-9._-]{1,64}$"}}}`), MilestoneArgs{}},
	{ToolPromote, "Request promotion of a changeset to a protected branch. Requires human confirmation in Telegram.",
		raw(`{"type":"object","required":["changeset","target"],"properties":{"changeset":{"type":"string"},"target":{"type":"string"}}}`), PromoteArgs{}},
	{ToolMemoryWrite, "Store a durable memory for future tasks.",
		raw(`{"type":"object","required":["scope","text"],"properties":{"scope":{"type":"string","enum":["user","machine","project"]},"text":{"type":"string"},"tags":{"type":"array","items":{"type":"string"}}}}`),
		MemoryWriteArgs{}},
	{ToolFilePush, "Stream a local file to another machine via cloud HTTP staging (/v1/xfer).",
		raw(`{"type":"object","required":["target","src","dst"],"properties":{"target":{"type":"string"},"src":{"type":"string"},"dst":{"type":"string"},"allow_offline":{"type":"boolean"}}}`),
		FilePushArgs{}},
	{ToolFilePull, "Stream a file from another machine to this machine via cloud HTTP staging (/v1/xfer).",
		raw(`{"type":"object","required":["target","src","dst"],"properties":{"target":{"type":"string"},"src":{"type":"string"},"dst":{"type":"string"}}}`),
		FilePullArgs{}},
	{ToolWorkflowSave, "Save and compile a declarative multi-step workflow preference as a deterministic cloud Hook pipeline.",
		raw(`{"type":"object","required":["name","steps"],"properties":{"name":{"type":"string"},"description":{"type":"string"},"entry_step":{"type":"string"},"max_loops":{"type":"integer","minimum":1,"maximum":5},"max_steps":{"type":"integer","minimum":1,"maximum":20},"steps":{"type":"array","items":{"type":"object"}}}}`),
		WorkflowSpec{}},
	{ToolWorkflowList, "List saved workflows for the current user.",
		raw(`{"type":"object","properties":{}}`), struct{}{}},
	{ToolWorkflowGet, "Get full specification and compiled hooks for one saved workflow.",
		raw(`{"type":"object","required":["name"],"properties":{"name":{"type":"string"}}}`),
		WorkflowRefArgs{}},
	{ToolWorkflowDelete, "Delete a saved workflow by name.",
		raw(`{"type":"object","required":["name"],"properties":{"name":{"type":"string"}}}`),
		WorkflowRefArgs{}},
	{ToolWorkflowRun, "Trigger execution of a saved cloud Hook workflow.",
		raw(`{"type":"object","required":["name","prompt"],"properties":{"name":{"type":"string"},"prompt":{"type":"string"},"project":{"type":"string"}}}`),
		WorkflowRunArgs{}},
	{ToolWorkflowStatus, "Get the status and per-step results of a workflow run.",
		raw(`{"type":"object","required":["run_id"],"properties":{"run_id":{"type":"string"}}}`),
		WorkflowStatusArgs{}},
	{ToolSnippetPut, "Store or update a user-scoped short-term reusable memory snippet (team-lead only, LRU capped, max 20m TTL).",
		raw(`{"type":"object","required":["label","content"],"properties":{"label":{"type":"string"},"title":{"type":"string"},"summary":{"type":"string"},"content":{"type":"string"},"tags":{"type":"array","items":{"type":"string"}},"ttl_minutes":{"type":"integer","minimum":1,"maximum":20},"source_client":{"type":"string"},"source_session":{"type":"string"}}}`),
		SnippetPutArgs{}},
	{ToolSnippetList, "List user-scoped short-term memory snippets without returning full content (team-lead only).",
		raw(`{"type":"object","properties":{"tag":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":64}}}`),
		SnippetListArgs{}},
	{ToolSnippetGet, "Read full content for one or more labeled memory snippets and refresh LRU recency (team-lead only).",
		raw(`{"type":"object","properties":{"label":{"type":"string"},"labels":{"type":"array","items":{"type":"string"}}}}`),
		SnippetGetArgs{}},
	{ToolSnippetDelete, "Delete a labeled short-term memory snippet (team-lead only).",
		raw(`{"type":"object","required":["label"],"properties":{"label":{"type":"string"}}}`),
		SnippetDeleteArgs{}},
	{ToolSessionHistoryList, "List local coding client session histories on this machine (team-lead only).",
		raw(`{"type":"object","properties":{"client":{"type":"string"},"cwd":{"type":"string"},"limit":{"type":"integer","minimum":1,"maximum":100}}}`),
		SessionHistoryListArgs{}},
	{ToolSessionHistoryRead, "Read sanitized user/assistant history messages from a coding client session (team-lead only).",
		raw(`{"type":"object","required":["client","session_id"],"properties":{"client":{"type":"string"},"session_id":{"type":"string"},"cwd":{"type":"string"},"max_bytes":{"type":"integer","minimum":256,"maximum":65536}}}`),
		SessionHistoryReadArgs{}},
	{ToolSessionHistoryInject, "Inject text or cloud snippet_labels into a client session history, defaulting to safe fork mode (team-lead only).",
		raw(`{"type":"object","required":["client"],"properties":{"client":{"type":"string"},"session_id":{"type":"string"},"cwd":{"type":"string"},"mode":{"type":"string","enum":["fork","append","brief_mount"]},"target_client":{"type":"string"},"snippet_labels":{"type":"array","items":{"type":"string"}},"text":{"type":"string"}}}`),
		SessionHistoryInjectArgs{}},
}

func raw(s string) json.RawMessage { return json.RawMessage(s) }
