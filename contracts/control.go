package contracts

import (
	"encoding/json"
	"time"
)

// Control channel: one WebSocket per machine, opened outbound by the daemon:
//
//	GET /v1/machine/connect   Authorization: Bearer <machine token>
//
// Frames are JSON Envelopes. Requests carry ID; replies set ReplyTo. Any
// frame may be lost on disconnect; all state-changing messages are
// idempotent (keyed by task+epoch+seq, call ID, or confirm ID).
//
// Workspace data does NOT travel here: git smart-HTTP under /git/ with the
// same machine token.

const ProtocolVersion = 1

type MsgType string

const (
	// machine -> cloud
	MsgHello          MsgType = "hello"
	MsgAuthResponse   MsgType = "auth.response"
	MsgHeartbeat      MsgType = "heartbeat"
	MsgTaskClaim      MsgType = "task.claim"
	MsgTaskStart      MsgType = "task.start"
	MsgTaskEvent      MsgType = "task.event"
	MsgTaskResult     MsgType = "task.result"
	MsgCallRequest    MsgType = "call.request"    // agent's mesh_machine_call
	MsgCallReply      MsgType = "call.reply"      // answer to call.invoke
	MsgMeshRequest    MsgType = "mesh.request"    // other mesh_* tools
	MsgConfirmRequest MsgType = "confirm.request" // tier-2 action needs approval

	// cloud -> machine
	MsgBootKey       MsgType = "boot.key"
	MsgAuthChallenge MsgType = "auth.challenge"
	MsgWelcome       MsgType = "welcome"
	MsgHeartbeatAck  MsgType = "heartbeat.ack"
	MsgTaskOffer     MsgType = "task.offer"
	MsgTaskClaimed   MsgType = "task.claimed" // reply to task.claim
	MsgTaskCancel    MsgType = "task.cancel"
	MsgCallInvoke    MsgType = "call.invoke"   // run a local tool for a peer
	MsgCallResponse  MsgType = "call.response" // reply to call.request
	MsgMeshResponse  MsgType = "mesh.response"
	MsgConfirmResult MsgType = "confirm.result"
	MsgKill          MsgType = "kill" // revoked: cancel everything and exit
	MsgError         MsgType = "error"

	// bidirectional interactive console channel (machine <-> cloud <-> client)
	MsgConsoleOpen   MsgType = "console.open"
	MsgConsoleOpened MsgType = "console.opened"
	MsgConsoleData   MsgType = "console.data"
	MsgConsoleResize MsgType = "console.resize"
	MsgConsoleAck    MsgType = "console.ack"
	MsgConsoleClose  MsgType = "console.close"
	MsgConsoleExit   MsgType = "console.exit"

	// file transfer control notifications (binary bytes travel strictly via /v1/xfer HTTP)
	MsgXferOffer MsgType = "xfer.offer"
	MsgXferDone  MsgType = "xfer.done"

	// P2P direct tunnel signaling and async audit (data bypasses cloud when punched)
	MsgTunnelNatReport   MsgType = "tunnel.nat_report"
	MsgTunnelOpen        MsgType = "tunnel.open"
	MsgTunnelOffer       MsgType = "tunnel.offer"
	MsgTunnelAnswer      MsgType = "tunnel.answer"
	MsgTunnelPunchPlan   MsgType = "tunnel.punch_plan"
	MsgTunnelPunchResult MsgType = "tunnel.punch_result"
	MsgTunnelClose       MsgType = "tunnel.close"
	MsgTunnelAudit       MsgType = "tunnel.audit"

	// Edge-sovereign signed PeerPolicyManifest publication and sync
	MsgPeerPolicyPublish MsgType = "peer_policy.publish"
	MsgPeerPolicyAck     MsgType = "peer_policy.ack"
	MsgPeerPolicySync    MsgType = "peer_policy.sync"
	MsgPeerPolicySyncReq MsgType = "peer_policy.sync_req"
)

const (
	MaxConsoleFrameBytes = 16 << 10
	ConsoleWindowBytes   = 64 << 10
)

// Envelope wraps every frame.
type Envelope struct {
	V       int             `json:"v"`
	ID      MessageID       `json:"id"`
	ReplyTo MessageID       `json:"reply_to,omitempty"`
	Type    MsgType         `json:"type"`
	At      time.Time       `json:"at"`
	Payload json.RawMessage `json:"payload,omitempty"`
}

// NewEnvelope marshals payload into an envelope with a fresh ID.
func NewEnvelope(t MsgType, payload any) (Envelope, error) {
	var p json.RawMessage
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return Envelope{}, err
		}
		p = b
	}
	return Envelope{V: ProtocolVersion, ID: NewMessageID(), Type: t, At: time.Now().UTC(), Payload: p}, nil
}

// Decode unmarshals the payload into v.
func (e Envelope) Decode(v any) error { return json.Unmarshal(e.Payload, v) }

// ---- machine -> cloud

// AuthResponse replies to MsgAuthChallenge with the decrypted challenge plaintext.
type AuthResponse struct {
	ChallengeID string `json:"challenge_id"`
	Plaintext   string `json:"plaintext"`
}

type Hello struct {
	Machine       MachineID          `json:"machine"`
	AgentVersion  string             `json:"agent_version"`
	OS            string             `json:"os"`
	Capabilities  []string           `json:"capabilities"`
	ClientCatalog []ClientCapability `json:"client_catalog,omitempty"`
	Tools         []string           `json:"tools"`
	Providers     []string           `json:"providers"` // installed agent CLIs
	MaxTasks      int                `json:"max_tasks"`
	// CachedProjects lets the scheduler prefer warm machines (affinity).
	CachedProjects []ProjectID `json:"cached_projects,omitempty"`
	// Running lists tasks still alive locally after a reconnect.
	Running []RunningTask `json:"running,omitempty"`
	// AuthPubKey pins this machine's Ed25519 identity key (write-once on cloud).
	AuthPubKey   []byte              `json:"auth_pub_key,omitempty"`
	AuthKeyProof []byte              `json:"auth_key_proof,omitempty"`
	PeerPolicy   *PeerPolicyManifest `json:"peer_policy,omitempty"`
}

type RunningTask struct {
	Task  TaskID `json:"task"`
	Epoch int64  `json:"epoch"`
}

type Heartbeat struct {
	Running []RunningTask `json:"running"`
	Load    float64       `json:"load"` // 0..1
}

type TaskClaim struct {
	Task TaskID `json:"task"`
}

type TaskStart struct {
	Task  TaskID `json:"task"`
	Epoch int64  `json:"epoch"`
}

type TaskResultMsg struct {
	Task   TaskID     `json:"task"`
	Epoch  int64      `json:"epoch"`
	State  TaskState  `json:"state"` // succeeded | failed | cancelled
	Result TaskResult `json:"result"`
}

// CallOrigin identifies who is calling through a machine's control channel.
// OriginTask (or empty, for old frames) = an agent running a leased task; the
// task's CreatedBy is OnBehalfOf. OriginLocal = an interactive session on the
// machine itself (local agent/IDE); the machine owner is OnBehalfOf and
// Task/Epoch must be empty (docs/rfc/0001-local-session.md).
type CallOrigin string

const (
	OriginTask  CallOrigin = "task"
	OriginLocal CallOrigin = "local"
)

// IsLocal reports whether o is OriginLocal.
func (o CallOrigin) IsLocal() bool { return o == OriginLocal }

// LocalMeshTools are the mesh_* tools usable from OriginLocal. The rest need
// a task (milestone, promote and memory scoping are task-bound).
var LocalMeshTools = []string{
	ToolMachineList, ToolMachineCall, ToolDelegate, ToolTaskStatus, ToolFilePush, ToolFilePull,
	ToolWorkflowSave, ToolWorkflowList, ToolWorkflowGet, ToolWorkflowDelete, ToolWorkflowRun, ToolWorkflowStatus,
	ToolSnippetPut, ToolSnippetList, ToolSnippetGet, ToolSnippetDelete,
}

type CallRequest struct {
	Call      ToolCallID      `json:"call"`
	Origin    CallOrigin      `json:"origin,omitempty"`
	Role      CallerRole      `json:"role,omitempty"`
	Task      TaskID          `json:"task"` // calling task; carries OnBehalfOf
	Epoch     int64           `json:"epoch"`
	Target    MachineID       `json:"target"`
	Tool      string          `json:"tool"`
	Arguments json.RawMessage `json:"arguments"`
	Deadline  time.Time       `json:"deadline"`
}

type CallReply struct {
	Call   ToolCallID  `json:"call"`
	Result *ToolResult `json:"result,omitempty"`
	Error  *Error      `json:"error,omitempty"`
}

type MeshRequest struct {
	Origin    CallOrigin      `json:"origin,omitempty"`
	Role      CallerRole      `json:"role,omitempty"`
	Task      TaskID          `json:"task"`
	Epoch     int64           `json:"epoch"`
	Tool      string          `json:"tool"` // one of the mesh_* tools except machine_call
	Arguments json.RawMessage `json:"arguments"`
}

type ConfirmRequest struct {
	Confirm ConfirmID `json:"confirm"`
	Task    TaskID    `json:"task"`
	Epoch   int64     `json:"epoch"`
	Tool    string    `json:"tool"`
	Summary string    `json:"summary"` // shown to the human verbatim
	Details string    `json:"details,omitempty"`
}

// ---- cloud -> machine

type Welcome struct {
	Session           string               `json:"session"`
	Machine           MachineID            `json:"machine,omitempty"`
	Owner             UserID               `json:"owner,omitempty"`
	ServerTime        time.Time            `json:"server_time"`
	HeartbeatSeconds  int                  `json:"heartbeat_seconds"`
	LeaseSeconds      int                  `json:"lease_seconds"`
	PendingOffers     []TaskOffer          `json:"pending_offers,omitempty"`
	STUNServers       []string             `json:"stun_servers,omitempty"`
	TicketVerifyPub   []byte               `json:"ticket_verify_pub,omitempty"`
	TunnelIdleSeconds int                  `json:"tunnel_idle_seconds,omitempty"`
	PeerPolicies      []PeerPolicyManifest `json:"peer_policies,omitempty"`
	MachineOwners     map[MachineID]UserID `json:"machine_owners,omitempty"`
	// Abandon lists Running tasks from Hello whose lease is gone: stop them.
	Abandon []TaskID `json:"abandon,omitempty"`
}

type HeartbeatAck struct {
	Leases  map[TaskID]time.Time `json:"leases"`            // renewed expiries
	Abandon []TaskID             `json:"abandon,omitempty"` // lease lost: stop now
}

// TaskOffer is a wake-up: the machine must still claim.
type TaskOffer struct {
	Task    TaskID    `json:"task"`
	Project ProjectID `json:"project"`
	Summary string    `json:"summary"`
}

// TaskClaimed is the reply to TaskClaim. Granted=false means someone else won.
type TaskClaimed struct {
	Granted bool   `json:"granted"`
	Task    *Task  `json:"task,omitempty"`
	Lease   *Lease `json:"lease,omitempty"`
	Brief   *Brief `json:"brief,omitempty"` // compiled memory for this task
}

type TaskCancel struct {
	Task   TaskID `json:"task"`
	Reason string `json:"reason"`
}

// CallInvoke asks the target machine to run a local tool. Hop is always 1:
// the invoked tool may not itself call mesh tools (AuthorizeCall enforces).
type CallInvoke struct {
	Call       ToolCallID      `json:"call"`
	Caller     MachineID       `json:"caller"`
	OnBehalfOf UserID          `json:"on_behalf_of"`
	Origin     CallOrigin      `json:"origin,omitempty"`
	Role       CallerRole      `json:"role,omitempty"`
	Task       TaskID          `json:"task"`
	Tool       string          `json:"tool"`
	Arguments  json.RawMessage `json:"arguments"`
	Deadline   time.Time       `json:"deadline"`
	Hop        int             `json:"hop"`
}

type CallResponse = CallReply

type MeshResponse struct {
	Result *ToolResult `json:"result,omitempty"`
	Error  *Error      `json:"error,omitempty"`
}

type ConfirmResult struct {
	Confirm  ConfirmID `json:"confirm"`
	Approved bool      `json:"approved"`
	By       UserID    `json:"by,omitempty"`
	// Grant is an opaque short-lived credential reference for the approved
	// action (e.g. permission to promote). Empty when not approved.
	Grant     string    `json:"grant,omitempty"`
	ExpiresAt time.Time `json:"expires_at,omitempty"`
}

type Kill struct {
	Reason string `json:"reason"`
}

// ---- interactive console frames

type ConsoleOpen struct {
	Session    ConsoleID         `json:"session"`
	Target     MachineID         `json:"target,omitempty"`
	OnBehalfOf UserID            `json:"on_behalf_of,omitempty"`
	Shell      string            `json:"shell,omitempty"`
	Cwd        string            `json:"cwd,omitempty"`
	Cols       int               `json:"cols,omitempty"`
	Rows       int               `json:"rows,omitempty"`
	Env        map[string]string `json:"env,omitempty"`
}

type ConsoleOpened struct {
	Session ConsoleID `json:"session"`
	Error   *Error    `json:"error,omitempty"`
}

type ConsoleData struct {
	Session ConsoleID `json:"session"`
	Stream  string    `json:"stream"` // "in" | "out"
	Data    []byte    `json:"data"`
}

type ConsoleResize struct {
	Session ConsoleID `json:"session"`
	Cols    int       `json:"cols"`
	Rows    int       `json:"rows"`
}

type ConsoleAck struct {
	Session ConsoleID `json:"session"`
	Bytes   int       `json:"bytes"`
}

type ConsoleClose struct {
	Session ConsoleID `json:"session"`
	Reason  string    `json:"reason,omitempty"`
}

type ConsoleExit struct {
	Session  ConsoleID `json:"session"`
	ExitCode int       `json:"exit_code"`
	Error    string    `json:"error,omitempty"`
}

// ---- file transfer control frames (data travels over HTTP /v1/xfer)

type XferOffer struct {
	Transfer       TransferID `json:"transfer"`
	Direction      string     `json:"direction"` // "upload" | "download"
	Path           string     `json:"path"`
	Grant          string     `json:"grant"`
	ExpectedSHA256 string     `json:"expected_sha256,omitempty"`
	ExpectedSize   int64      `json:"expected_size,omitempty"`
	Caller         MachineID  `json:"caller,omitempty"`
	OnBehalfOf     UserID     `json:"on_behalf_of,omitempty"`
}

type XferDone struct {
	Transfer TransferID `json:"transfer"`
	SHA256   string     `json:"sha256,omitempty"`
	Size     int64      `json:"size,omitempty"`
	Path     string     `json:"path,omitempty"`
	Error    *Error     `json:"error,omitempty"`
}

// ---- edge-sovereign PeerPolicyManifest sync frames

type PeerPolicyPublish struct {
	Manifest PeerPolicyManifest `json:"manifest"`
}

type PeerPolicyAck struct {
	Machine  MachineID `json:"machine"`
	Revision uint64    `json:"revision"`
	Accepted bool      `json:"accepted"`
	Error    *Error    `json:"error,omitempty"`
}

type PeerPolicySync struct {
	Manifests     []PeerPolicyManifest `json:"manifests"`
	MachineOwners map[MachineID]UserID `json:"machine_owners,omitempty"`
}

type PeerPolicySyncRequest struct {
	KnownRevisions map[MachineID]uint64 `json:"known_revisions,omitempty"`
}
