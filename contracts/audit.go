package contracts

import (
	"context"
	"time"
)

type AuditKind string

const (
	AuditMachineConnect    AuditKind = "machine.connect"
	AuditMachineDisconnect AuditKind = "machine.disconnect"
	AuditMachineRevoked    AuditKind = "machine.revoked"
	AuditTaskTransition    AuditKind = "task.transition"
	AuditToolCall          AuditKind = "tool.call" // every local tool run, incl. console_exec command line
	AuditMachineCall       AuditKind = "mesh.machine_call"
	AuditConfirm           AuditKind = "confirm"
	AuditPromote           AuditKind = "promote"
	AuditAuthDenied        AuditKind = "auth.denied"
	AuditUserBind          AuditKind = "user.bind"
	AuditConsoleOpen       AuditKind = "console_open"
	AuditConsoleClose      AuditKind = "console_close"
	AuditXferCreate        AuditKind = "xfer.create"
	AuditXferComplete      AuditKind = "xfer.complete"
	AuditTunnelOpen        AuditKind = "tunnel.open"
	AuditTunnelClose       AuditKind = "tunnel.close"
	AuditTunnelCall        AuditKind = "tunnel.call"
	AuditTunnelXfer        AuditKind = "tunnel.xfer"
	AuditIMSessionRotate   AuditKind = "im.session.rotate"
	AuditPeerPolicyUpdate  AuditKind = "peer_policy.update"
	AuditPeerPolicyTamper  AuditKind = "peer_policy.tamper"
)

type AuditEvent struct {
	ID         AuditID    `json:"id"`
	At         time.Time  `json:"at"`
	Kind       AuditKind  `json:"kind"`
	Actor      string     `json:"actor"` // UserID or MachineID
	OnBehalfOf UserID     `json:"on_behalf_of,omitempty"`
	Task       TaskID     `json:"task,omitempty"`
	Machine    MachineID  `json:"machine,omitempty"`
	Target     MachineID  `json:"target,omitempty"`
	Tool       string     `json:"tool,omitempty"`
	ToolCall   ToolCallID `json:"tool_call,omitempty"`
	Allowed    bool       `json:"allowed"`
	Code       Code       `json:"code,omitempty"`
	Detail     string     `json:"detail,omitempty"` // <= MaxAuditDetail
}

// AuditSink is append-only. There is no update or delete; retention is done
// by dropping monthly partitions out of band.
type AuditSink interface {
	Append(ctx context.Context, e AuditEvent) error
}
