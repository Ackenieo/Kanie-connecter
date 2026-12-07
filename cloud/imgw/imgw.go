// Package imgw bridges contracts.IM (Telegram Bot API long-polling in v1) to
// identity (/bind), scheduler (/task, /status, /cancel), debounced progress
// edits (~1 edit / 5s per task to stay well below Telegram's 20 msg/min group
// limit), and tier-2 action confirmation cards enforced by contracts.CanConfirm.
//
// Owner: IM Agent.
package imgw

import (
	"context"
	"sync"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// ProgressDebounce is the minimum interval between Edit calls for a single task.
const ProgressDebounce = 5 * time.Second

// ConfirmTimeout is how long a tier-2 confirmation card waits before
// defaulting to deny.
const ConfirmTimeout = 5 * time.Minute

// Config configures the Telegram long-polling adapter and gateway.
type Config struct {
	TelegramBotToken string
	DefaultProject   c.ProjectID
}

// Deps bundles the cloud services consumed by the IM gateway.
type Deps struct {
	IM  c.IM
	Dir interface {
		c.Directory
		c.DirectoryAdmin
	}
	Tasks           c.TaskService
	Audit           c.AuditSink
	Clock           c.Clock
	Grants          c.GrantStore
	OnTaskSubmitted func(context.Context, c.Task)
	OnTaskCancelled func(context.Context, c.Task)
}

// Gateway coordinates inbound IM commands/callbacks and outbound task updates.
type Gateway struct {
	cfg  Config
	deps Deps

	mu         sync.Mutex
	userChats  map[c.UserID]c.IMChat
	progress   map[c.TaskID]*taskProgress
	confirms   map[c.ConfirmID]*pendingConfirm
	taskDrafts map[string]*taskDraft
}

var _ c.ConfirmGate = (*Gateway)(nil)

func NewGateway(cfg Config, deps Deps) *Gateway {
	if deps.Clock == nil {
		deps.Clock = c.SystemClock{}
	}
	return &Gateway{
		cfg:        cfg,
		deps:       deps,
		userChats:  make(map[c.UserID]c.IMChat),
		progress:   make(map[c.TaskID]*taskProgress),
		confirms:   make(map[c.ConfirmID]*pendingConfirm),
		taskDrafts: make(map[string]*taskDraft),
	}
}

func (g *Gateway) now() time.Time {
	return g.deps.Clock.Now()
}

func (g *Gateway) isSystemClock() bool {
	_, ok := g.deps.Clock.(c.SystemClock)
	return ok
}

func (g *Gateway) rememberChat(uid c.UserID, chat c.IMChat) {
	if uid == "" || chat.ChatID == "" {
		return
	}
	g.mu.Lock()
	g.userChats[uid] = chat
	g.mu.Unlock()
}

func (g *Gateway) lookupChat(uid c.UserID) (c.IMChat, bool) {
	g.mu.Lock()
	chat, ok := g.userChats[uid]
	g.mu.Unlock()
	return chat, ok
}

func (g *Gateway) appendAudit(ctx context.Context, ev c.AuditEvent) {
	if g.deps.Audit == nil {
		return
	}
	if ev.ID == "" {
		ev.ID = c.NewAuditID()
	}
	if ev.At.IsZero() {
		ev.At = g.now()
	}
	if len(ev.Detail) > c.MaxAuditDetail {
		ev.Detail = ev.Detail[:c.MaxAuditDetail]
	}
	// Best-effort audit write: confirmation/routing outcome should not panic or
	// lose state if the audit sink rejects a record.
	_ = g.deps.Audit.Append(ctx, ev)
}
