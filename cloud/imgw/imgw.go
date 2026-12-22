// Package imgw bridges contracts.IM (Telegram Bot API long-polling in v1) to
// identity (/bind), scheduler (/task, /status, /cancel), debounced progress
// edits (~1 edit / 5s per task to stay well below Telegram's 20 msg/min group
// limit), and tier-2 action confirmation cards enforced by contracts.CanConfirm.
//
// Owner: IM Agent.
package imgw

import (
	"context"
	"io"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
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
	SessionIdleTTL   time.Duration
	SessionMaxBytes  int
	SessionMaxTurns  int
}

// Deps bundles the cloud services consumed by the IM gateway.
type Deps struct {
	IM  c.IM
	Dir interface {
		c.Directory
		c.DirectoryAdmin
	}
	Tasks            c.TaskService
	Mem              c.Memory
	IMSessions       c.IMSessionStore
	Audit            c.AuditSink
	Clock            c.Clock
	Grants           c.GrantStore
	BootKey          c.BootKeyService
	Routing          c.RoutingStore
	Workflows        c.WorkflowService
	OnlineFn         func(c.MachineID) bool
	OnTaskSubmitted  func(context.Context, c.Task)
	OnTaskCancelled  func(context.Context, c.Task)
	OnDocumentStaged func(ctx context.Context, user c.User, doc c.IMDocument, r io.Reader) (c.CreateTransferResponse, error)
	OnXferDeliver    func(ctx context.Context, user c.User, xferID c.TransferID, machineRef, dstPath, grant string) error
}

type stagedXferEntry struct {
	xferID   c.TransferID
	grant    string
	fileName string
}

// Gateway coordinates inbound IM commands/callbacks and outbound task updates.
type Gateway struct {
	cfg  Config
	deps Deps

	mu         sync.Mutex
	userChats  map[c.UserID]c.IMChat
	progress   map[c.TaskID]*taskProgress
	confirms   map[c.ConfirmID]*pendingConfirm
	stagedXfer map[c.UserID]stagedXferEntry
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
		stagedXfer: make(map[c.UserID]stagedXferEntry),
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

func (g *Gateway) recordBoundChat(ctx context.Context, uid c.UserID, who c.IMIdentity, chat c.IMChat) {
	g.rememberChat(uid, chat)
	if store, ok := g.deps.Dir.(c.IMChatStore); ok {
		// Best-effort persistence of chat_id for future startup key broadcasts.
		_ = store.RecordIMChat(ctx, who, chat)
	}
}

// BroadcastBootKey sends the current startup private key file only to bound IM
// chats of eligible users (users who previously connected a machine with a key
// file, or explicitly allowed by server admin, and not explicitly denied).
func (g *Gateway) BroadcastBootKey(ctx context.Context) int {
	if g.deps.IM == nil || g.deps.BootKey == nil {
		return 0
	}
	keyID := g.deps.BootKey.KeyID()
	pemData := g.deps.BootKey.PrivateKeyPEM()
	if keyID == "" || pemData == "" {
		return 0
	}
	store, ok := g.deps.Dir.(c.IMChatStore)
	if !ok {
		return 0
	}
	targets, err := store.EligibleBootKeyIMChats(ctx)
	if err != nil || len(targets) == 0 {
		return 0
	}

	seen := make(map[c.IMChat]struct{}, len(targets))
	sent := 0
	for _, chat := range targets {
		if chat.ChatID == "" {
			continue
		}
		if _, dup := seen[chat]; dup {
			continue
		}
		seen[chat] = struct{}{}
		if err := g.sendBootKeyToChat(ctx, chat, keyID, pemData); err == nil {
			sent++
		}
	}
	return sent
}

func (g *Gateway) sendBootKeyToChat(ctx context.Context, chat c.IMChat, keyID, pemData string) error {
	filename := "mesh-" + keyID + ".key"
	caption := "Machine Mesh startup key updated (key_id=" + keyID + "). Save this key file and pass -key " + filename + " when registering a new machine."
	if ds, ok := g.deps.IM.(c.IMDocumentSender); ok {
		_, err := ds.SendDocument(ctx, chat, filename, []byte(pemData), caption)
		return err
	}
	_, err := g.deps.IM.Send(ctx, chat, caption+"\n\n"+pemData)
	return err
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
