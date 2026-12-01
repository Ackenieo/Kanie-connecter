// Package imgw bridges contracts.IM (Telegram Bot API long-polling in v1) to
// identity (/bind), scheduler (/task, /status, /cancel), debounced progress
// edits (~1 edit / 5s per task to stay well below Telegram's 20 msg/min group
// limit), and tier-2 action confirmation cards enforced by contracts.CanConfirm.
//
// Owner: IM Agent.
package imgw

import (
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
}

// Deps bundles the cloud services consumed by the IM gateway.
type Deps struct {
	IM  c.IM
	Dir interface {
		c.Directory
		c.DirectoryAdmin
	}
	Tasks c.TaskService
	Audit c.AuditSink
	Clock c.Clock
}

// Gateway coordinates inbound IM commands/callbacks and outbound task updates.
type Gateway struct {
	cfg  Config
	deps Deps
}

func NewGateway(cfg Config, deps Deps) *Gateway {
	return &Gateway{cfg: cfg, deps: deps}
}
