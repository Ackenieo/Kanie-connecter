package contracts

import (
	"context"
	"time"
)

// Default IM conversation session reuse and rotation thresholds.
const (
	DefaultIMSessionIdleTTL  = 30 * time.Minute
	DefaultIMSessionMaxBytes = 120 << 10
	DefaultIMSessionMaxTurns = 30
)

// IMSessionState tracks whether an IM conversation session is still active.
const (
	IMSessionActive  = "active"
	IMSessionRotated = "rotated"
)

// IMSession tracks a multi-turn IM conversation pinned to (user, machine, client)
// so consecutive messages reuse the same ProjectID and native CLI session ID.
type IMSession struct {
	ID                IMSessionID `json:"id"`
	UserID            UserID      `json:"user_id"`
	MachineID         MachineID   `json:"machine_id"`
	Client            string      `json:"client"`
	ProjectID         ProjectID   `json:"project_id"`
	ProviderSessionID string      `json:"provider_session_id,omitempty"`
	State             string      `json:"state"`
	TurnCount         int         `json:"turn_count"`
	ContextBytes      int         `json:"context_bytes"`
	LastPrompt        string      `json:"last_prompt,omitempty"`
	LastSummary       string      `json:"last_summary,omitempty"`
	LastChangeset     ChangesetID `json:"last_changeset,omitempty"`
	CreatedAt         time.Time   `json:"created_at"`
	LastActiveAt      time.Time   `json:"last_active_at"`
	RotatedAt         time.Time   `json:"rotated_at,omitempty"`
}

// IMSessionStore persists active IM conversation sessions.
type IMSessionStore interface {
	GetActiveIMSession(ctx context.Context, userID UserID, machineID MachineID, client string) (IMSession, bool, error)
	GetIMSession(ctx context.Context, id IMSessionID) (IMSession, error)
	UpsertIMSession(ctx context.Context, s IMSession) error
	RotateIMSession(ctx context.Context, id IMSessionID, rotatedAt time.Time) error
	ListActiveIMSessions(ctx context.Context, limit int) ([]IMSession, error)
}
