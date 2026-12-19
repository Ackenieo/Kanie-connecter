package contracts

import (
	"context"
	"time"
)

const (
	MaxSnippetBytes             = 32 << 10  // 32 KiB per snippet
	MaxSnippetSummaryBytes      = 512       // compact summary for list output
	MaxSnippetsPerUser          = 64        // LRU cap per user
	MaxSnippetTotalBytesPerUser = 512 << 10 // 512 KiB total per user
	MinSnippetTTL               = 1 * time.Minute
	DefaultSnippetTTL           = 20 * time.Minute
	MaxSnippetTTL               = 20 * time.Minute // hard cap: never exceed 20 minutes
)

// MemorySnippet is a short-term reusable memory fragment scoped strictly to one user.
type MemorySnippet struct {
	ID             SnippetID `json:"id"`
	UserID         UserID    `json:"user_id"`
	Label          string    `json:"label"`
	Title          string    `json:"title,omitempty"`
	Summary        string    `json:"summary,omitempty"`
	Content        string    `json:"content"`
	ContentBytes   int       `json:"content_bytes"`
	Tags           []string  `json:"tags,omitempty"`
	SourceClient   string    `json:"source_client,omitempty"`
	SourceSession  string    `json:"source_session,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	LastAccessedAt time.Time `json:"last_accessed_at"`
	ExpiresAt      time.Time `json:"expires_at"`
	HitCount       int64     `json:"hit_count"`
}

// SnippetMeta is the lightweight metadata view returned by List (excludes full Content).
type SnippetMeta struct {
	ID             SnippetID `json:"id"`
	Label          string    `json:"label"`
	Title          string    `json:"title,omitempty"`
	Summary        string    `json:"summary,omitempty"`
	ContentBytes   int       `json:"content_bytes"`
	Tags           []string  `json:"tags,omitempty"`
	SourceClient   string    `json:"source_client,omitempty"`
	SourceSession  string    `json:"source_session,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	LastAccessedAt time.Time `json:"last_accessed_at"`
	ExpiresAt      time.Time `json:"expires_at"`
	HitCount       int64     `json:"hit_count"`
}

// SnippetPutRequest upserts one short-term snippet for UserID.
type SnippetPutRequest struct {
	UserID        UserID        `json:"user_id"`
	Label         string        `json:"label"`
	Title         string        `json:"title,omitempty"`
	Summary       string        `json:"summary,omitempty"`
	Content       string        `json:"content"`
	Tags          []string      `json:"tags,omitempty"`
	SourceClient  string        `json:"source_client,omitempty"`
	SourceSession string        `json:"source_session,omitempty"`
	TTL           time.Duration `json:"ttl,omitempty"`
}

// SnippetStore manages per-user short-term snippets with LRU eviction and hard <= 20m TTL.
type SnippetStore interface {
	Put(ctx context.Context, req SnippetPutRequest) (MemorySnippet, error)
	List(ctx context.Context, user UserID, tag string, limit int) ([]SnippetMeta, error)
	Get(ctx context.Context, user UserID, label string) (MemorySnippet, error)
	GetByLabels(ctx context.Context, user UserID, labels []string) ([]MemorySnippet, error)
	Delete(ctx context.Context, user UserID, label string) error
	SweepExpired(ctx context.Context) (int64, error)
}
