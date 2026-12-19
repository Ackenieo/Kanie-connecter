// Package workflow compiles user long-task preferences into zero-LLM cloud
// Hook pipelines and drives step transitions when workflow tasks reach terminal states.
package workflow

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	c "github.com/machine-mesh/mesh/contracts"
)

// Deps holds explicit runtime dependencies for Service.
type Deps struct {
	Dir             c.Directory
	Tasks           c.TaskService
	Clock           c.Clock
	OnTaskSubmitted func(ctx context.Context, task c.Task)
	OnTaskCancelled func(ctx context.Context, task c.Task)
	OnProgress      func(ctx context.Context, runID c.WorkflowRunID, text string)
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now().UTC() }

// Service implements contracts.WorkflowService using zero cloud LLM calls.
type Service struct {
	deps  Deps
	store wfStore
}

// NewInMemory constructs an in-memory workflow service for unit tests and local runs.
func NewInMemory(deps Deps) *Service {
	if deps.Clock == nil {
		deps.Clock = realClock{}
	}
	return &Service{
		deps:  deps,
		store: newMemStore(),
	}
}

// NewPostgres constructs a PostgreSQL-backed workflow service.
func NewPostgres(pool *pgxpool.Pool, deps Deps) (*Service, error) {
	if pool == nil {
		return nil, c.Errorf(c.CodeInvalidArgument, "postgres pool required")
	}
	if deps.Clock == nil {
		deps.Clock = realClock{}
	}
	return &Service{
		deps:  deps,
		store: newPgStore(pool),
	}, nil
}

var _ c.WorkflowService = (*Service)(nil)

func (s *Service) now() time.Time {
	return s.deps.Clock.Now().UTC()
}
