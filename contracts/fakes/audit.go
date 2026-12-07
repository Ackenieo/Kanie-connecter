package fakes

import (
	"context"
	"slices"
	"sync"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// Audit is an append-only in-memory contracts.AuditSink.
type Audit struct {
	mu     sync.Mutex
	clock  c.Clock
	events []c.AuditEvent
}

var _ c.AuditSink = (*Audit)(nil)

func NewAudit(clock c.Clock) *Audit {
	return &Audit{clock: clock}
}

func (a *Audit) Append(_ context.Context, e c.AuditEvent) error {
	if e.ID == "" {
		e.ID = c.NewAuditID()
	}
	if e.At.IsZero() {
		e.At = a.clock.Now()
	}
	if len(e.Detail) > c.MaxAuditDetail {
		e.Detail = e.Detail[:c.MaxAuditDetail]
	}
	a.mu.Lock()
	a.events = append(a.events, e)
	a.mu.Unlock()
	return nil
}

// Events returns a snapshot of all recorded audit events for assertions.
func (a *Audit) Events() []c.AuditEvent {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.events)
}
