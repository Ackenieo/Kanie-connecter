package main

import (
	"context"
	"unicode/utf8"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/jackc/pgx/v5/pgxpool"
)

type pgAuditSink struct {
	pool  *pgxpool.Pool
	clock c.Clock
}

var _ c.AuditSink = (*pgAuditSink)(nil)

func newPGAudit(pool *pgxpool.Pool, clock c.Clock) c.AuditSink {
	if clock == nil {
		clock = c.SystemClock{}
	}
	return &pgAuditSink{pool: pool, clock: clock}
}

func (a *pgAuditSink) Append(ctx context.Context, e c.AuditEvent) error {
	if e.ID == "" {
		e.ID = c.NewAuditID()
	}
	if e.At.IsZero() {
		e.At = a.clock.Now()
	}
	detail := truncateUTF8(e.Detail, c.MaxAuditDetail)
	_, err := a.pool.Exec(ctx, `
		INSERT INTO audit_events (
			id, at, kind, actor, on_behalf_of, task_id, machine_id,
			target_id, tool, tool_call_id, allowed, code, detail
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
	`, string(e.ID), e.At.UTC(), string(e.Kind), e.Actor, string(e.OnBehalfOf),
		string(e.Task), string(e.Machine), string(e.Target), e.Tool, string(e.ToolCall),
		e.Allowed, string(e.Code), detail)
	if err != nil {
		return c.Errorf(c.CodeInternal, "append audit event")
	}
	return nil
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes]
}
