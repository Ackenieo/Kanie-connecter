package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func (s *pgStore) RecordEvent(ctx context.Context, m c.MachineID, ev c.TaskEvent) error {
	ev.Text = truncateUTF8(ev.Text, c.MaxEventTextBytes)

	var snapshotChangeset c.ChangesetID
	switch ev.Kind {
	case c.EventSnapshot:
		var se c.SnapshotEvent
		if err := json.Unmarshal(ev.Data, &se); err != nil || !se.Changeset.Valid() {
			return c.Errorf(c.CodeInvalidArgument, "bad snapshot event")
		}
		snapshotChangeset = se.Changeset
	case c.EventRich:
		// Presentation payloads are validated at the edge so a malformed one
		// never reaches storage or the IM gateway.
		var msg c.RichMessage
		if err := json.Unmarshal(ev.Data, &msg); err != nil || !msg.Valid() {
			return c.Errorf(c.CodeInvalidArgument, "bad rich event")
		}
	}

	now := s.clock.Now().UTC()
	at := ev.At
	if at.IsZero() {
		at = now
	} else {
		at = at.UTC()
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return toContractErr(err)
	}
	defer rollbackTx(ctx, tx)

	var holder *string
	var epoch int64
	var expires *time.Time
	err = tx.QueryRow(ctx,
		`SELECT lease_holder, lease_epoch, lease_expires FROM tasks WHERE id = $1 FOR UPDATE`,
		string(ev.Task)).Scan(&holder, &epoch, &expires)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.Errorf(c.CodeNotFound, "task %s", ev.Task)
		}
		return toContractErr(err)
	}
	if holder == nil || *holder != string(m) || epoch != ev.Epoch || expires == nil || !expires.UTC().After(now) {
		return c.Errorf(c.CodeLeaseLost, "machine %s epoch %d does not hold task %s", m, ev.Epoch, ev.Task)
	}

	tag, err := tx.Exec(ctx, `
		INSERT INTO task_events (task_id, epoch, seq, kind, at, text_body, data_json)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (task_id, epoch, seq) DO NOTHING`,
		string(ev.Task), ev.Epoch, ev.Seq, string(ev.Kind), at, ev.Text, nullableBytes(ev.Data),
	)
	if err != nil {
		return toContractErr(err)
	}
	if ev.Kind == c.EventSnapshot && tag.RowsAffected() > 0 {
		if _, err := tx.Exec(ctx,
			`UPDATE tasks SET head_changeset = $2, updated_at = $3 WHERE id = $1`,
			string(ev.Task), string(snapshotChangeset), now,
		); err != nil {
			return toContractErr(err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return toContractErr(err)
	}
	return nil
}

func (s *pgStore) Events(ctx context.Context, id c.TaskID, cursor int) ([]c.TaskEvent, int, error) {
	var exists int
	if err := s.pool.QueryRow(ctx, `SELECT 1 FROM tasks WHERE id = $1`, string(id)).Scan(&exists); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, cursor, c.Errorf(c.CodeNotFound, "task %s", id)
		}
		return nil, cursor, toContractErr(err)
	}
	if cursor < 0 {
		cursor = 0
	}

	rows, err := s.pool.Query(ctx, `
		SELECT task_id, epoch, seq, kind, at, text_body, data_json
		FROM task_events
		WHERE task_id = $1
		ORDER BY id ASC
		OFFSET $2`,
		string(id), cursor,
	)
	if err != nil {
		return nil, cursor, toContractErr(err)
	}
	defer rows.Close()

	var out []c.TaskEvent
	for rows.Next() {
		var (
			taskID string
			kind   string
			at     time.Time
			data   []byte
			ev     c.TaskEvent
		)
		if err := rows.Scan(&taskID, &ev.Epoch, &ev.Seq, &kind, &at, &ev.Text, &data); err != nil {
			return nil, cursor, toContractErr(err)
		}
		ev.Task = c.TaskID(taskID)
		ev.Kind = c.TaskEventKind(kind)
		ev.At = at.UTC()
		if len(data) > 0 {
			ev.Data = json.RawMessage(data)
		}
		out = append(out, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, cursor, toContractErr(err)
	}
	return out, cursor + len(out), nil
}
