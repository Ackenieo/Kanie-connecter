package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func (s *pgStore) Claim(ctx context.Context, m c.MachineID, id c.TaskID) (c.Task, error) {
	mach, err := s.dir.Machine(ctx, m)
	if err != nil {
		return c.Task{}, toContractErr(err)
	}
	var createdBy string
	if err := s.pool.QueryRow(ctx, `SELECT created_by FROM tasks WHERE id = $1`, string(id)).Scan(&createdBy); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.Task{}, c.Errorf(c.CodeNotFound, "task %s", id)
		}
		return c.Task{}, toContractErr(err)
	}
	creator, err := s.dir.User(ctx, c.UserID(createdBy))
	if err != nil {
		return c.Task{}, toContractErr(err)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return c.Task{}, toContractErr(err)
	}
	defer rollbackTx(ctx, tx)

	t, err := scanTask(tx.QueryRow(ctx,
		`SELECT `+taskColumns+` FROM tasks WHERE id = $1 FOR UPDATE SKIP LOCKED`, string(id)))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			var exists int
			chkErr := tx.QueryRow(ctx, `SELECT 1 FROM tasks WHERE id = $1`, string(id)).Scan(&exists)
			if errors.Is(chkErr, pgx.ErrNoRows) {
				return c.Task{}, c.Errorf(c.CodeNotFound, "task %s", id)
			}
			if chkErr != nil {
				return c.Task{}, toContractErr(chkErr)
			}
			return c.Task{}, c.Errorf(c.CodeConflict, "task %s is concurrently locked", id)
		}
		return c.Task{}, toContractErr(err)
	}
	if t.State != c.TaskQueued {
		return c.Task{}, c.Errorf(c.CodeConflict, "task %s is %s", id, t.State)
	}
	if !isEligible(t, creator, mach) {
		return c.Task{}, c.Errorf(c.CodeDenied, "machine %s not eligible for %s", m, id)
	}

	now := s.clock.Now().UTC()
	expires := now.Add(c.LeaseDuration)
	updated, err := scanTask(tx.QueryRow(ctx, `
		UPDATE tasks
		SET state = 'leased',
		    assigned = $2,
		    lease_holder = $2,
		    lease_epoch = lease_epoch + 1,
		    lease_expires = $3,
		    updated_at = $4
		WHERE id = $1
		RETURNING `+taskColumns,
		string(id), string(m), expires, now,
	))
	if err != nil {
		return c.Task{}, toContractErr(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return c.Task{}, toContractErr(err)
	}
	return updated, nil
}

func (s *pgStore) Start(ctx context.Context, m c.MachineID, id c.TaskID, epoch int64) error {
	now := s.clock.Now().UTC()
	tag, err := s.pool.Exec(ctx, `
		UPDATE tasks
		SET state = 'running', updated_at = $4
		WHERE id = $1
		  AND lease_holder = $2
		  AND lease_epoch = $3
		  AND lease_expires IS NOT NULL
		  AND lease_expires > $4
		  AND state = 'leased'`,
		string(id), string(m), epoch, now,
	)
	if err != nil {
		return toContractErr(err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	return s.diagnoseLeaseFailure(ctx, m, id, epoch, c.TaskRunning, now)
}

func (s *pgStore) Renew(ctx context.Context, m c.MachineID, running []c.RunningTask) (c.HeartbeatAck, error) {
	ack := c.HeartbeatAck{Leases: map[c.TaskID]time.Time{}}
	if len(running) == 0 {
		return ack, nil
	}
	now := s.clock.Now().UTC()
	newExpiry := now.Add(c.LeaseDuration)

	batch := &pgx.Batch{}
	for _, r := range running {
		batch.Queue(`
			UPDATE tasks
			SET lease_expires = $4, updated_at = $5
			WHERE id = $1
			  AND lease_holder = $2
			  AND lease_epoch = $3
			  AND lease_expires IS NOT NULL
			  AND lease_expires > $5
			  AND state NOT IN ('succeeded','failed','cancelled','outcome_unknown')`,
			string(r.Task), string(m), r.Epoch, newExpiry, now,
		)
	}
	br := s.pool.SendBatch(ctx, batch)
	defer br.Close()

	for _, r := range running {
		tag, err := br.Exec()
		if err != nil {
			return ack, toContractErr(err)
		}
		if tag.RowsAffected() == 1 {
			ack.Leases[r.Task] = newExpiry
		} else {
			ack.Abandon = append(ack.Abandon, r.Task)
		}
	}
	return ack, nil
}

func (s *pgStore) Transition(ctx context.Context, m c.MachineID, id c.TaskID, epoch int64, to c.TaskState, result *c.TaskResult) error {
	switch to {
	case c.TaskQueued, c.TaskLeased, c.TaskOutcomeUnknown:
		return c.Errorf(c.CodeInvalidArgument, "machines may not move tasks to %s", to)
	}
	fromStates := legalPredecessors(to)
	if len(fromStates) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "illegal target state %s", to)
	}

	var resultJSON []byte
	var changeset string
	if result != nil {
		trimmed := *result
		trimmed.Summary = truncateUTF8(trimmed.Summary, c.MaxSummaryBytes)
		if to != c.TaskSucceeded || !trimmed.TelegramCard.Valid() {
			trimmed.TelegramCard = nil
		}
		if to != c.TaskSucceeded || !trimmed.Rich.Valid() {
			trimmed.Rich = nil
		}
		b, err := json.Marshal(trimmed)
		if err != nil {
			return c.Errorf(c.CodeInvalidArgument, "marshal task result: %v", err)
		}
		resultJSON = b
		changeset = string(trimmed.Changeset)
	}

	now := s.clock.Now().UTC()
	tag, err := s.pool.Exec(ctx, `
		UPDATE tasks
		SET state = $5,
		    updated_at = $4,
		    lease_holder = CASE WHEN $8 THEN NULL ELSE lease_holder END,
		    lease_expires = CASE WHEN $8 THEN NULL ELSE lease_expires END,
		    result_json = COALESCE(
		        CASE WHEN reply_format IN ($10, $11) THEN $6::jsonb
		             ELSE $6::jsonb - 'telegram_card' - 'rich' END,
		        result_json
		    ),
		    head_changeset = CASE WHEN $7 <> '' THEN $7 ELSE head_changeset END
		WHERE id = $1
		  AND lease_holder = $2
		  AND lease_epoch = $3
		  AND lease_expires IS NOT NULL
		  AND lease_expires > $4
		  AND state = ANY($9)`,
		string(id), string(m), epoch, now, string(to),
		nullableBytes(resultJSON), changeset, to.Terminal(), fromStates,
		c.ReplyTelegramCard, c.ReplyRich,
	)
	if err != nil {
		return toContractErr(err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	return s.diagnoseLeaseFailure(ctx, m, id, epoch, to, now)
}

func (s *pgStore) ExpireLeases(ctx context.Context) ([]c.TaskID, error) {
	now := s.clock.Now().UTC()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, toContractErr(err)
	}
	defer rollbackTx(ctx, tx)

	rows, err := tx.Query(ctx, `
		SELECT id, state
		FROM tasks
		WHERE lease_expires IS NOT NULL AND lease_expires <= $1
		ORDER BY lease_expires ASC, id ASC
		FOR UPDATE SKIP LOCKED`,
		now,
	)
	if err != nil {
		return nil, toContractErr(err)
	}

	type expRow struct {
		id    c.TaskID
		state c.TaskState
	}
	var candidates []expRow
	for rows.Next() {
		var id, st string
		if err := rows.Scan(&id, &st); err != nil {
			rows.Close()
			return nil, toContractErr(err)
		}
		candidates = append(candidates, expRow{id: c.TaskID(id), state: c.TaskState(st)})
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, toContractErr(err)
	}
	rows.Close()

	var affected []c.TaskID
	for _, cand := range candidates {
		next, ok := c.OnLeaseExpiry(cand.state)
		if !ok {
			continue
		}
		if next == c.TaskQueued {
			_, err = tx.Exec(ctx, `
				UPDATE tasks
				SET state = 'queued',
				    assigned = NULL,
				    lease_holder = NULL,
				    lease_expires = NULL,
				    updated_at = $2
				WHERE id = $1`,
				string(cand.id), now,
			)
		} else {
			resBytes, mErr := json.Marshal(c.TaskResult{
				Error: c.Errorf(c.CodeOutcomeUnknown, "machine lost lease while task was %s", cand.state),
			})
			if mErr != nil {
				return nil, c.Errorf(c.CodeInternal, "marshal expiry result: %v", mErr)
			}
			_, err = tx.Exec(ctx, `
				UPDATE tasks
				SET state = $2,
				    lease_holder = NULL,
				    lease_expires = NULL,
				    result_json = $3,
				    updated_at = $4
				WHERE id = $1`,
				string(cand.id), string(next), resBytes, now,
			)
		}
		if err != nil {
			return nil, toContractErr(err)
		}
		affected = append(affected, cand.id)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, toContractErr(err)
	}
	return affected, nil
}

func (s *pgStore) diagnoseLeaseFailure(ctx context.Context, m c.MachineID, id c.TaskID, epoch int64, to c.TaskState, now time.Time) error {
	var (
		state   string
		holder  *string
		curEp   int64
		expires *time.Time
	)
	err := s.pool.QueryRow(ctx,
		`SELECT state, lease_holder, lease_epoch, lease_expires FROM tasks WHERE id = $1`,
		string(id)).Scan(&state, &holder, &curEp, &expires)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.Errorf(c.CodeNotFound, "task %s", id)
		}
		return toContractErr(err)
	}
	if holder == nil || *holder != string(m) || curEp != epoch || expires == nil || !expires.UTC().After(now) {
		return c.Errorf(c.CodeLeaseLost, "machine %s epoch %d does not hold task %s", m, epoch, id)
	}
	return c.Errorf(c.CodeConflict, "illegal transition %s -> %s", state, to)
}

func legalPredecessors(to c.TaskState) []string {
	var out []string
	for from, targets := range c.TaskTransitions {
		if slices.Contains(targets, to) {
			out = append(out, string(from))
		}
	}
	return out
}
