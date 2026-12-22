package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	c "github.com/machine-mesh/mesh/contracts"
)

const taskColumns = `id, parent_id, retry_of, depth, source, workflow_run_id, workflow_step_id, im_session_id, resume_session_id, injected_context, created_by, project_id, prompt,
	target_machine, required_caps, client, model, effort, assigned, base_changeset, head_changeset,
	state, lease_holder, lease_epoch, lease_expires, result_json, created_at, updated_at`

type pgStore struct {
	pool  *pgxpool.Pool
	clock c.Clock
	dir   c.Directory
	quota int
}

var _ c.TaskService = (*pgStore)(nil)

// NewPostgres returns a Postgres-backed contracts.TaskService using
// SELECT ... FOR UPDATE SKIP LOCKED and epoch-fenced leases.
func NewPostgres(pool *pgxpool.Pool, clock c.Clock, dir c.Directory, cfg Config) c.TaskService {
	if clock == nil {
		clock = c.SystemClock{}
	}
	quota := cfg.UserQuota
	if quota < 0 {
		quota = 0
	}
	return &pgStore{
		pool:  pool,
		clock: clock,
		dir:   dir,
		quota: quota,
	}
}

func (s *pgStore) Submit(ctx context.Context, req c.SubmitRequest) (c.Task, error) {
	if req.Prompt == "" || len(req.Prompt) > c.MaxPromptBytes {
		return c.Task{}, c.Errorf(c.CodeInvalidArgument, "prompt must be 1..%d bytes", c.MaxPromptBytes)
	}
	if req.Project == "" {
		return c.Task{}, c.Errorf(c.CodeInvalidArgument, "project required")
	}
	creator, err := s.dir.User(ctx, req.CreatedBy)
	if err != nil {
		return c.Task{}, toContractErr(err)
	}
	var target *c.Machine
	if req.TargetMachine != "" {
		m, err := s.dir.Machine(ctx, req.TargetMachine)
		if err != nil {
			return c.Task{}, toContractErr(err)
		}
		target = &m
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return c.Task{}, toContractErr(err)
	}
	defer rollbackTx(ctx, tx)

	// Serialize top-level quota checks per user without locking the users row.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('submit:' || $1))`, string(req.CreatedBy)); err != nil {
		return c.Task{}, toContractErr(err)
	}

	depth := 0
	if req.ParentID != "" {
		parent, err := scanTask(tx.QueryRow(ctx,
			`SELECT `+taskColumns+` FROM tasks WHERE id = $1 FOR SHARE`, string(req.ParentID)))
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return c.Task{}, c.Errorf(c.CodeNotFound, "parent %s", req.ParentID)
			}
			return c.Task{}, toContractErr(err)
		}
		if parent.CreatedBy != req.CreatedBy {
			return c.Task{}, c.Errorf(c.CodeDenied, "child must inherit parent's creator")
		}
		if err := c.CheckDelegate(creator, parent, target); err != nil {
			return c.Task{}, err
		}
		depth = parent.Depth + 1
	} else if req.Source == c.SourceHookWorker {
		if err := c.CheckSubmit(creator, target, 0, 0); err != nil {
			return c.Task{}, err
		}
	} else {
		active := 0
		if s.quota > 0 {
			err := tx.QueryRow(ctx, `
				SELECT COUNT(*) FROM tasks
				WHERE created_by = $1
				  AND depth = 0
				  AND source <> 'hook_worker'
				  AND state NOT IN ('succeeded','failed','cancelled','outcome_unknown')`,
				string(creator.ID)).Scan(&active)
			if err != nil {
				return c.Task{}, toContractErr(err)
			}
		}
		if err := c.CheckSubmit(creator, target, active, s.quota); err != nil {
			return c.Task{}, err
		}
	}

	source := req.Source
	if source == "" {
		if req.ParentID != "" {
			source = c.SourceDelegate
		} else {
			source = c.SourceUser
		}
	}
	now := s.clock.Now().UTC()
	id := c.NewTaskID()
	t, err := scanTask(tx.QueryRow(ctx, `
		INSERT INTO tasks (
			id, parent_id, retry_of, depth, source, workflow_run_id, workflow_step_id, im_session_id, resume_session_id, injected_context, created_by, project_id, prompt,
			target_machine, required_caps, client, model, effort, base_changeset, head_changeset,
			state, created_at, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23)
		RETURNING `+taskColumns,
		string(id),
		nullableStr(string(req.ParentID)),
		nullableStr(string(req.RetryOf)),
		depth,
		string(source),
		string(req.WorkflowRunID),
		req.WorkflowStepID,
		string(req.IMSessionID),
		req.ResumeSessionID,
		req.InjectedContext,
		string(req.CreatedBy),
		string(req.Project),
		req.Prompt,
		nullableStr(string(req.TargetMachine)),
		nonNilStrings(req.RequiredCaps),
		req.Client,
		req.Model,
		req.Effort,
		string(req.BaseChangeset),
		string(req.BaseChangeset),
		string(c.TaskQueued),
		now,
		now,
	))
	if err != nil {
		return c.Task{}, toContractErr(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return c.Task{}, toContractErr(err)
	}
	return t, nil
}

func (s *pgStore) Get(ctx context.Context, id c.TaskID) (c.Task, error) {
	t, err := scanTask(s.pool.QueryRow(ctx, `SELECT `+taskColumns+` FROM tasks WHERE id = $1`, string(id)))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.Task{}, c.Errorf(c.CodeNotFound, "task %s", id)
		}
		return c.Task{}, toContractErr(err)
	}
	return t, nil
}

func (s *pgStore) ListByUser(ctx context.Context, user c.UserID, includeTerminal bool) ([]c.Task, error) {
	query := `SELECT ` + taskColumns + ` FROM tasks WHERE created_by = $1`
	if !includeTerminal {
		query += ` AND state NOT IN ('succeeded','failed','cancelled','outcome_unknown')`
	}
	query += ` ORDER BY created_at ASC, id ASC`

	rows, err := s.pool.Query(ctx, query, string(user))
	if err != nil {
		return nil, toContractErr(err)
	}
	defer rows.Close()

	var out []c.Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			return nil, toContractErr(err)
		}
		out = append(out, t)
	}
	if err := rows.Err(); err != nil {
		return nil, toContractErr(err)
	}
	return out, nil
}

func (s *pgStore) Cancel(ctx context.Context, id c.TaskID, by c.User) error {
	t, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	var assigned *c.Machine
	if t.Assigned != "" {
		if m, err := s.dir.Machine(ctx, t.Assigned); err == nil {
			assigned = &m
		}
	}
	if !c.CanCancel(by, t, assigned) {
		return c.Errorf(c.CodeDenied, "user %s may not cancel %s", by.ID, id)
	}
	if t.State.Terminal() {
		return c.Errorf(c.CodeConflict, "task %s already %s", id, t.State)
	}

	now := s.clock.Now().UTC()
	tag, err := s.pool.Exec(ctx, `
		UPDATE tasks
		SET state = 'cancelled',
		    lease_holder = NULL,
		    lease_expires = NULL,
		    updated_at = $2
		WHERE id = $1
		  AND state NOT IN ('succeeded','failed','cancelled','outcome_unknown')`,
		string(id), now,
	)
	if err != nil {
		return toContractErr(err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	cur, err := s.Get(ctx, id)
	if err != nil {
		return err
	}
	return c.Errorf(c.CodeConflict, "task %s already %s", id, cur.State)
}

func scanTask(row pgx.Row) (c.Task, error) {
	var (
		id, source, wfRunID, wfStepID string
		imSessID, resumeSID, injCtx   string
		createdBy, project, prompt    string
		parentID, retryOf, targetMach *string
		client, model, effort         string
		assigned, leaseHolder         *string
		baseCS, headCS, state         string
		depth                         int
		caps                          []string
		leaseEpoch                    int64
		leaseExpires                  *time.Time
		resultJSON                    []byte
		createdAt, updatedAt          time.Time
	)
	err := row.Scan(
		&id, &parentID, &retryOf, &depth, &source, &wfRunID, &wfStepID, &imSessID, &resumeSID, &injCtx, &createdBy, &project, &prompt,
		&targetMach, &caps, &client, &model, &effort, &assigned, &baseCS, &headCS,
		&state, &leaseHolder, &leaseEpoch, &leaseExpires, &resultJSON, &createdAt, &updatedAt,
	)
	if err != nil {
		return c.Task{}, err
	}
	t := c.Task{
		ID:              c.TaskID(id),
		Depth:           depth,
		Source:          c.TaskSource(source),
		WorkflowRunID:   c.WorkflowRunID(wfRunID),
		WorkflowStepID:  wfStepID,
		IMSessionID:     c.IMSessionID(imSessID),
		ResumeSessionID: resumeSID,
		InjectedContext: injCtx,
		CreatedBy:       c.UserID(createdBy),
		Project:         c.ProjectID(project),
		Prompt:          prompt,
		Client:          client,
		Model:           model,
		Effort:          effort,
		BaseChangeset:   c.ChangesetID(baseCS),
		HeadChangeset:   c.ChangesetID(headCS),
		State:           c.TaskState(state),
		CreatedAt:       createdAt.UTC(),
		UpdatedAt:       updatedAt.UTC(),
	}
	if parentID != nil {
		t.ParentID = c.TaskID(*parentID)
	}
	if retryOf != nil {
		t.RetryOf = c.TaskID(*retryOf)
	}
	if targetMach != nil {
		t.TargetMachine = c.MachineID(*targetMach)
	}
	if assigned != nil {
		t.Assigned = c.MachineID(*assigned)
	}
	if len(caps) > 0 {
		t.RequiredCaps = slices.Clone(caps)
	}
	if leaseHolder != nil && leaseExpires != nil {
		t.Lease = &c.Lease{
			Holder:    c.MachineID(*leaseHolder),
			Epoch:     leaseEpoch,
			ExpiresAt: leaseExpires.UTC(),
		}
	}
	if len(resultJSON) > 0 {
		var res c.TaskResult
		if err := json.Unmarshal(resultJSON, &res); err != nil {
			return c.Task{}, c.Errorf(c.CodeInternal, "corrupt task result")
		}
		t.Result = &res
	}
	return t, nil
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func nullableStr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func nullableBytes(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	return b
}

func nonNilStrings(ss []string) []string {
	if len(ss) == 0 {
		return []string{}
	}
	return slices.Clone(ss)
}

func rollbackTx(ctx context.Context, tx pgx.Tx) {
	// Best-effort rollback after commit or early return; error is ignored when already committed.
	_ = tx.Rollback(ctx)
}

func toContractErr(err error) error {
	if err == nil {
		return nil
	}
	var ce *c.Error
	if errors.As(err, &ce) {
		return ce
	}
	if errors.Is(err, context.Canceled) {
		return c.Errorf(c.CodeCancelled, "request cancelled")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return c.Errorf(c.CodeUnavailable, "database deadline exceeded")
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23503":
			return c.Errorf(c.CodeNotFound, "referenced entity not found")
		case "23505":
			return c.Errorf(c.CodeConflict, "resource conflict")
		case "23514":
			return c.Errorf(c.CodeInvalidArgument, "constraint violation")
		}
	}
	return c.Errorf(c.CodeInternal, "scheduler store failure")
}
