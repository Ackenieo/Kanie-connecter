package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	c "github.com/machine-mesh/mesh/contracts"
)

type pgStore struct {
	pool *pgxpool.Pool
}

func newPgStore(pool *pgxpool.Pool) *pgStore {
	return &pgStore{pool: pool}
}

func (p *pgStore) SaveWorkflow(ctx context.Context, rec c.WorkflowRecord) (c.WorkflowRecord, error) {
	specJSON, err := json.Marshal(rec.Spec)
	if err != nil {
		return c.WorkflowRecord{}, c.Errorf(c.CodeInvalidArgument, "marshal workflow spec: %v", err)
	}
	hooksJSON, err := json.Marshal(rec.Hooks)
	if err != nil {
		return c.WorkflowRecord{}, c.Errorf(c.CodeInvalidArgument, "marshal compiled hooks: %v", err)
	}
	var id string
	err = p.pool.QueryRow(ctx, `
		INSERT INTO user_workflows (id, user_id, name, description, trigger_mode, spec_json, compiled_json, created_at, updated_at)
		VALUES ($1, $2, $3, $4, 'manual', $5, $6, $7, $8)
		ON CONFLICT (user_id, name) DO UPDATE SET
			description = EXCLUDED.description,
			spec_json = EXCLUDED.spec_json,
			compiled_json = EXCLUDED.compiled_json,
			updated_at = EXCLUDED.updated_at
		RETURNING id, created_at`,
		string(rec.ID), string(rec.UserID), rec.Name, rec.Description,
		specJSON, hooksJSON, rec.CreatedAt, rec.UpdatedAt,
	).Scan(&id, &rec.CreatedAt)
	if err != nil {
		return c.WorkflowRecord{}, c.Errorf(c.CodeInternal, "save workflow: %v", err)
	}
	rec.ID = c.WorkflowID(id)
	return rec, nil
}

func scanWorkflowRow(row pgx.Row) (c.WorkflowRecord, error) {
	var rec c.WorkflowRecord
	var id, userID string
	var specJSON, hooksJSON []byte
	err := row.Scan(&id, &userID, &rec.Name, &rec.Description, &specJSON, &hooksJSON, &rec.CreatedAt, &rec.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.WorkflowRecord{}, c.Errorf(c.CodeNotFound, "workflow not found")
		}
		return c.WorkflowRecord{}, c.Errorf(c.CodeInternal, "scan workflow: %v", err)
	}
	rec.ID = c.WorkflowID(id)
	rec.UserID = c.UserID(userID)
	if err := json.Unmarshal(specJSON, &rec.Spec); err != nil {
		return c.WorkflowRecord{}, c.Errorf(c.CodeInternal, "decode workflow spec: %v", err)
	}
	if err := json.Unmarshal(hooksJSON, &rec.Hooks); err != nil {
		return c.WorkflowRecord{}, c.Errorf(c.CodeInternal, "decode compiled hooks: %v", err)
	}
	return rec, nil
}

func (p *pgStore) GetWorkflow(ctx context.Context, userID c.UserID, name string) (c.WorkflowRecord, error) {
	row := p.pool.QueryRow(ctx, `
		SELECT id, user_id, name, description, spec_json, compiled_json, created_at, updated_at
		FROM user_workflows WHERE user_id = $1 AND name = $2`,
		string(userID), name)
	return scanWorkflowRow(row)
}

func (p *pgStore) getWorkflowByIDTx(ctx context.Context, tx pgx.Tx, id c.WorkflowID) (c.WorkflowRecord, error) {
	row := tx.QueryRow(ctx, `
		SELECT id, user_id, name, description, spec_json, compiled_json, created_at, updated_at
		FROM user_workflows WHERE id = $1`, string(id))
	return scanWorkflowRow(row)
}

func (p *pgStore) ListWorkflows(ctx context.Context, userID c.UserID) ([]c.WorkflowRecord, error) {
	rows, err := p.pool.Query(ctx, `
		SELECT id, user_id, name, description, spec_json, compiled_json, created_at, updated_at
		FROM user_workflows WHERE user_id = $1
		ORDER BY updated_at DESC, name ASC`, string(userID))
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "list workflows: %v", err)
	}
	defer rows.Close()

	var out []c.WorkflowRecord
	for rows.Next() {
		rec, err := scanWorkflowRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, c.Errorf(c.CodeInternal, "iterate workflows: %v", err)
	}
	return out, nil
}

func (p *pgStore) DeleteWorkflow(ctx context.Context, userID c.UserID, name string) error {
	tag, err := p.pool.Exec(ctx, `DELETE FROM user_workflows WHERE user_id = $1 AND name = $2`, string(userID), name)
	if err != nil {
		return c.Errorf(c.CodeInternal, "delete workflow: %v", err)
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "workflow %q not found", name)
	}
	return nil
}

func (p *pgStore) CountActiveRuns(ctx context.Context, userID c.UserID) (int, error) {
	var count int
	err := p.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM workflow_runs
		WHERE user_id = $1 AND state = 'running'`, string(userID)).Scan(&count)
	if err != nil {
		return 0, c.Errorf(c.CodeInternal, "count active workflow runs: %v", err)
	}
	return count, nil
}

func (p *pgStore) CreateRun(ctx context.Context, run c.WorkflowRun, stepRun c.WorkflowStepRun) error {
	outputsJSON, err := json.Marshal(run.Outputs)
	if err != nil {
		outputsJSON = []byte("{}")
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return c.Errorf(c.CodeInternal, "begin create workflow run: %v", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // rollback after commit is a no-op

	_, err = tx.Exec(ctx, `
		INSERT INTO workflow_runs (
			id, workflow_id, workflow_name, user_id, project_id, user_prompt,
			state, current_step, current_task_id, step_count, loop_count,
			head_changeset, outputs_json, last_feedback, final_summary, error_text,
			created_at, updated_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)`,
		string(run.ID), string(run.WorkflowID), run.WorkflowName, string(run.UserID), string(run.ProjectID), run.UserPrompt,
		string(run.State), run.CurrentStep, string(run.CurrentTaskID), run.StepCount, run.LoopCount,
		string(run.HeadChangeset), outputsJSON, run.LastFeedback, run.FinalSummary, run.Error,
		run.CreatedAt, run.UpdatedAt,
	)
	if err != nil {
		return c.Errorf(c.CodeInternal, "insert workflow run: %v", err)
	}
	if err := insertStepRunTx(ctx, tx, run.ID, stepRun); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return c.Errorf(c.CodeInternal, "commit workflow run: %v", err)
	}
	return nil
}

func insertStepRunTx(ctx context.Context, tx pgx.Tx, runID c.WorkflowRunID, s c.WorkflowStepRun) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO workflow_step_runs (
			run_id, seq, step_id, task_id, machine_id, client, model, effort,
			state, summary, changeset, verdict, feedback, started_at, finished_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)`,
		string(runID), s.Seq, s.StepID, string(s.TaskID), string(s.MachineID), s.Client, s.Model, s.Effort,
		string(s.State), s.Summary, string(s.Changeset), s.Verdict, s.Feedback, s.StartedAt, s.FinishedAt,
	)
	if err != nil {
		return c.Errorf(c.CodeInternal, "insert workflow step run: %v", err)
	}
	return nil
}

func (p *pgStore) AttachStepTask(ctx context.Context, runID c.WorkflowRunID, seq int, task c.Task, updatedAt time.Time) error {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return c.Errorf(c.CodeInternal, "begin attach step task: %v", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	_, err = tx.Exec(ctx, `
		UPDATE workflow_runs
		SET current_task_id = $2, updated_at = $3
		WHERE id = $1 AND state = 'running' AND current_task_id = '' AND step_count = $4`,
		string(runID), string(task.ID), updatedAt, seq)
	if err != nil {
		return c.Errorf(c.CodeInternal, "attach run task: %v", err)
	}
	_, err = tx.Exec(ctx, `
		UPDATE workflow_step_runs
		SET task_id = $3,
			machine_id = COALESCE(NULLIF($4, ''), machine_id),
			client = COALESCE(NULLIF($5, ''), client),
			model = COALESCE(NULLIF($6, ''), model),
			effort = COALESCE(NULLIF($7, ''), effort)
		WHERE run_id = $1 AND seq = $2 AND task_id = ''`,
		string(runID), seq, string(task.ID), string(task.TargetMachine), task.Client, task.Model, task.Effort)
	if err != nil {
		return c.Errorf(c.CodeInternal, "attach step task: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return c.Errorf(c.CodeInternal, "commit attach step task: %v", err)
	}
	return nil
}

func scanRunRow(row pgx.Row) (c.WorkflowRun, error) {
	var run c.WorkflowRun
	var id, wfID, uid, pid, curTask, headCS, state string
	var outputsJSON []byte
	err := row.Scan(
		&id, &wfID, &run.WorkflowName, &uid, &pid, &run.UserPrompt,
		&state, &run.CurrentStep, &curTask, &run.StepCount, &run.LoopCount,
		&headCS, &outputsJSON, &run.LastFeedback, &run.FinalSummary, &run.Error,
		&run.CreatedAt, &run.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return c.WorkflowRun{}, c.Errorf(c.CodeNotFound, "workflow run not found")
		}
		return c.WorkflowRun{}, c.Errorf(c.CodeInternal, "scan workflow run: %v", err)
	}
	run.ID = c.WorkflowRunID(id)
	run.WorkflowID = c.WorkflowID(wfID)
	run.UserID = c.UserID(uid)
	run.ProjectID = c.ProjectID(pid)
	run.State = c.WorkflowRunState(state)
	run.CurrentTaskID = c.TaskID(curTask)
	run.HeadChangeset = c.ChangesetID(headCS)
	run.Outputs = make(map[string]string)
	if len(outputsJSON) > 0 {
		_ = json.Unmarshal(outputsJSON, &run.Outputs)
	}
	return run, nil
}

func loadStepRuns(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, runID c.WorkflowRunID) ([]c.WorkflowStepRun, error) {
	rows, err := q.Query(ctx, `
		SELECT seq, step_id, task_id, machine_id, client, model, effort,
		       state, summary, changeset, verdict, feedback, started_at, finished_at
		FROM workflow_step_runs WHERE run_id = $1 ORDER BY seq ASC`, string(runID))
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "query step runs: %v", err)
	}
	defer rows.Close()

	var steps []c.WorkflowStepRun
	for rows.Next() {
		var s c.WorkflowStepRun
		var tid, mid, state, cs string
		if err := rows.Scan(
			&s.Seq, &s.StepID, &tid, &mid, &s.Client, &s.Model, &s.Effort,
			&state, &s.Summary, &cs, &s.Verdict, &s.Feedback, &s.StartedAt, &s.FinishedAt,
		); err != nil {
			return nil, c.Errorf(c.CodeInternal, "scan step run: %v", err)
		}
		s.TaskID = c.TaskID(tid)
		s.MachineID = c.MachineID(mid)
		s.State = c.TaskState(state)
		s.Changeset = c.ChangesetID(cs)
		steps = append(steps, s)
	}
	if err := rows.Err(); err != nil {
		return nil, c.Errorf(c.CodeInternal, "iterate step runs: %v", err)
	}
	return steps, nil
}

func (p *pgStore) GetRun(ctx context.Context, id c.WorkflowRunID) (c.WorkflowRun, error) {
	row := p.pool.QueryRow(ctx, `
		SELECT id, workflow_id, workflow_name, user_id, project_id, user_prompt,
		       state, current_step, current_task_id, step_count, loop_count,
		       head_changeset, outputs_json, last_feedback, final_summary, error_text,
		       created_at, updated_at
		FROM workflow_runs WHERE id = $1`, string(id))
	run, err := scanRunRow(row)
	if err != nil {
		return c.WorkflowRun{}, err
	}
	steps, err := loadStepRuns(ctx, p.pool, id)
	if err != nil {
		return c.WorkflowRun{}, err
	}
	run.StepRuns = steps
	return run, nil
}

func (p *pgStore) RecordStepTerminal(ctx context.Context, runID c.WorkflowRunID, task c.Task, verdict, feedback string, finishedAt time.Time) (c.WorkflowRun, c.WorkflowRecord, bool, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return c.WorkflowRun{}, c.WorkflowRecord{}, false, c.Errorf(c.CodeInternal, "begin record step terminal: %v", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	run, err := scanRunRow(tx.QueryRow(ctx, `
		SELECT id, workflow_id, workflow_name, user_id, project_id, user_prompt,
		       state, current_step, current_task_id, step_count, loop_count,
		       head_changeset, outputs_json, last_feedback, final_summary, error_text,
		       created_at, updated_at
		FROM workflow_runs WHERE id = $1 FOR UPDATE`, string(runID)))
	if err != nil {
		return c.WorkflowRun{}, c.WorkflowRecord{}, false, err
	}
	rec, err := p.getWorkflowByIDTx(ctx, tx, run.WorkflowID)
	if err != nil {
		return run, c.WorkflowRecord{}, false, err
	}
	if run.State.Terminal() {
		return run, rec, false, nil
	}
	matchesCurrent := run.CurrentTaskID == task.ID ||
		(run.CurrentTaskID == "" && run.CurrentStep == task.WorkflowStepID)
	if !matchesCurrent {
		return run, rec, false, nil
	}

	machineID := taskMachine(task)
	summary := taskSummary(task)
	cs := taskChangeset(task)
	tag, err := tx.Exec(ctx, `
		UPDATE workflow_step_runs
		SET task_id = $3,
			machine_id = COALESCE(NULLIF($4, ''), machine_id),
			client = COALESCE(NULLIF($5, ''), client),
			model = COALESCE(NULLIF($6, ''), model),
			effort = COALESCE(NULLIF($7, ''), effort),
			state = $8, summary = $9, changeset = $10,
			verdict = $11, feedback = $12, finished_at = $13
		WHERE run_id = $1 AND seq = $2 AND finished_at IS NULL`,
		string(runID), run.StepCount, string(task.ID), string(machineID),
		task.Client, task.Model, task.Effort, string(task.State), summary, string(cs),
		verdict, feedback, finishedAt)
	if err != nil {
		return c.WorkflowRun{}, c.WorkflowRecord{}, false, c.Errorf(c.CodeInternal, "update step run terminal: %v", err)
	}
	if tag.RowsAffected() == 0 {
		return run, rec, false, nil
	}

	run.Outputs[run.CurrentStep] = summary
	if cs != "" {
		run.HeadChangeset = cs
	}
	if feedback != "" {
		run.LastFeedback = feedback
	}
	run.CurrentTaskID = ""
	run.UpdatedAt = finishedAt
	outputsJSON, _ := json.Marshal(run.Outputs)

	_, err = tx.Exec(ctx, `
		UPDATE workflow_runs
		SET current_task_id = '', head_changeset = $2, outputs_json = $3,
			last_feedback = $4, updated_at = $5
		WHERE id = $1`,
		string(runID), string(run.HeadChangeset), outputsJSON, run.LastFeedback, finishedAt)
	if err != nil {
		return c.WorkflowRun{}, c.WorkflowRecord{}, false, c.Errorf(c.CodeInternal, "update workflow run outputs: %v", err)
	}
	steps, err := loadStepRuns(ctx, tx, runID)
	if err != nil {
		return c.WorkflowRun{}, c.WorkflowRecord{}, false, err
	}
	run.StepRuns = steps

	if err := tx.Commit(ctx); err != nil {
		return c.WorkflowRun{}, c.WorkflowRecord{}, false, c.Errorf(c.CodeInternal, "commit step terminal: %v", err)
	}
	return run, rec, true, nil
}

func (p *pgStore) AdvanceRun(ctx context.Context, runID c.WorkflowRunID, nextStep string, stepCount, loopCount int, stepRun c.WorkflowStepRun, updatedAt time.Time) (c.WorkflowRun, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return c.WorkflowRun{}, c.Errorf(c.CodeInternal, "begin advance workflow run: %v", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck

	tag, err := tx.Exec(ctx, `
		UPDATE workflow_runs
		SET current_step = $2, current_task_id = '', step_count = $3, loop_count = $4, updated_at = $5
		WHERE id = $1 AND state = 'running'`,
		string(runID), nextStep, stepCount, loopCount, updatedAt)
	if err != nil {
		return c.WorkflowRun{}, c.Errorf(c.CodeInternal, "advance workflow run: %v", err)
	}
	if tag.RowsAffected() == 0 {
		return c.WorkflowRun{}, c.Errorf(c.CodeInvalidArgument, "workflow run %s is not running", runID)
	}
	if err := insertStepRunTx(ctx, tx, runID, stepRun); err != nil {
		return c.WorkflowRun{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return c.WorkflowRun{}, c.Errorf(c.CodeInternal, "commit advance workflow run: %v", err)
	}
	return p.GetRun(ctx, runID)
}

func (p *pgStore) FinishRun(ctx context.Context, runID c.WorkflowRunID, state c.WorkflowRunState, loopCount int, finalSummary, errText string, updatedAt time.Time) (c.WorkflowRun, bool, error) {
	tag, err := p.pool.Exec(ctx, `
		UPDATE workflow_runs
		SET state = $2, loop_count = $3, current_task_id = '',
			final_summary = $4, error_text = $5, updated_at = $6
		WHERE id = $1 AND state = 'running'`,
		string(runID), string(state), loopCount, finalSummary, errText, updatedAt)
	if err != nil {
		return c.WorkflowRun{}, false, c.Errorf(c.CodeInternal, "finish workflow run: %v", err)
	}
	run, getErr := p.GetRun(ctx, runID)
	if getErr != nil {
		return c.WorkflowRun{}, false, getErr
	}
	return run, tag.RowsAffected() > 0, nil
}
