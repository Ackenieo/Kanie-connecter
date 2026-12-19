package workflow

import (
	"context"
	"maps"
	"slices"
	"sort"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

type wfStore interface {
	SaveWorkflow(ctx context.Context, rec c.WorkflowRecord) (c.WorkflowRecord, error)
	GetWorkflow(ctx context.Context, userID c.UserID, name string) (c.WorkflowRecord, error)
	ListWorkflows(ctx context.Context, userID c.UserID) ([]c.WorkflowRecord, error)
	DeleteWorkflow(ctx context.Context, userID c.UserID, name string) error
	CountActiveRuns(ctx context.Context, userID c.UserID) (int, error)
	CreateRun(ctx context.Context, run c.WorkflowRun, stepRun c.WorkflowStepRun) error
	AttachStepTask(ctx context.Context, runID c.WorkflowRunID, seq int, task c.Task, updatedAt time.Time) error
	GetRun(ctx context.Context, id c.WorkflowRunID) (c.WorkflowRun, error)
	RecordStepTerminal(ctx context.Context, runID c.WorkflowRunID, task c.Task, verdict, feedback string, finishedAt time.Time) (c.WorkflowRun, c.WorkflowRecord, bool, error)
	AdvanceRun(ctx context.Context, runID c.WorkflowRunID, nextStep string, stepCount, loopCount int, stepRun c.WorkflowStepRun, updatedAt time.Time) (c.WorkflowRun, error)
	FinishRun(ctx context.Context, runID c.WorkflowRunID, state c.WorkflowRunState, loopCount int, finalSummary, errText string, updatedAt time.Time) (c.WorkflowRun, bool, error)
}

type memStore struct {
	mu        sync.RWMutex
	workflows map[c.UserID]map[string]c.WorkflowRecord
	byID      map[c.WorkflowID]c.WorkflowRecord
	runs      map[c.WorkflowRunID]c.WorkflowRun
}

func newMemStore() *memStore {
	return &memStore{
		workflows: make(map[c.UserID]map[string]c.WorkflowRecord),
		byID:      make(map[c.WorkflowID]c.WorkflowRecord),
		runs:      make(map[c.WorkflowRunID]c.WorkflowRun),
	}
}

func cloneRecord(rec c.WorkflowRecord) c.WorkflowRecord {
	out := rec
	out.Spec.Steps = slices.Clone(rec.Spec.Steps)
	out.Hooks = slices.Clone(rec.Hooks)
	return out
}

func cloneRun(run c.WorkflowRun) c.WorkflowRun {
	out := run
	if run.Outputs != nil {
		out.Outputs = maps.Clone(run.Outputs)
	} else {
		out.Outputs = make(map[string]string)
	}
	if len(run.StepRuns) > 0 {
		out.StepRuns = make([]c.WorkflowStepRun, len(run.StepRuns))
		for i, sr := range run.StepRuns {
			if sr.FinishedAt != nil {
				t := *sr.FinishedAt
				sr.FinishedAt = &t
			}
			out.StepRuns[i] = sr
		}
	}
	return out
}

func (m *memStore) SaveWorkflow(_ context.Context, rec c.WorkflowRecord) (c.WorkflowRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	byName, ok := m.workflows[rec.UserID]
	if !ok {
		byName = make(map[string]c.WorkflowRecord)
		m.workflows[rec.UserID] = byName
	}
	if existing, exists := byName[rec.Name]; exists {
		rec.ID = existing.ID
		rec.CreatedAt = existing.CreatedAt
	}
	stored := cloneRecord(rec)
	byName[rec.Name] = stored
	m.byID[stored.ID] = stored
	return cloneRecord(stored), nil
}

func (m *memStore) GetWorkflow(_ context.Context, userID c.UserID, name string) (c.WorkflowRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	rec, ok := m.workflows[userID][name]
	if !ok {
		return c.WorkflowRecord{}, c.Errorf(c.CodeNotFound, "workflow %q not found", name)
	}
	return cloneRecord(rec), nil
}

func (m *memStore) ListWorkflows(_ context.Context, userID c.UserID) ([]c.WorkflowRecord, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	byName := m.workflows[userID]
	out := make([]c.WorkflowRecord, 0, len(byName))
	for _, rec := range byName {
		out = append(out, cloneRecord(rec))
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].UpdatedAt.Equal(out[j].UpdatedAt) {
			return out[i].UpdatedAt.After(out[j].UpdatedAt)
		}
		return out[i].Name < out[j].Name
	})
	return out, nil
}

func (m *memStore) DeleteWorkflow(_ context.Context, userID c.UserID, name string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	byName := m.workflows[userID]
	rec, ok := byName[name]
	if !ok {
		return c.Errorf(c.CodeNotFound, "workflow %q not found", name)
	}
	delete(byName, name)
	delete(m.byID, rec.ID)
	return nil
}

func (m *memStore) CountActiveRuns(_ context.Context, userID c.UserID) (int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	count := 0
	for _, run := range m.runs {
		if run.UserID == userID && !run.State.Terminal() {
			count++
		}
	}
	return count, nil
}

func (m *memStore) CreateRun(_ context.Context, run c.WorkflowRun, stepRun c.WorkflowStepRun) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := cloneRun(run)
	cp.StepRuns = append(cp.StepRuns, stepRun)
	m.runs[cp.ID] = cp
	return nil
}

func (m *memStore) AttachStepTask(_ context.Context, runID c.WorkflowRunID, seq int, task c.Task, updatedAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[runID]
	if !ok {
		return c.Errorf(c.CodeNotFound, "workflow run %s not found", runID)
	}
	if !run.State.Terminal() && run.CurrentTaskID == "" && run.StepCount == seq {
		run.CurrentTaskID = task.ID
	}
	for i := range run.StepRuns {
		if run.StepRuns[i].Seq == seq && run.StepRuns[i].TaskID == "" {
			run.StepRuns[i].TaskID = task.ID
			if task.TargetMachine != "" {
				run.StepRuns[i].MachineID = task.TargetMachine
			}
			if task.Client != "" {
				run.StepRuns[i].Client = task.Client
			}
			if task.Model != "" {
				run.StepRuns[i].Model = task.Model
			}
			if task.Effort != "" {
				run.StepRuns[i].Effort = task.Effort
			}
			break
		}
	}
	run.UpdatedAt = updatedAt
	m.runs[runID] = run
	return nil
}

func (m *memStore) GetRun(_ context.Context, id c.WorkflowRunID) (c.WorkflowRun, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	run, ok := m.runs[id]
	if !ok {
		return c.WorkflowRun{}, c.Errorf(c.CodeNotFound, "workflow run %s not found", id)
	}
	return cloneRun(run), nil
}

func (m *memStore) RecordStepTerminal(_ context.Context, runID c.WorkflowRunID, task c.Task, verdict, feedback string, finishedAt time.Time) (c.WorkflowRun, c.WorkflowRecord, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[runID]
	if !ok {
		return c.WorkflowRun{}, c.WorkflowRecord{}, false, c.Errorf(c.CodeNotFound, "workflow run %s not found", runID)
	}
	rec, recOK := m.byID[run.WorkflowID]
	if !recOK {
		return cloneRun(run), c.WorkflowRecord{}, false, c.Errorf(c.CodeNotFound, "workflow %s not found", run.WorkflowID)
	}
	if run.State.Terminal() {
		return cloneRun(run), cloneRecord(rec), false, nil
	}
	matchesCurrent := run.CurrentTaskID == task.ID ||
		(run.CurrentTaskID == "" && run.CurrentStep == task.WorkflowStepID)
	if !matchesCurrent || len(run.StepRuns) == 0 {
		return cloneRun(run), cloneRecord(rec), false, nil
	}
	last := &run.StepRuns[len(run.StepRuns)-1]
	if last.FinishedAt != nil {
		return cloneRun(run), cloneRecord(rec), false, nil
	}
	last.TaskID = task.ID
	if mid := taskMachine(task); mid != "" {
		last.MachineID = mid
	}
	if task.Client != "" {
		last.Client = task.Client
	}
	if task.Model != "" {
		last.Model = task.Model
	}
	if task.Effort != "" {
		last.Effort = task.Effort
	}
	summary := taskSummary(task)
	cs := taskChangeset(task)
	last.State = task.State
	last.Summary = summary
	last.Changeset = cs
	last.Verdict = verdict
	last.Feedback = feedback
	ft := finishedAt
	last.FinishedAt = &ft

	if run.Outputs == nil {
		run.Outputs = make(map[string]string)
	}
	run.Outputs[last.StepID] = summary
	if cs != "" {
		run.HeadChangeset = cs
	}
	if feedback != "" {
		run.LastFeedback = feedback
	}
	run.CurrentTaskID = ""
	run.UpdatedAt = finishedAt
	m.runs[runID] = run
	return cloneRun(run), cloneRecord(rec), true, nil
}

func (m *memStore) AdvanceRun(_ context.Context, runID c.WorkflowRunID, nextStep string, stepCount, loopCount int, stepRun c.WorkflowStepRun, updatedAt time.Time) (c.WorkflowRun, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[runID]
	if !ok {
		return c.WorkflowRun{}, c.Errorf(c.CodeNotFound, "workflow run %s not found", runID)
	}
	if run.State.Terminal() {
		return cloneRun(run), c.Errorf(c.CodeInvalidArgument, "workflow run %s already terminal", runID)
	}
	run.CurrentStep = nextStep
	run.CurrentTaskID = ""
	run.StepCount = stepCount
	run.LoopCount = loopCount
	run.UpdatedAt = updatedAt
	run.StepRuns = append(run.StepRuns, stepRun)
	m.runs[runID] = run
	return cloneRun(run), nil
}

func (m *memStore) FinishRun(_ context.Context, runID c.WorkflowRunID, state c.WorkflowRunState, loopCount int, finalSummary, errText string, updatedAt time.Time) (c.WorkflowRun, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run, ok := m.runs[runID]
	if !ok {
		return c.WorkflowRun{}, false, c.Errorf(c.CodeNotFound, "workflow run %s not found", runID)
	}
	if run.State.Terminal() {
		return cloneRun(run), false, nil
	}
	run.State = state
	run.LoopCount = loopCount
	run.CurrentTaskID = ""
	run.FinalSummary = finalSummary
	run.Error = errText
	run.UpdatedAt = updatedAt
	m.runs[runID] = run
	return cloneRun(run), true, nil
}
