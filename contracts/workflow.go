package contracts

import (
	"context"
	"fmt"
	"strings"
	"time"
)

const (
	MaxWorkflowSteps        = 20
	DefaultWorkflowMaxLoops = 3
	MaxWorkflowLoops        = 5
	MaxWorkflowSpecBytes    = 32 << 10
	WorkflowVerdictPrefix   = "MESH_VERDICT:"
)

// WorkflowStepRole classifies what one step in a compiled cloud workflow does.
type WorkflowStepRole string

const (
	StepPlan        WorkflowStepRole = "plan"
	StepOrchestrate WorkflowStepRole = "orchestrate"
	StepImplement   WorkflowStepRole = "implement"
	StepReview      WorkflowStepRole = "review"
	StepCustom      WorkflowStepRole = "custom"
)

// WorkflowStep defines one declarative step in a user's long-task preference workflow.
type WorkflowStep struct {
	ID             string           `json:"id"`
	Role           WorkflowStepRole `json:"role,omitempty"`
	Machine        string           `json:"machine,omitempty"` // alias, name, or MachineID; empty = scheduler picks
	Client         string           `json:"client,omitempty"`
	Model          string           `json:"model,omitempty"`
	Effort         string           `json:"effort,omitempty"`
	PromptTemplate string           `json:"prompt_template,omitempty"`
	PassChangeset  bool             `json:"pass_changeset,omitempty"`
	OnSuccess      string           `json:"on_success,omitempty"` // next step ID or "done"
	OnRevise       string           `json:"on_revise,omitempty"`  // loop-back step ID when review verdict == revise
	OnFailure      string           `json:"on_failure,omitempty"` // fallback step ID or "abort"
}

// WorkflowSpec is the structured preference specification authored by an authority agent.
type WorkflowSpec struct {
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	EntryStep   string         `json:"entry_step,omitempty"`
	MaxLoops    int            `json:"max_loops,omitempty"`
	MaxSteps    int            `json:"max_steps,omitempty"`
	Steps       []WorkflowStep `json:"steps"`
}

// CompiledHook is one compiled event->next_step edge executed deterministically by the cloud.
type CompiledHook struct {
	FromStep string `json:"from_step"`
	OnEvent  string `json:"on_event"` // "succeeded" | "revise" | "failed"
	ToStep   string `json:"to_step"`  // step_id | "done" | "abort"
}

// WorkflowRecord is a persisted user workflow and its compiled hook graph.
type WorkflowRecord struct {
	ID          WorkflowID     `json:"id"`
	UserID      UserID         `json:"user_id"`
	Name        string         `json:"name"`
	Description string         `json:"description,omitempty"`
	Spec        WorkflowSpec   `json:"spec"`
	Hooks       []CompiledHook `json:"hooks"`
	CreatedAt   time.Time      `json:"created_at"`
	UpdatedAt   time.Time      `json:"updated_at"`
}

type WorkflowRunState string

const (
	WorkflowRunRunning   WorkflowRunState = "running"
	WorkflowRunSucceeded WorkflowRunState = "succeeded"
	WorkflowRunFailed    WorkflowRunState = "failed"
	WorkflowRunCancelled WorkflowRunState = "cancelled"
)

func (s WorkflowRunState) Terminal() bool {
	return s == WorkflowRunSucceeded || s == WorkflowRunFailed || s == WorkflowRunCancelled
}

// WorkflowStepRun records one dispatched task execution of a workflow step.
type WorkflowStepRun struct {
	Seq        int         `json:"seq"`
	StepID     string      `json:"step_id"`
	TaskID     TaskID      `json:"task_id"`
	MachineID  MachineID   `json:"machine_id,omitempty"`
	Client     string      `json:"client,omitempty"`
	Model      string      `json:"model,omitempty"`
	Effort     string      `json:"effort,omitempty"`
	State      TaskState   `json:"state"`
	Summary    string      `json:"summary,omitempty"`
	Changeset  ChangesetID `json:"changeset,omitempty"`
	Verdict    string      `json:"verdict,omitempty"`
	Feedback   string      `json:"feedback,omitempty"`
	StartedAt  time.Time   `json:"started_at"`
	FinishedAt *time.Time  `json:"finished_at,omitempty"`
}

// WorkflowRun represents one live or completed execution of a WorkflowRecord.
type WorkflowRun struct {
	ID            WorkflowRunID     `json:"id"`
	WorkflowID    WorkflowID        `json:"workflow_id"`
	WorkflowName  string            `json:"workflow_name"`
	UserID        UserID            `json:"user_id"`
	ProjectID     ProjectID         `json:"project_id"`
	UserPrompt    string            `json:"user_prompt"`
	State         WorkflowRunState  `json:"state"`
	CurrentStep   string            `json:"current_step,omitempty"`
	CurrentTaskID TaskID            `json:"current_task_id,omitempty"`
	StepCount     int               `json:"step_count"`
	LoopCount     int               `json:"loop_count"`
	HeadChangeset ChangesetID       `json:"head_changeset,omitempty"`
	Outputs       map[string]string `json:"outputs,omitempty"`
	LastFeedback  string            `json:"last_feedback,omitempty"`
	FinalSummary  string            `json:"final_summary,omitempty"`
	Error         string            `json:"error,omitempty"`
	StepRuns      []WorkflowStepRun `json:"step_runs,omitempty"`
	CreatedAt     time.Time         `json:"created_at"`
	UpdatedAt     time.Time         `json:"updated_at"`
}

// WorkflowService manages saved long-task workflows and deterministic cloud hook execution.
type WorkflowService interface {
	Save(ctx context.Context, user UserID, spec WorkflowSpec) (WorkflowRecord, error)
	Get(ctx context.Context, user UserID, name string) (WorkflowRecord, error)
	List(ctx context.Context, user UserID) ([]WorkflowRecord, error)
	Delete(ctx context.Context, user UserID, name string) error
	StartRun(ctx context.Context, user UserID, workflowName string, project ProjectID, prompt string) (WorkflowRun, error)
	GetRun(ctx context.Context, user User, id WorkflowRunID) (WorkflowRun, error)
	CancelRun(ctx context.Context, user User, id WorkflowRunID) error
	OnTaskTerminal(ctx context.Context, task Task) error
}

// FormatWorkflowTopology renders a concise human-readable hook graph for IM and tool responses.
func FormatWorkflowTopology(rec WorkflowRecord) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Workflow %q (%s) entry=%s max_loops=%d max_steps=%d",
		rec.Name, rec.ID, rec.Spec.EntryStep, rec.Spec.MaxLoops, rec.Spec.MaxSteps)
	if rec.Description != "" {
		fmt.Fprintf(&b, "\nDesc: %s", rec.Description)
	}
	for i, s := range rec.Spec.Steps {
		target := s.Machine
		if target == "" {
			target = "auto"
		}
		client := s.Client
		if client == "" {
			client = "auto"
		}
		model := s.Model
		if model == "" {
			model = "default"
		}
		effort := s.Effort
		if effort == "" {
			effort = "default"
		}
		fmt.Fprintf(&b, "\n%d. [%s] role=%s -> %s / %s / %s (eft=%s) | ok->%s",
			i+1, s.ID, s.Role, target, client, model, effort, s.OnSuccess)
		if s.OnRevise != "" {
			fmt.Fprintf(&b, " revise->%s", s.OnRevise)
		}
		if s.OnFailure != "" {
			fmt.Fprintf(&b, " fail->%s", s.OnFailure)
		}
	}
	return b.String()
}
