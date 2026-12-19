package workflow

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"text/template"
	"unicode/utf8"

	c "github.com/machine-mesh/mesh/contracts"
)

func (s *Service) Save(ctx context.Context, userID c.UserID, spec c.WorkflowSpec) (c.WorkflowRecord, error) {
	user, err := s.deps.Dir.User(ctx, userID)
	if err != nil {
		return c.WorkflowRecord{}, err
	}
	if user.Disabled {
		return c.WorkflowRecord{}, c.Errorf(c.CodeDenied, "user disabled")
	}
	machines, err := s.deps.Dir.Machines(ctx)
	if err != nil {
		return c.WorkflowRecord{}, err
	}
	normSpec, hooks, err := CompileWorkflow(spec, user, machines)
	if err != nil {
		return c.WorkflowRecord{}, err
	}
	now := s.now()
	rec := c.WorkflowRecord{
		ID:          c.NewWorkflowID(),
		UserID:      userID,
		Name:        normSpec.Name,
		Description: normSpec.Description,
		Spec:        normSpec,
		Hooks:       hooks,
		CreatedAt:   now,
		UpdatedAt:   now,
	}
	return s.store.SaveWorkflow(ctx, rec)
}

func (s *Service) Get(ctx context.Context, userID c.UserID, name string) (c.WorkflowRecord, error) {
	return s.store.GetWorkflow(ctx, userID, strings.TrimSpace(name))
}

func (s *Service) List(ctx context.Context, userID c.UserID) ([]c.WorkflowRecord, error) {
	return s.store.ListWorkflows(ctx, userID)
}

func (s *Service) Delete(ctx context.Context, userID c.UserID, name string) error {
	return s.store.DeleteWorkflow(ctx, userID, strings.TrimSpace(name))
}

func (s *Service) StartRun(ctx context.Context, userID c.UserID, workflowName string, project c.ProjectID, prompt string) (c.WorkflowRun, error) {
	prompt = strings.TrimSpace(prompt)
	if prompt == "" {
		return c.WorkflowRun{}, c.Errorf(c.CodeInvalidArgument, "prompt is required")
	}
	user, err := s.deps.Dir.User(ctx, userID)
	if err != nil {
		return c.WorkflowRun{}, err
	}
	if user.Disabled {
		return c.WorkflowRun{}, c.Errorf(c.CodeDenied, "user disabled")
	}
	active, err := s.store.CountActiveRuns(ctx, userID)
	if err != nil {
		return c.WorkflowRun{}, err
	}
	if active >= c.DefaultUserQuota {
		return c.WorkflowRun{}, c.Errorf(c.CodeQuotaExceeded, "active workflow runs %d reached quota %d", active, c.DefaultUserQuota)
	}

	rec, err := s.store.GetWorkflow(ctx, userID, strings.TrimSpace(workflowName))
	if err != nil {
		return c.WorkflowRun{}, err
	}
	entry, ok := findStep(rec.Spec, rec.Spec.EntryStep)
	if !ok {
		return c.WorkflowRun{}, c.Errorf(c.CodeInternal, "entry step %q missing in workflow %q", rec.Spec.EntryStep, rec.Name)
	}
	if project == "" {
		project = "default"
	}

	now := s.now()
	run := c.WorkflowRun{
		ID:           c.NewWorkflowRunID(),
		WorkflowID:   rec.ID,
		WorkflowName: rec.Name,
		UserID:       userID,
		ProjectID:    project,
		UserPrompt:   prompt,
		State:        c.WorkflowRunRunning,
		CurrentStep:  entry.ID,
		StepCount:    1,
		Outputs:      make(map[string]string),
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	stepRun := c.WorkflowStepRun{
		Seq:       1,
		StepID:    entry.ID,
		MachineID: c.MachineID(entry.Machine),
		Client:    entry.Client,
		Model:     entry.Model,
		Effort:    entry.Effort,
		State:     c.TaskQueued,
		StartedAt: now,
	}
	if err := s.store.CreateRun(ctx, run, stepRun); err != nil {
		return c.WorkflowRun{}, err
	}

	task, err := s.submitStepTask(ctx, run, c.WorkflowStep{}, entry, "")
	if err != nil {
		_, _, _ = s.store.FinishRun(ctx, run.ID, c.WorkflowRunFailed, 0, "", err.Error(), s.now())
		return c.WorkflowRun{}, err
	}
	_ = s.store.AttachStepTask(ctx, run.ID, 1, task, s.now())
	if s.deps.OnTaskSubmitted != nil {
		s.deps.OnTaskSubmitted(ctx, task)
	}
	run.CurrentTaskID = task.ID
	s.emitProgress(ctx, run.ID, fmt.Sprintf("Workflow %s (%s) [running] step 1/%d (%s) -> %s",
		rec.Name, run.ID, rec.Spec.MaxSteps, entry.ID, task.ID))
	return s.store.GetRun(ctx, run.ID)
}

func (s *Service) GetRun(ctx context.Context, user c.User, id c.WorkflowRunID) (c.WorkflowRun, error) {
	run, err := s.store.GetRun(ctx, id)
	if err != nil {
		return c.WorkflowRun{}, err
	}
	if user.Role != c.RoleAdmin && run.UserID != user.ID {
		return c.WorkflowRun{}, c.Errorf(c.CodeDenied, "workflow run belongs to another user")
	}
	return run, nil
}

func (s *Service) CancelRun(ctx context.Context, user c.User, id c.WorkflowRunID) error {
	run, err := s.GetRun(ctx, user, id)
	if err != nil {
		return err
	}
	if run.State.Terminal() {
		return nil
	}
	curTask := run.CurrentTaskID
	_, transitioned, err := s.store.FinishRun(ctx, id, c.WorkflowRunCancelled, run.LoopCount, "", "cancelled by user", s.now())
	if err != nil {
		return err
	}
	if curTask != "" {
		before, _ := s.deps.Tasks.Get(ctx, curTask)
		// Best-effort: the underlying task may have just finished before cancellation reached it.
		_ = s.deps.Tasks.Cancel(ctx, curTask, user)
		if s.deps.OnTaskCancelled != nil && before.Assigned != "" {
			s.deps.OnTaskCancelled(ctx, before)
		}
	}
	if transitioned {
		s.emitProgress(ctx, id, fmt.Sprintf("Workflow %s (%s) [cancelled]", run.WorkflowName, id))
	}
	return nil
}

func taskSummary(task c.Task) string {
	if task.Result != nil && task.Result.Summary != "" {
		return task.Result.Summary
	}
	return ""
}

func taskChangeset(task c.Task) c.ChangesetID {
	if task.Result != nil && task.Result.Changeset != "" {
		return task.Result.Changeset
	}
	return task.HeadChangeset
}

func taskMachine(task c.Task) c.MachineID {
	if task.Lease != nil && task.Lease.Holder != "" {
		return task.Lease.Holder
	}
	return task.TargetMachine
}

func taskErrorText(task c.Task, stepID string) string {
	if task.Result != nil {
		if task.Result.Error != nil && task.Result.Error.Message != "" {
			return task.Result.Error.Message
		}
		if task.Result.Summary != "" {
			return task.Result.Summary
		}
	}
	return fmt.Sprintf("step %s %s", stepID, task.State)
}

func (s *Service) OnTaskTerminal(ctx context.Context, task c.Task) error {
	if task.WorkflowRunID == "" {
		return nil
	}
	summary := taskSummary(task)
	verdict, feedback, hasVerdict := ParseReviewVerdict(summary)
	if !hasVerdict {
		verdict = ""
		feedback = ""
	}
	run, rec, processed, err := s.store.RecordStepTerminal(ctx, task.WorkflowRunID, task, verdict, feedback, s.now())
	if err != nil || !processed {
		return err
	}
	curStep, ok := findStep(rec.Spec, run.CurrentStep)
	if !ok {
		_, _, _ = s.store.FinishRun(ctx, run.ID, c.WorkflowRunFailed, run.LoopCount, "", "workflow step definition missing", s.now())
		return c.Errorf(c.CodeInternal, "workflow step %q missing", run.CurrentStep)
	}

	target, loopCount, errMsg := resolveTransition(curStep, task, verdict, hasVerdict, run.LoopCount, rec.Spec.MaxLoops)
	if errMsg != "" {
		_, transitioned, _ := s.store.FinishRun(ctx, run.ID, c.WorkflowRunFailed, loopCount, "", errMsg, s.now())
		if transitioned {
			s.emitProgress(ctx, run.ID, fmt.Sprintf("Workflow %s (%s) [failed] step=%s: %s", rec.Name, run.ID, curStep.ID, errMsg))
		}
		return nil
	}
	if target == "done" {
		_, transitioned, err := s.store.FinishRun(ctx, run.ID, c.WorkflowRunSucceeded, loopCount, summary, "", s.now())
		if err == nil && transitioned {
			s.emitProgress(ctx, run.ID, fmt.Sprintf("Workflow %s (%s) [succeeded] steps=%d changeset=%s\nsummary=%s",
				rec.Name, run.ID, run.StepCount, run.HeadChangeset, summary))
		}
		return err
	}
	if target == "" || target == "abort" {
		errText := taskErrorText(task, curStep.ID)
		_, transitioned, err := s.store.FinishRun(ctx, run.ID, c.WorkflowRunFailed, loopCount, summary, errText, s.now())
		if err == nil && transitioned {
			s.emitProgress(ctx, run.ID, fmt.Sprintf("Workflow %s (%s) [failed] step=%s error=%s",
				rec.Name, run.ID, curStep.ID, errText))
		}
		return err
	}

	nextSeq := run.StepCount + 1
	if nextSeq > rec.Spec.MaxSteps {
		errText := fmt.Sprintf("workflow exceeded max_steps=%d", rec.Spec.MaxSteps)
		_, transitioned, _ := s.store.FinishRun(ctx, run.ID, c.WorkflowRunFailed, loopCount, "", errText, s.now())
		if transitioned {
			s.emitProgress(ctx, run.ID, fmt.Sprintf("Workflow %s (%s) [failed] %s", rec.Name, run.ID, errText))
		}
		return nil
	}
	nextStep, ok := findStep(rec.Spec, target)
	if !ok {
		errText := fmt.Sprintf("next step %q not found", target)
		_, transitioned, _ := s.store.FinishRun(ctx, run.ID, c.WorkflowRunFailed, loopCount, "", errText, s.now())
		if transitioned {
			s.emitProgress(ctx, run.ID, fmt.Sprintf("Workflow %s (%s) [failed] %s", rec.Name, run.ID, errText))
		}
		return nil
	}

	now := s.now()
	nextStepRun := c.WorkflowStepRun{
		Seq:       nextSeq,
		StepID:    nextStep.ID,
		MachineID: c.MachineID(nextStep.Machine),
		Client:    nextStep.Client,
		Model:     nextStep.Model,
		Effort:    nextStep.Effort,
		State:     c.TaskQueued,
		StartedAt: now,
	}
	run, err = s.store.AdvanceRun(ctx, run.ID, nextStep.ID, nextSeq, loopCount, nextStepRun, now)
	if err != nil {
		return err
	}

	nextTask, err := s.submitStepTask(ctx, run, curStep, nextStep, summary)
	if err != nil {
		_, transitioned, _ := s.store.FinishRun(ctx, run.ID, c.WorkflowRunFailed, loopCount, "", err.Error(), s.now())
		if transitioned {
			s.emitProgress(ctx, run.ID, fmt.Sprintf("Workflow %s (%s) [failed] dispatch %s: %s",
				rec.Name, run.ID, nextStep.ID, err.Error()))
		}
		return err
	}
	_ = s.store.AttachStepTask(ctx, run.ID, nextSeq, nextTask, s.now())
	if s.deps.OnTaskSubmitted != nil {
		s.deps.OnTaskSubmitted(ctx, nextTask)
	}
	s.emitProgress(ctx, run.ID, fmt.Sprintf("Workflow %s (%s) [running] step %d/%d (%s) -> %s",
		rec.Name, run.ID, nextSeq, rec.Spec.MaxSteps, nextStep.ID, nextTask.ID))
	return nil
}

func resolveTransition(step c.WorkflowStep, task c.Task, verdict string, hasVerdict bool, loopCount, maxLoops int) (target string, nextLoops int, errMsg string) {
	if task.State != c.TaskSucceeded {
		return step.OnFailure, loopCount, ""
	}
	if hasVerdict && verdict == "revise" && step.OnRevise != "" {
		nextLoops = loopCount + 1
		if nextLoops > maxLoops {
			return "", nextLoops, fmt.Sprintf("workflow exceeded max_loops=%d on step %s", maxLoops, step.ID)
		}
		return step.OnRevise, nextLoops, ""
	}
	return step.OnSuccess, loopCount, ""
}

func findStep(spec c.WorkflowSpec, id string) (c.WorkflowStep, bool) {
	for _, s := range spec.Steps {
		if s.ID == id {
			return s, true
		}
	}
	return c.WorkflowStep{}, false
}

func (s *Service) submitStepTask(ctx context.Context, run c.WorkflowRun, prevStep, step c.WorkflowStep, prevSummary string) (c.Task, error) {
	prompt, err := renderStepPrompt(run, step, prevSummary)
	if err != nil {
		return c.Task{}, err
	}
	var baseCS c.ChangesetID
	if run.HeadChangeset != "" && (step.PassChangeset || prevStep.PassChangeset) {
		baseCS = run.HeadChangeset
	}
	return s.deps.Tasks.Submit(ctx, c.SubmitRequest{
		CreatedBy:      run.UserID,
		Project:        run.ProjectID,
		TargetMachine:  c.MachineID(step.Machine),
		Client:         step.Client,
		Model:          step.Model,
		Effort:         step.Effort,
		BaseChangeset:  baseCS,
		Prompt:         prompt,
		Source:         c.SourceHookWorker,
		WorkflowRunID:  run.ID,
		WorkflowStepID: step.ID,
	})
}

type promptData struct {
	UserPrompt    string
	PrevSummary   string
	StepOutputs   map[string]string
	Feedback      string
	HeadChangeset string
	LoopCount     int
	StepCount     int
}

func renderStepPrompt(run c.WorkflowRun, step c.WorkflowStep, prevSummary string) (string, error) {
	data := promptData{
		UserPrompt:    run.UserPrompt,
		PrevSummary:   prevSummary,
		StepOutputs:   run.Outputs,
		Feedback:      run.LastFeedback,
		HeadChangeset: string(run.HeadChangeset),
		LoopCount:     run.LoopCount,
		StepCount:     run.StepCount,
	}
	var body string
	if strings.TrimSpace(step.PromptTemplate) != "" {
		tmpl, err := template.New(step.ID).Option("missingkey=zero").Parse(step.PromptTemplate)
		if err != nil {
			return "", c.Errorf(c.CodeInvalidArgument, "step %q prompt_template parse error: %v", step.ID, err)
		}
		var buf bytes.Buffer
		if err := tmpl.Execute(&buf, data); err != nil {
			return "", c.Errorf(c.CodeInvalidArgument, "step %q prompt_template execute error: %v", step.ID, err)
		}
		body = strings.TrimSpace(buf.String())
	} else {
		body = defaultStepPrompt(step, data)
	}
	if step.Role == c.StepReview || step.OnRevise != "" {
		body += "\n\nWhen your review is complete, end your final message with a single line in exact JSON format:\n" +
			c.WorkflowVerdictPrefix + ` {"verdict":"approve"|"revise","feedback":"concise actionable review notes"}`
	}
	return truncateUTF8(body, c.MaxPromptBytes), nil
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func defaultStepPrompt(step c.WorkflowStep, data promptData) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Workflow Step: %s (role: %s)\n\nOriginal Request:\n%s", step.ID, step.Role, data.UserPrompt)
	if data.PrevSummary != "" {
		fmt.Fprintf(&b, "\n\nPrevious Step Output:\n%s", data.PrevSummary)
	}
	if data.Feedback != "" {
		fmt.Fprintf(&b, "\n\nLatest Review Feedback:\n%s", data.Feedback)
	}
	if data.HeadChangeset != "" {
		fmt.Fprintf(&b, "\n\nBase Changeset: %s", data.HeadChangeset)
	}
	return b.String()
}

func (s *Service) emitProgress(ctx context.Context, runID c.WorkflowRunID, text string) {
	if s.deps.OnProgress != nil {
		s.deps.OnProgress(ctx, runID, text)
	}
}
