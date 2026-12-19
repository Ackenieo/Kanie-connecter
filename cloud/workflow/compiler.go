package workflow

import (
	"encoding/json"
	"regexp"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

var workflowNameRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// CompileWorkflow validates spec against user-visible machines and emits deterministic CompiledHooks.
func CompileWorkflow(spec c.WorkflowSpec, user c.User, machines []c.Machine) (c.WorkflowSpec, []c.CompiledHook, error) {
	rawSpec, err := json.Marshal(spec)
	if err != nil {
		return c.WorkflowSpec{}, nil, c.Errorf(c.CodeInvalidArgument, "invalid workflow spec: %v", err)
	}
	if len(rawSpec) > c.MaxWorkflowSpecBytes {
		return c.WorkflowSpec{}, nil, c.Errorf(c.CodeInvalidArgument, "workflow spec exceeds %d bytes", c.MaxWorkflowSpecBytes)
	}

	out := spec
	out.Name = strings.TrimSpace(out.Name)
	out.Description = strings.TrimSpace(out.Description)
	out.EntryStep = strings.TrimSpace(out.EntryStep)
	if !workflowNameRe.MatchString(out.Name) {
		return c.WorkflowSpec{}, nil, c.Errorf(c.CodeInvalidArgument, "invalid workflow name %q (must match ^[A-Za-z0-9._-]{1,64}$)", out.Name)
	}
	if len(out.Steps) == 0 || len(out.Steps) > c.MaxWorkflowSteps {
		return c.WorkflowSpec{}, nil, c.Errorf(c.CodeInvalidArgument, "workflow must define 1..%d steps", c.MaxWorkflowSteps)
	}
	if out.MaxLoops == 0 {
		out.MaxLoops = c.DefaultWorkflowMaxLoops
	}
	if out.MaxLoops < 1 || out.MaxLoops > c.MaxWorkflowLoops {
		return c.WorkflowSpec{}, nil, c.Errorf(c.CodeInvalidArgument, "max_loops must be between 1 and %d", c.MaxWorkflowLoops)
	}
	if out.MaxSteps == 0 {
		out.MaxSteps = c.MaxWorkflowSteps
	}
	if out.MaxSteps < 1 || out.MaxSteps > c.MaxWorkflowSteps {
		return c.WorkflowSpec{}, nil, c.Errorf(c.CodeInvalidArgument, "max_steps must be between 1 and %d", c.MaxWorkflowSteps)
	}

	aliases := visibleMachineAliases(user, machines)
	normalized := make([]c.WorkflowStep, len(out.Steps))
	byID := make(map[string]c.WorkflowStep, len(out.Steps))

	for i, s := range out.Steps {
		step, err := normalizeAndValidateStep(s, i, len(out.Steps), out.Steps, aliases)
		if err != nil {
			return c.WorkflowSpec{}, nil, err
		}
		if _, dup := byID[step.ID]; dup {
			return c.WorkflowSpec{}, nil, c.Errorf(c.CodeInvalidArgument, "duplicate workflow step id %q", step.ID)
		}
		normalized[i] = step
		byID[step.ID] = step
	}
	out.Steps = normalized

	if out.EntryStep == "" {
		out.EntryStep = normalized[0].ID
	}
	if _, ok := byID[out.EntryStep]; !ok {
		return c.WorkflowSpec{}, nil, c.Errorf(c.CodeInvalidArgument, "entry_step %q not found in steps", out.EntryStep)
	}

	hooks := make([]c.CompiledHook, 0, len(normalized)*3)
	for _, step := range normalized {
		if step.OnSuccess != "done" {
			if _, ok := byID[step.OnSuccess]; !ok {
				return c.WorkflowSpec{}, nil, c.Errorf(c.CodeInvalidArgument, "step %q on_success target %q not found", step.ID, step.OnSuccess)
			}
		}
		hooks = append(hooks, c.CompiledHook{
			FromStep: step.ID,
			OnEvent:  "succeeded",
			ToStep:   step.OnSuccess,
		})

		if step.OnRevise != "" {
			if _, ok := byID[step.OnRevise]; !ok {
				return c.WorkflowSpec{}, nil, c.Errorf(c.CodeInvalidArgument, "step %q on_revise target %q not found", step.ID, step.OnRevise)
			}
			hooks = append(hooks, c.CompiledHook{
				FromStep: step.ID,
				OnEvent:  "revise",
				ToStep:   step.OnRevise,
			})
		}

		if step.OnFailure != "abort" {
			if _, ok := byID[step.OnFailure]; !ok {
				return c.WorkflowSpec{}, nil, c.Errorf(c.CodeInvalidArgument, "step %q on_failure target %q not found", step.ID, step.OnFailure)
			}
		}
		hooks = append(hooks, c.CompiledHook{
			FromStep: step.ID,
			OnEvent:  "failed",
			ToStep:   step.OnFailure,
		})
	}

	if err := checkUnconditionalSuccessCycles(byID); err != nil {
		return c.WorkflowSpec{}, nil, err
	}
	return out, hooks, nil
}

func visibleMachineAliases(user c.User, machines []c.Machine) []c.MachineAlias {
	var allowed []c.Machine
	for _, m := range machines {
		if !m.Revoked && c.CanDispatch(user, m) {
			allowed = append(allowed, m)
		}
	}
	return c.AssignMachineAliases(allowed)
}

func normalizeAndValidateStep(s c.WorkflowStep, idx, total int, all []c.WorkflowStep, aliases []c.MachineAlias) (c.WorkflowStep, error) {
	s.ID = strings.TrimSpace(s.ID)
	if s.ID == "" || s.ID == "done" || s.ID == "abort" {
		return c.WorkflowStep{}, c.Errorf(c.CodeInvalidArgument, "step[%d] invalid id %q", idx, s.ID)
	}
	if s.Role == "" {
		s.Role = c.StepCustom
	}
	switch s.Role {
	case c.StepPlan, c.StepOrchestrate, c.StepImplement, c.StepReview, c.StepCustom:
	default:
		return c.WorkflowStep{}, c.Errorf(c.CodeInvalidArgument, "step %q invalid role %q", s.ID, s.Role)
	}

	s.Client = strings.ToLower(strings.TrimSpace(s.Client))
	s.Model = strings.TrimSpace(s.Model)
	if strings.TrimSpace(s.Effort) != "" {
		norm, ok := c.NormalizeEffort(s.Effort)
		if !ok {
			return c.WorkflowStep{}, c.Errorf(c.CodeInvalidArgument, "step %q unsupported effort %q", s.ID, s.Effort)
		}
		s.Effort = norm
	} else {
		s.Effort = ""
	}

	s.Machine = strings.TrimSpace(s.Machine)
	if s.Machine != "" {
		matched, ok := c.ResolveMachineAlias(aliases, s.Machine)
		if !ok {
			return c.WorkflowStep{}, c.Errorf(c.CodeNotFound, "step %q machine %q not found or not accessible", s.ID, s.Machine)
		}
		s.Machine = string(matched.Machine.ID)
		if s.Client != "" && !c.MachineSupportsClient(matched.Machine, s.Client) {
			return c.WorkflowStep{}, c.Errorf(c.CodeInvalidArgument, "step %q machine %s does not support client %q", s.ID, matched.Machine.Name, s.Client)
		}
	} else if s.Client != "" && len(aliases) > 0 {
		supported := false
		for _, a := range aliases {
			if c.MachineSupportsClient(a.Machine, s.Client) {
				supported = true
				break
			}
		}
		if !supported {
			return c.WorkflowStep{}, c.Errorf(c.CodeInvalidArgument, "step %q client %q is unavailable on visible machines", s.ID, s.Client)
		}
	}

	s.OnSuccess = strings.TrimSpace(s.OnSuccess)
	if s.OnSuccess == "" {
		if idx+1 < total {
			s.OnSuccess = all[idx+1].ID
		} else {
			s.OnSuccess = "done"
		}
	}
	s.OnRevise = strings.TrimSpace(s.OnRevise)
	s.OnFailure = strings.TrimSpace(s.OnFailure)
	if s.OnFailure == "" {
		s.OnFailure = "abort"
	}
	return s, nil
}

func checkUnconditionalSuccessCycles(byID map[string]c.WorkflowStep) error {
	// state: 0=unvisited, 1=visiting, 2=visited
	state := make(map[string]int, len(byID))
	for start := range byID {
		if state[start] == 2 {
			continue
		}
		cur := start
		var path []string
		for cur != "done" {
			if state[cur] == 1 {
				return c.Errorf(c.CodeInvalidArgument, "unconditional on_success cycle involving step %q", cur)
			}
			if state[cur] == 2 {
				break
			}
			state[cur] = 1
			path = append(path, cur)
			cur = byID[cur].OnSuccess
		}
		for _, id := range path {
			state[id] = 2
		}
	}
	return nil
}
