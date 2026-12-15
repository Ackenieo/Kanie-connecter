package broker

import (
	"context"
	"encoding/json"

	c "github.com/machine-mesh/mesh/contracts"
)

func (s *Server) execWorkflowTool(ctx context.Context, user c.User, task *c.Task, tool string, raw json.RawMessage) (*c.ToolResult, error) {
	if s.deps.Workflows == nil {
		return nil, c.Errorf(c.CodeUnavailable, "workflow service not configured")
	}
	switch tool {
	case c.ToolWorkflowSave:
		var spec c.WorkflowSpec
		if err := json.Unmarshal(raw, &spec); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "invalid workflow spec arguments")
		}
		rec, err := s.deps.Workflows.Save(ctx, user.ID, spec)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(struct {
			Workflow c.WorkflowRecord `json:"workflow"`
			Topology string           `json:"topology"`
		}{
			Workflow: rec,
			Topology: c.FormatWorkflowTopology(rec),
		})

	case c.ToolWorkflowList:
		items, err := s.deps.Workflows.List(ctx, user.ID)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(map[string]any{"workflows": items})

	case c.ToolWorkflowGet:
		var args c.WorkflowRefArgs
		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "invalid workflow get arguments")
		}
		rec, err := s.deps.Workflows.Get(ctx, user.ID, args.Name)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(struct {
			Workflow c.WorkflowRecord `json:"workflow"`
			Topology string           `json:"topology"`
		}{
			Workflow: rec,
			Topology: c.FormatWorkflowTopology(rec),
		})

	case c.ToolWorkflowDelete:
		var args c.WorkflowRefArgs
		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "invalid workflow delete arguments")
		}
		if err := s.deps.Workflows.Delete(ctx, user.ID, args.Name); err != nil {
			return nil, err
		}
		return jsonToolResult(map[string]any{"deleted": args.Name})

	case c.ToolWorkflowRun:
		var args c.WorkflowRunArgs
		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "invalid workflow run arguments")
		}
		proj := c.ProjectID(args.Project)
		if proj == "" && task != nil && task.Project != "" {
			proj = task.Project
		}
		if proj == "" {
			proj = "default"
		}
		run, err := s.deps.Workflows.StartRun(ctx, user.ID, args.Name, proj, args.Prompt)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(run)

	case c.ToolWorkflowStatus:
		var args c.WorkflowStatusArgs
		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "invalid workflow status arguments")
		}
		run, err := s.deps.Workflows.GetRun(ctx, user, args.RunID)
		if err != nil {
			return nil, err
		}
		return jsonToolResult(run)

	default:
		return nil, c.Errorf(c.CodeInvalidArgument, "unsupported workflow tool %q", tool)
	}
}
