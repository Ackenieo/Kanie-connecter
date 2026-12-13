package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"io"
	"os"
	"slices"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

type ideMCPRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type ideMCPResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *ideMCPError    `json:"error,omitempty"`
}

type ideMCPError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type ideToolSpec struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
}

var ideToolSpecs = []ideToolSpec{
	{
		Name:        "mesh_machine_list",
		Description: "List machines connected to Machine Mesh, including online status and capabilities (e.g. cli:opencode, cli:codex, cli:agy).",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"online_only":{"type":"boolean"},"capability":{"type":"string"}}}`),
	},
	{
		Name:        "mesh_task_submit",
		Description: "Submit a task to Machine Mesh. Optionally target a specific machine or required capabilities.",
		InputSchema: json.RawMessage(`{"type":"object","required":["prompt"],"properties":{"prompt":{"type":"string"},"user":{"type":"string"},"project":{"type":"string"},"machine":{"type":"string"},"required_caps":{"type":"array","items":{"type":"string"}},"base_changeset":{"type":"string"}}}`),
	},
	{
		Name:        "mesh_task_status",
		Description: "Get task state, head_changeset, summary, and incremental events. Use wait_s (up to 60) to long-poll for completion.",
		InputSchema: json.RawMessage(`{"type":"object","required":["task"],"properties":{"task":{"type":"string"},"cursor":{"type":"integer","minimum":0},"wait_s":{"type":"integer","minimum":0,"maximum":60}}}`),
	},
	{
		Name:        "mesh_task_cancel",
		Description: "Cancel a running or queued Machine Mesh task and terminate its remote process tree.",
		InputSchema: json.RawMessage(`{"type":"object","required":["task"],"properties":{"task":{"type":"string"},"user":{"type":"string"}}}`),
	},
	{
		Name:        "mesh_milestone_tag",
		Description: "Create an immutable milestone tag pointing to a task changeset.",
		InputSchema: json.RawMessage(`{"type":"object","required":["project","changeset","name"],"properties":{"project":{"type":"string"},"changeset":{"type":"string"},"name":{"type":"string"}}}`),
	},
	{
		Name:        "mesh_milestone_promote",
		Description: "Promote a verified changeset to a protected target branch (e.g. main).",
		InputSchema: json.RawMessage(`{"type":"object","required":["project","changeset"],"properties":{"project":{"type":"string"},"changeset":{"type":"string"},"target":{"type":"string"},"user":{"type":"string"}}}`),
	},
}

type ideMCPServer struct {
	cl          *Client
	defaultUser c.UserID
}

func runMCPServe(ctx context.Context, cl *Client, opts *globalOpts, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("mcp-serve", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	defaultUser := fs.String("default-user", envOr("MESH_DEFAULT_USER", ""), "default user id for submitted tasks")
	if err := fs.Parse(args); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "%v", err)
	}
	if strings.TrimSpace(opts.token) == "" {
		if ut := strings.TrimSpace(os.Getenv("MESH_USER_TOKEN")); ut != "" {
			cl = NewClient(opts.server, ut, cl.http)
		}
	}
	srv := &ideMCPServer{
		cl:          cl,
		defaultUser: c.UserID(strings.TrimSpace(*defaultUser)),
	}
	return srv.serveStdio(ctx, os.Stdin, out)
}

func (s *ideMCPServer) serveStdio(ctx context.Context, in io.Reader, out io.Writer) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64*1024), 4<<20)
	for sc.Scan() {
		if ctx.Err() != nil {
			return nil
		}
		line := bytes.TrimSpace(sc.Bytes())
		line = bytes.TrimPrefix(line, []byte{0xEF, 0xBB, 0xBF})
		if len(line) == 0 {
			continue
		}
		resp, reply := s.handleLine(ctx, line)
		if !reply {
			continue
		}
		raw, err := json.Marshal(resp)
		if err != nil {
			continue
		}
		if _, err := out.Write(append(raw, '\n')); err != nil {
			return err
		}
	}
	return sc.Err()
}

func (s *ideMCPServer) handleLine(ctx context.Context, line []byte) (ideMCPResponse, bool) {
	var req ideMCPRequest
	if err := json.Unmarshal(line, &req); err != nil {
		return ideMCPResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &ideMCPError{Code: -32700, Message: "parse error"},
		}, true
	}
	if strings.HasPrefix(req.Method, "notifications/") || len(req.ID) == 0 || string(req.ID) == "null" {
		return ideMCPResponse{}, false
	}

	switch req.Method {
	case "initialize":
		return ideMCPResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2024-11-05",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo": map[string]any{
					"name":    "machine-mesh-ide",
					"version": "0.1.0",
				},
			},
		}, true
	case "ping":
		return ideMCPResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}, true
	case "tools/list":
		return ideMCPResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": ideToolSpecs},
		}, true
	case "tools/call":
		return s.handleToolCall(ctx, req), true
	default:
		return ideMCPResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &ideMCPError{Code: -32601, Message: "method not found: " + req.Method},
		}, true
	}
}

func (s *ideMCPServer) handleToolCall(ctx context.Context, req ideMCPRequest) ideMCPResponse {
	var params struct {
		Name      string          `json:"name"`
		Arguments json.RawMessage `json:"arguments"`
	}
	if err := json.Unmarshal(req.Params, &params); err != nil || params.Name == "" {
		return ideMCPResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &ideMCPError{Code: -32602, Message: "invalid tools/call params"},
		}
	}

	val, err := s.dispatchTool(ctx, params.Name, params.Arguments)
	if err != nil {
		return ideMCPResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: c.ToolResult{
				Content: []c.ToolContent{{Type: "text", Text: err.Error()}},
				IsError: true,
			},
		}
	}
	raw, _ := json.MarshalIndent(val, "", "  ")
	if len(raw) > c.MaxToolOutput {
		raw = raw[:c.MaxToolOutput]
	}
	return ideMCPResponse{
		JSONRPC: "2.0",
		ID:      req.ID,
		Result: c.ToolResult{
			Content: []c.ToolContent{{Type: "text", Text: string(raw)}},
		},
	}
}

func (s *ideMCPServer) dispatchTool(ctx context.Context, name string, rawArgs json.RawMessage) (any, error) {
	if len(bytes.TrimSpace(rawArgs)) == 0 {
		rawArgs = json.RawMessage("{}")
	}
	switch name {
	case "mesh_machine_list":
		var args struct {
			OnlineOnly bool   `json:"online_only"`
			Capability string `json:"capability"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "mesh_machine_list args: %v", err)
		}
		var (
			resp c.ListMachinesResponse
			err  error
		)
		if s.cl.IsUserToken() {
			resp, err = s.cl.UserMachines(ctx)
		} else {
			resp, err = s.cl.ListMachines(ctx)
		}
		if err != nil {
			return nil, err
		}
		out := make([]c.MachineStatus, 0, len(resp.Machines))
		capWant := strings.TrimSpace(args.Capability)
		for _, m := range resp.Machines {
			if args.OnlineOnly && !m.Online {
				continue
			}
			if capWant != "" && !slices.Contains(m.Capabilities, capWant) {
				continue
			}
			out = append(out, m)
		}
		return map[string]any{"machines": out}, nil

	case "mesh_task_submit":
		var args struct {
			Prompt        string   `json:"prompt"`
			User          string   `json:"user"`
			Project       string   `json:"project"`
			Machine       string   `json:"machine"`
			RequiredCaps  []string `json:"required_caps"`
			BaseChangeset string   `json:"base_changeset"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil {
			return nil, c.Errorf(c.CodeInvalidArgument, "mesh_task_submit args: %v", err)
		}
		if strings.TrimSpace(args.Prompt) == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "prompt is required")
		}
		proj := c.ProjectID(strings.TrimSpace(args.Project))
		if proj == "" {
			proj = c.NewProjectID()
		}
		req := c.SubmitRequest{
			Project:       proj,
			Prompt:        args.Prompt,
			TargetMachine: c.MachineID(strings.TrimSpace(args.Machine)),
			RequiredCaps:  args.RequiredCaps,
			BaseChangeset: c.ChangesetID(strings.TrimSpace(args.BaseChangeset)),
		}
		if s.cl.IsUserToken() {
			return s.cl.UserSubmitTask(ctx, req)
		}
		uid := s.resolveUser(args.User)
		if uid == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "user is required (pass user or set MESH_DEFAULT_USER)")
		}
		req.CreatedBy = uid
		return s.cl.SubmitTask(ctx, req)

	case "mesh_task_status":
		var args struct {
			Task   string `json:"task"`
			Cursor int    `json:"cursor"`
			WaitS  int    `json:"wait_s"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil || strings.TrimSpace(args.Task) == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "task is required")
		}
		if args.WaitS > 60 {
			args.WaitS = 60
		}
		if s.cl.IsUserToken() {
			return s.cl.UserTaskStatus(ctx, c.TaskID(strings.TrimSpace(args.Task)), args.Cursor, args.WaitS)
		}
		return s.cl.TaskStatus(ctx, c.TaskID(strings.TrimSpace(args.Task)), args.Cursor, args.WaitS)

	case "mesh_task_cancel":
		var args struct {
			Task string `json:"task"`
			User string `json:"user"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil || strings.TrimSpace(args.Task) == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "task is required")
		}
		if s.cl.IsUserToken() {
			return s.cl.UserCancelTask(ctx, c.TaskID(strings.TrimSpace(args.Task)))
		}
		uid := s.resolveUser(args.User)
		if uid == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "user is required (pass user or set MESH_DEFAULT_USER)")
		}
		return s.cl.CancelTask(ctx, c.TaskID(strings.TrimSpace(args.Task)), uid)

	case "mesh_milestone_tag":
		if s.cl.IsUserToken() {
			return nil, c.Errorf(c.CodeDenied, "%s requires a local machine session or admin/machine token", name)
		}
		var args struct {
			Project   string `json:"project"`
			Changeset string `json:"changeset"`
			Name      string `json:"name"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil || args.Project == "" || args.Changeset == "" || args.Name == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "project, changeset, and name are required")
		}
		return s.cl.TagMilestone(ctx, c.ProjectID(args.Project), c.MilestoneArgs{
			Changeset: c.ChangesetID(args.Changeset),
			Name:      args.Name,
		})

	case "mesh_milestone_promote":
		if s.cl.IsUserToken() {
			return nil, c.Errorf(c.CodeDenied, "%s requires a local machine session or admin/machine token", name)
		}
		var args struct {
			Project   string `json:"project"`
			Changeset string `json:"changeset"`
			Target    string `json:"target"`
			User      string `json:"user"`
		}
		if err := json.Unmarshal(rawArgs, &args); err != nil || args.Project == "" || args.Changeset == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "project and changeset are required")
		}
		uid := s.resolveUser(args.User)
		if uid == "" {
			return nil, c.Errorf(c.CodeInvalidArgument, "user is required (pass user or set MESH_DEFAULT_USER)")
		}
		target := strings.TrimSpace(args.Target)
		if target == "" {
			target = "main"
		}
		return s.cl.Promote(ctx, c.ProjectID(args.Project), c.PromoteRequest{
			Changeset: c.ChangesetID(args.Changeset),
			Target:    target,
			By:        uid,
		})

	default:
		return nil, c.Errorf(c.CodeInvalidArgument, "unknown tool %q", name)
	}
}

func (s *ideMCPServer) resolveUser(explicit string) c.UserID {
	if u := strings.TrimSpace(explicit); u != "" {
		return c.UserID(u)
	}
	return s.defaultUser
}
