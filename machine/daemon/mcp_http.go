package daemon

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

func (d *Daemon) startMCPServer() (func(), error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "listen mcp http: %v", err)
	}
	baseURL := "http://" + ln.Addr().String()
	d.mu.Lock()
	d.mcpBaseURL = baseURL
	d.mu.Unlock()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /mcp/{taskID}", d.handleMCPHTTP)
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	return func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}, nil
}

func (d *Daemon) taskMCPURL(taskID c.TaskID) string {
	d.mu.Lock()
	base := d.mcpBaseURL
	d.mu.Unlock()
	if base == "" {
		return ""
	}
	return base + "/mcp/" + string(taskID)
}

func (d *Daemon) handleMCPHTTP(w http.ResponseWriter, r *http.Request) {
	taskID := c.TaskID(r.PathValue("taskID"))
	d.mu.Lock()
	at := d.tasks[taskID]
	d.mu.Unlock()
	if at == nil {
		writeRPCError(w, json.RawMessage("null"), -32001, "unknown or inactive task")
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 2<<20))
	if err != nil {
		writeRPCError(w, json.RawMessage("null"), -32700, "read error")
		return
	}
	var req rpcRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeRPCError(w, json.RawMessage("null"), -32700, "parse error")
		return
	}
	if strings.HasPrefix(req.Method, "notifications/") || len(req.ID) == 0 || string(req.ID) == "null" {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	switch req.Method {
	case "initialize":
		writeRPCResult(w, req.ID, map[string]any{
			"protocolVersion": "2024-11-05",
			"capabilities":    map[string]any{"tools": map[string]any{}},
			"serverInfo": map[string]any{
				"name":    "meshagent",
				"version": d.cfg.AgentVersion,
			},
		})
	case "ping":
		writeRPCResult(w, req.ID, map[string]any{})
	case "tools/list":
		writeRPCResult(w, req.ID, map[string]any{
			"tools": c.ToolSpecs,
		})
	case "tools/call":
		var params struct {
			Name      string          `json:"name"`
			Arguments json.RawMessage `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &params); err != nil || params.Name == "" {
			writeRPCError(w, req.ID, -32602, "invalid tools/call params")
			return
		}
		res, err := d.execTaskTool(r.Context(), at, params.Name, params.Arguments)
		if err != nil {
			res = &c.ToolResult{
				Content: []c.ToolContent{{Type: "text", Text: err.Error()}},
				IsError: true,
			}
		}
		writeRPCResult(w, req.ID, res)
	default:
		writeRPCError(w, req.ID, -32601, "method not found: "+req.Method)
	}
}

func writeRPCResult(w http.ResponseWriter, id json.RawMessage, result any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Result:  result,
	})
}

func writeRPCError(w http.ResponseWriter, id json.RawMessage, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &rpcError{Code: code, Message: msg},
	})
}
