package daemon

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

const (
	localEndpointFileName = "local.endpoint"
	localSecretFileName   = "local.secret"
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
	secret, err := newLocalSecret()
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "generate local mcp secret: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "listen mcp http: %v", err)
	}
	baseURL := "http://" + ln.Addr().String()
	d.mu.Lock()
	d.mcpBaseURL = baseURL
	d.localSecret = secret
	d.mu.Unlock()

	var epPath, secPath string
	if wd := strings.TrimSpace(d.cfg.WorkDir); wd != "" {
		if err := os.MkdirAll(wd, 0o700); err != nil {
			_ = ln.Close()
			return nil, c.Errorf(c.CodeInternal, "create workdir for local mcp: %v", err)
		}
		secPath = filepath.Join(wd, localSecretFileName)
		if err := writeKeyFileAtomic(secPath, []byte(secret+"\n")); err != nil {
			_ = ln.Close()
			return nil, err
		}
		epPath = filepath.Join(wd, localEndpointFileName)
		if err := writeKeyFileAtomic(epPath, []byte(baseURL+"/mcp/local\n")); err != nil {
			_ = ln.Close()
			return nil, err
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /local/peer-policy", d.handleLocalPeerPolicyGet)
	mux.HandleFunc("POST /local/peer-policy/reload", d.handleLocalPeerPolicyReload)
	mux.HandleFunc("POST /mcp/local", d.handleMCPLocal)
	mux.HandleFunc("POST /mcp/subagent/{subID}", d.handleMCPSubagent)
	mux.HandleFunc("POST /mcp/{taskID}", d.handleMCPHTTP)
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	return func() {
		// Best-effort cleanup of local session files and HTTP server on shutdown.
		if epPath != "" {
			_ = os.Remove(epPath)
		}
		if secPath != "" {
			_ = os.Remove(secPath)
		}
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}, nil
}

// LocalMCPEndpoint returns the loopback /mcp/local URL and active secret.
func (d *Daemon) LocalMCPEndpoint() (url, secret string) {
	d.mu.Lock()
	base := d.mcpBaseURL
	sec := d.localSecret
	d.mu.Unlock()
	if base == "" {
		return "", ""
	}
	return base + "/mcp/local", sec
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

func (d *Daemon) subagentMCPURL(subID string) string {
	d.mu.Lock()
	base := d.mcpBaseURL
	d.mu.Unlock()
	if base == "" || subID == "" {
		return ""
	}
	return base + "/mcp/subagent/" + subID
}

// SubagentMCPEndpoint returns the loopback /mcp/subagent/{subID} URL for an active spawned subagent.
func (d *Daemon) SubagentMCPEndpoint(sessionID string) string {
	d.mu.Lock()
	ag := d.agents[sessionID]
	base := d.mcpBaseURL
	d.mu.Unlock()
	if ag == nil || base == "" || ag.mcpRouteID == "" {
		return ""
	}
	return base + "/mcp/subagent/" + ag.mcpRouteID
}

func extractDeclaredRole(r *http.Request) c.CallerRole {
	raw := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Mesh-Caller-Role")))
	switch c.CallerRole(raw) {
	case c.RoleSubagent, c.RoleHookWorker, c.RoleTeamLead:
		return c.CallerRole(raw)
	default:
		return ""
	}
}

func (d *Daemon) localSecretValue() string {
	d.mu.Lock()
	sec := d.localSecret
	d.mu.Unlock()
	return sec
}

func isLoopbackHost(hostport string) bool {
	h := strings.TrimSpace(hostport)
	if h == "" {
		return false
	}
	if host, _, err := net.SplitHostPort(h); err == nil {
		h = host
	}
	h = strings.Trim(h, "[]")
	if strings.EqualFold(h, "localhost") {
		return true
	}
	ip := net.ParseIP(h)
	return ip != nil && ip.IsLoopback()
}

func (d *Daemon) authenticateLocalMCP(w http.ResponseWriter, r *http.Request) bool {
	// Defend against DNS rebinding and cross-origin simple POSTs from local browsers.
	if !isLoopbackHost(r.Host) {
		writeRPCErrorStatus(w, http.StatusForbidden, json.RawMessage("null"), -32001, "non-loopback host rejected")
		return false
	}
	if origin := strings.TrimSpace(r.Header.Get("Origin")); origin != "" {
		oHost := strings.TrimPrefix(strings.TrimPrefix(origin, "http://"), "https://")
		if idx := strings.IndexByte(oHost, '/'); idx >= 0 {
			oHost = oHost[:idx]
		}
		if !isLoopbackHost(oHost) {
			writeRPCErrorStatus(w, http.StatusForbidden, json.RawMessage("null"), -32001, "cross-origin local mcp request rejected")
			return false
		}
	}
	ct := strings.ToLower(strings.TrimSpace(r.Header.Get("Content-Type")))
	if ct != "" && !strings.HasPrefix(ct, "application/json") {
		writeRPCErrorStatus(w, http.StatusUnsupportedMediaType, json.RawMessage("null"), -32700, "application/json content-type required")
		return false
	}
	got := extractLocalSecret(r)
	want := d.localSecretValue()
	if want == "" || len(got) == 0 || subtle.ConstantTimeCompare([]byte(got), []byte(want)) != 1 {
		writeRPCErrorStatus(w, http.StatusUnauthorized, json.RawMessage("null"), -32001, "unauthorized local mcp session")
		return false
	}
	return true
}

func (d *Daemon) handleMCPLocal(w http.ResponseWriter, r *http.Request) {
	if !d.authenticateLocalMCP(w, r) {
		return
	}
	role := c.ResolveCallerRole(c.OriginLocal, nil, extractDeclaredRole(r))
	d.serveMCPJSONRPC(w, r, nil, role, 0)
}

func (d *Daemon) handleMCPSubagent(w http.ResponseWriter, r *http.Request) {
	if !d.authenticateLocalMCP(w, r) {
		return
	}
	subID := r.PathValue("subID")
	d.mu.Lock()
	entry, ok := d.subagentMCP[subID]
	d.mu.Unlock()
	if !ok {
		writeRPCError(w, json.RawMessage("null"), -32001, "unknown or inactive subagent session")
		return
	}
	d.serveMCPJSONRPC(w, r, entry.parent, c.RoleSubagent, entry.hop)
}

func (d *Daemon) handleMCPHTTP(w http.ResponseWriter, r *http.Request) {
	if !d.authenticateLocalMCP(w, r) {
		return
	}
	taskID := c.TaskID(r.PathValue("taskID"))
	d.mu.Lock()
	at := d.tasks[taskID]
	d.mu.Unlock()
	if at == nil {
		writeRPCError(w, json.RawMessage("null"), -32001, "unknown or inactive task")
		return
	}
	role := c.ResolveCallerRole(c.OriginTask, &at.task, extractDeclaredRole(r))
	d.serveMCPJSONRPC(w, r, at, role, 0)
}

func (d *Daemon) serveMCPJSONRPC(w http.ResponseWriter, r *http.Request, at *activeTask, role c.CallerRole, hop int) {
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
		tools := c.ToolSpecs
		if at == nil {
			tools = localSessionToolSpecs()
		}
		if !c.CanUseTeamLeadMemory(role) {
			tools = filterOutTeamLeadTools(tools)
		}
		writeRPCResult(w, req.ID, map[string]any{
			"tools": tools,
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
		res, err := d.execTaskToolWithHop(r.Context(), at, role, hop, params.Name, params.Arguments)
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

func filterOutTeamLeadTools(in []c.ToolSpec) []c.ToolSpec {
	out := make([]c.ToolSpec, 0, len(in))
	for _, spec := range in {
		if slices.Contains(c.TeamLeadOnlyTools, spec.Name) {
			continue
		}
		out = append(out, spec)
	}
	return out
}

func localSessionToolSpecs() []c.ToolSpec {
	out := make([]c.ToolSpec, 0, len(c.ToolSpecs))
	for _, spec := range c.ToolSpecs {
		switch spec.Name {
		case c.ToolConsoleExec, c.ToolConsoleOpen, c.ToolConsoleWrite, c.ToolConsoleRead, c.ToolConsoleClose,
			c.ToolAgentSpawn, c.ToolAgentList, c.ToolAgentStatus, c.ToolAgentCancel,
			c.ToolSessionHistoryList, c.ToolSessionHistoryRead, c.ToolSessionHistoryInject:
			out = append(out, spec)
		default:
			if slices.Contains(c.LocalMeshTools, spec.Name) {
				out = append(out, spec)
			}
		}
	}
	return out
}

func extractLocalSecret(r *http.Request) string {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	const prefix = "Bearer "
	if len(auth) >= len(prefix) && strings.EqualFold(auth[:len(prefix)], prefix) {
		return strings.TrimSpace(auth[len(prefix):])
	}
	return strings.TrimSpace(r.Header.Get("X-Mesh-Local-Secret"))
}

func newLocalSecret() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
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
	writeRPCErrorStatus(w, http.StatusOK, id, code, msg)
}

func writeRPCErrorStatus(w http.ResponseWriter, status int, id json.RawMessage, code int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(rpcResponse{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &rpcError{Code: code, Message: msg},
	})
}
