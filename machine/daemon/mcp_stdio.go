package daemon

import (
	"bufio"
	"bytes"
	"context"
	"flag"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

type mcpTarget struct {
	endpoint string
	secret   string
}

type mcpTargetLoader func() (mcpTarget, error)

// RunMCPStdio bridges line-delimited JSON-RPC 2.0 on stdin/stdout to the
// daemon's local loopback MCP HTTP endpoint (--url or -local -workdir).
func RunMCPStdio(args []string) error {
	fs := flag.NewFlagSet("mcp-stdio", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	endpoint := fs.String("url", "", "local MCP HTTP endpoint URL")
	local := fs.Bool("local", false, "connect to the daemon's /mcp/local session using workdir files")
	defaultWorkDir := strings.TrimSpace(os.Getenv("MESH_WORKDIR"))
	if defaultWorkDir == "" {
		defaultWorkDir = "./data/agent"
	}
	workDir := fs.String("workdir", defaultWorkDir, "daemon workdir containing local.endpoint and local.secret")
	secretFile := fs.String("secret-file", "", "optional file containing local MCP bearer secret")
	if err := fs.Parse(args); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "%v", err)
	}

	client := &http.Client{Timeout: 10 * time.Minute}
	if *local {
		return runMCPStdioLocal(context.Background(), *workDir, *secretFile, os.Stdin, os.Stdout, client)
	}
	if *endpoint == "" {
		return c.Errorf(c.CodeInvalidArgument, "--url or -local is required")
	}
	var sec string
	if *secretFile != "" {
		raw, err := os.ReadFile(*secretFile)
		if err != nil {
			return c.Errorf(c.CodeInternal, "read secret-file: %v", err)
		}
		sec = strings.TrimSpace(string(raw))
	} else {
		sec = strings.TrimSpace(os.Getenv("MESH_MCP_SECRET"))
	}
	return runMCPStdioWithLoader(context.Background(), func() (mcpTarget, error) {
		return mcpTarget{endpoint: *endpoint, secret: sec}, nil
	}, false, os.Stdin, os.Stdout, client)
}

func runMCPStdioLocal(ctx context.Context, workDir, secretFile string, in io.Reader, out io.Writer, client *http.Client) error {
	loader := localTargetLoader(workDir, secretFile)
	return runMCPStdioWithLoader(ctx, loader, true, in, out, client)
}

func localTargetLoader(workDir, secretFile string) mcpTargetLoader {
	epPath := filepath.Join(workDir, localEndpointFileName)
	secPath := secretFile
	if secPath == "" {
		secPath = filepath.Join(workDir, localSecretFileName)
	}
	return func() (mcpTarget, error) {
		epRaw, err := os.ReadFile(epPath)
		if err != nil {
			return mcpTarget{}, c.Errorf(c.CodeUnavailable, "read local endpoint %s: %v", epPath, err)
		}
		secRaw, err := os.ReadFile(secPath)
		if err != nil {
			return mcpTarget{}, c.Errorf(c.CodeUnavailable, "read local secret %s: %v", secPath, err)
		}
		ep := strings.TrimSpace(string(epRaw))
		sec := strings.TrimSpace(string(secRaw))
		if ep == "" || sec == "" {
			return mcpTarget{}, c.Errorf(c.CodeUnavailable, "empty local mcp endpoint or secret in %s", workDir)
		}
		return mcpTarget{endpoint: ep, secret: sec}, nil
	}
}

func runMCPStdioRW(ctx context.Context, endpoint string, in io.Reader, out io.Writer, client *http.Client) error {
	return runMCPStdioWithLoader(ctx, func() (mcpTarget, error) {
		return mcpTarget{endpoint: endpoint}, nil
	}, false, in, out, client)
}

func runMCPStdioWithLoader(ctx context.Context, load mcpTargetLoader, reloadOnAuthOrDial bool, in io.Reader, out io.Writer, client *http.Client) error {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Minute}
	}
	var current mcpTarget
	haveTarget := false

	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64*1024), 4<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		if !haveTarget {
			t, err := load()
			if err != nil {
				return err
			}
			current = t
			haveTarget = true
		}

		status, body, err := postMCPLine(ctx, client, current, line)
		if reloadOnAuthOrDial && (err != nil || status == http.StatusUnauthorized) {
			if fresh, loadErr := load(); loadErr == nil {
				current = fresh
				status, body, err = postMCPLine(ctx, client, current, line)
			}
		}
		if err != nil {
			return err
		}
		if status == http.StatusNoContent || len(body) == 0 {
			continue
		}
		if _, err := out.Write(append(body, '\n')); err != nil {
			return err
		}
	}
	return sc.Err()
}

func detectStdioCallerRole() c.CallerRole {
	if role := strings.ToLower(strings.TrimSpace(os.Getenv("MESH_AGENT_ROLE"))); role != "" {
		switch c.CallerRole(role) {
		case c.RoleSubagent, c.RoleHookWorker:
			return c.CallerRole(role)
		}
	}
	if strings.TrimSpace(os.Getenv("ANTIGRAVITY_PARENT_CONVERSATION_ID")) != "" ||
		strings.TrimSpace(os.Getenv("CLAUDE_CODE_SUBAGENT")) != "" ||
		strings.TrimSpace(os.Getenv("CODEX_SUBAGENT")) != "" {
		return c.RoleSubagent
	}
	return ""
}

func postMCPLine(ctx context.Context, client *http.Client, target mcpTarget, line []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.endpoint, bytes.NewReader(line))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if target.secret != "" {
		req.Header.Set("Authorization", "Bearer "+target.secret)
	}
	if role := detectStdioCallerRole(); role != "" {
		req.Header.Set("X-Mesh-Caller-Role", string(role))
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	resp.Body.Close()
	if readErr != nil {
		return resp.StatusCode, nil, readErr
	}
	return resp.StatusCode, bytes.TrimSpace(body), nil
}
