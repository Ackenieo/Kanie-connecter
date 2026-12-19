package provider

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
)

// MCPServerConfig is the CLI-agnostic specification for one MCP server injected
// into an authority coding agent (inspired by cc-switch's single-source-of-truth
// translation model, isolated per task to avoid mutating global user configs).
type MCPServerConfig struct {
	Name    string            `json:"name"`
	Command string            `json:"command,omitempty"`
	Args    []string          `json:"args,omitempty"`
	URL     string            `json:"url,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
}

// SupportedCLIs lists the coding agent CLIs that meshagent can register and
// inject MCP configurations into.
var SupportedCLIs = []string{"agy", "claude", "codex", "opencode", "gemini"}

// SupportedIDEs lists the desktop AI IDEs that meshagent can detect locally.
var SupportedIDEs = []string{"agyide", "gptide", "cursor", "vscode"}

// IsCLIAvailable reports whether cliName is runnable on this machine.
func IsCLIAvailable(name string) bool {
	n := strings.ToLower(strings.TrimSpace(name))
	if n == "script" {
		return true
	}
	if n == "" {
		return false
	}
	return resolveCLIBinary(n) != ""
}

func resolveCLIBinary(name string) string {
	n := strings.ToLower(strings.TrimSpace(name))
	if n == "" {
		return ""
	}
	if p, err := exec.LookPath(n); err == nil {
		return p
	}
	if runtime.GOOS == "windows" && n == "agy" {
		if localAppData := strings.TrimSpace(os.Getenv("LOCALAPPDATA")); localAppData != "" {
			cand := filepath.Join(localAppData, "agy", "bin", "agy.exe")
			if fileExists(cand) {
				return cand
			}
		}
	}
	return ""
}

// DetectAvailableCLIs probes PATH for installed supported coding CLIs.
func DetectAvailableCLIs() []string {
	var found []string
	for _, name := range SupportedCLIs {
		if IsCLIAvailable(name) {
			found = append(found, name)
		}
	}
	return found
}

// DetectAvailableIDEs probes local desktop IDE binaries and MCP config files.
func DetectAvailableIDEs() []string {
	home, _ := os.UserHomeDir()
	return detectAvailableIDEs(runtime.GOOS, home, os.Getenv("LOCALAPPDATA"), exec.LookPath)
}

func detectAvailableIDEs(goos, homeDir, localAppData string, lookPath func(string) (string, error)) []string {
	if lookPath == nil {
		lookPath = exec.LookPath
	}
	hasBin := func(bin string) bool {
		_, err := lookPath(bin)
		return err == nil
	}
	var found []string
	if hasBin("antigravity") ||
		fileExistsJoin(homeDir, ".gemini", "antigravity", "mcp_config.json") ||
		(goos == "windows" && localAppData != "" && fileExistsJoin(localAppData, "Programs", "antigravity", "Antigravity.exe")) ||
		(goos == "darwin" && (fileExists("/Applications/Antigravity.app") || fileExistsJoin(homeDir, "Applications", "Antigravity.app"))) {
		found = append(found, "agyide")
	}
	if fileExistsJoin(homeDir, ".codex", "config.toml") ||
		(goos == "windows" && localAppData != "" && fileExistsJoin(localAppData, "Programs", "Codex", "Codex.exe")) ||
		(goos == "darwin" && fileExists("/Applications/Codex.app")) {
		found = append(found, "gptide")
	}
	if hasBin("cursor") ||
		fileExistsJoin(homeDir, ".cursor", "mcp.json") ||
		(goos == "windows" && localAppData != "" && fileExistsJoin(localAppData, "Programs", "cursor", "Cursor.exe")) ||
		(goos == "darwin" && fileExists("/Applications/Cursor.app")) {
		found = append(found, "cursor")
	}
	if hasBin("code") ||
		(goos == "windows" && localAppData != "" && fileExistsJoin(localAppData, "Programs", "Microsoft VS Code", "Code.exe")) ||
		(goos == "darwin" && fileExists("/Applications/Visual Studio Code.app")) {
		found = append(found, "vscode")
	}
	return NormalizeCLIList(found)
}

func fileExists(p string) bool {
	if p == "" {
		return false
	}
	_, err := os.Stat(p)
	return err == nil
}

func fileExistsJoin(base string, elem ...string) bool {
	if base == "" {
		return false
	}
	parts := append([]string{base}, elem...)
	return fileExists(filepath.Join(parts...))
}

// NormalizeCLIList deduplicates and normalizes requested CLI names.
func NormalizeCLIList(names []string) []string {
	var out []string
	for _, raw := range names {
		n := strings.ToLower(strings.TrimSpace(raw))
		if n == "" || slices.Contains(out, n) {
			continue
		}
		out = append(out, n)
	}
	return out
}

// FormatClaudeMCPJSON renders Claude Code's {"mcpServers": {...}} JSON config.
func FormatClaudeMCPJSON(servers []MCPServerConfig) ([]byte, error) {
	m := make(map[string]any, len(servers))
	for _, s := range servers {
		if s.Name == "" {
			continue
		}
		entry := map[string]any{}
		if s.Command != "" {
			entry["command"] = s.Command
			if len(s.Args) > 0 {
				entry["args"] = s.Args
			}
			if len(s.Env) > 0 {
				entry["env"] = s.Env
			}
		} else if s.URL != "" {
			entry["type"] = "http"
			entry["url"] = s.URL
		}
		m[s.Name] = entry
	}
	return json.MarshalIndent(map[string]any{"mcpServers": m}, "", "  ")
}

// FormatOpenCodeConfigJSON renders OpenCode's {"mcp": {"servers": {...}}} JSON
// payload suitable for opencode.json or OPENCODE_CONFIG_CONTENT.
func FormatOpenCodeConfigJSON(servers []MCPServerConfig) ([]byte, error) {
	m := make(map[string]any, len(servers))
	for _, s := range servers {
		if s.Name == "" {
			continue
		}
		if s.Command != "" {
			cmd := make([]string, 0, 1+len(s.Args))
			cmd = append(cmd, s.Command)
			cmd = append(cmd, s.Args...)
			entry := map[string]any{
				"type":    "local",
				"command": cmd,
				"enabled": true,
			}
			if len(s.Env) > 0 {
				entry["environment"] = s.Env
			}
			m[s.Name] = entry
		} else if s.URL != "" {
			m[s.Name] = map[string]any{
				"type":    "remote",
				"url":     s.URL,
				"enabled": true,
			}
		}
	}
	return json.Marshal(map[string]any{
		"mcp": map[string]any{
			"servers": m,
		},
	})
}

// FormatCodexMCPConfigArgs produces per-invocation Codex CLI `-c` overrides
// (e.g. `-c mcp_servers.mesh.command="..."`) so concurrent tasks never clobber
// the user's global ~/.codex/config.toml.
func FormatCodexMCPConfigArgs(servers []MCPServerConfig) []string {
	var args []string
	for _, s := range servers {
		name := sanitizeTOMLKey(s.Name)
		if name == "" {
			continue
		}
		prefix := "mcp_servers." + name
		if s.Command != "" {
			args = append(args, "-c", prefix+".command="+tomlString(s.Command))
			if len(s.Args) > 0 {
				args = append(args, "-c", prefix+".args="+tomlStringArray(s.Args))
			}
			for _, k := range sortedKeys(s.Env) {
				if key := sanitizeTOMLKey(k); key != "" {
					args = append(args, "-c", prefix+".env."+key+"="+tomlString(s.Env[k]))
				}
			}
		} else if s.URL != "" {
			args = append(args, "-c", prefix+".url="+tomlString(s.URL))
		}
	}
	return args
}

// FormatCodexMCPTOML renders standard Codex [mcp_servers.<name>] TOML blocks
// for static inspection or manual import into ~/.codex/config.toml.
func FormatCodexMCPTOML(servers []MCPServerConfig) string {
	var b strings.Builder
	for i, s := range servers {
		name := sanitizeTOMLKey(s.Name)
		if name == "" {
			continue
		}
		if i > 0 {
			b.WriteByte('\n')
		}
		fmt.Fprintf(&b, "[mcp_servers.%s]\n", name)
		if s.Command != "" {
			fmt.Fprintf(&b, "command = %s\n", tomlString(s.Command))
			if len(s.Args) > 0 {
				fmt.Fprintf(&b, "args = %s\n", tomlStringArray(s.Args))
			}
			if len(s.Env) > 0 {
				fmt.Fprintf(&b, "\n[mcp_servers.%s.env]\n", name)
				for _, k := range sortedKeys(s.Env) {
					if key := sanitizeTOMLKey(k); key != "" {
						fmt.Fprintf(&b, "%s = %s\n", key, tomlString(s.Env[k]))
					}
				}
			}
		} else if s.URL != "" {
			fmt.Fprintf(&b, "url = %s\n", tomlString(s.URL))
		}
	}
	return b.String()
}

// MergeGeminiSettingsJSON merges MCP servers into an existing Gemini CLI
// settings.json document without clobbering unrelated keys.
func MergeGeminiSettingsJSON(existing []byte, servers []MCPServerConfig) ([]byte, error) {
	doc := map[string]any{}
	if len(strings.TrimSpace(string(existing))) > 0 {
		if err := json.Unmarshal(existing, &doc); err != nil {
			return nil, fmt.Errorf("parse existing gemini settings: %w", err)
		}
	}
	mcpMap, _ := doc["mcpServers"].(map[string]any)
	if mcpMap == nil {
		mcpMap = map[string]any{}
	}
	for _, s := range servers {
		if s.Name == "" {
			continue
		}
		entry := map[string]any{}
		if s.Command != "" {
			entry["command"] = s.Command
			if len(s.Args) > 0 {
				entry["args"] = s.Args
			}
			if len(s.Env) > 0 {
				entry["env"] = s.Env
			}
		} else if s.URL != "" {
			entry["httpUrl"] = s.URL
		}
		mcpMap[s.Name] = entry
	}
	doc["mcpServers"] = mcpMap
	return json.MarshalIndent(doc, "", "  ")
}

// writeTempMCPFile writes data into a task-scoped temporary file outside the
// git working tree and returns its path plus a cleanup function.
func writeTempMCPFile(pattern string, data []byte) (string, func(), error) {
	f, err := os.CreateTemp("", pattern)
	if err != nil {
		return "", func() {}, err
	}
	path := f.Name()
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(path)
		return "", func() {}, err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(path)
		return "", func() {}, err
	}
	_ = os.Chmod(path, 0o600)
	return path, func() { _ = os.Remove(path) }, nil
}

// MergeAgyMCPConfigJSON merges MCP servers into an Antigravity mcp_config.json
// document (used by ~/.gemini/config/mcp_config.json and <ws>/.agents/mcp_config.json).
// Remote Streamable HTTP entries use "serverUrl" per Antigravity's schema.
func MergeAgyMCPConfigJSON(existing []byte, servers []MCPServerConfig) ([]byte, error) {
	doc := map[string]any{}
	if len(strings.TrimSpace(string(existing))) > 0 {
		if err := json.Unmarshal(existing, &doc); err != nil {
			return nil, fmt.Errorf("parse existing agy mcp_config: %w", err)
		}
	}
	mcpMap, _ := doc["mcpServers"].(map[string]any)
	if mcpMap == nil {
		mcpMap = map[string]any{}
	}
	for _, s := range servers {
		if s.Name == "" {
			continue
		}
		entry := map[string]any{}
		if s.Command != "" {
			entry["command"] = s.Command
			if len(s.Args) > 0 {
				entry["args"] = s.Args
			}
			if len(s.Env) > 0 {
				entry["env"] = s.Env
			}
		} else if s.URL != "" {
			entry["serverUrl"] = s.URL
		}
		mcpMap[s.Name] = entry
	}
	doc["mcpServers"] = mcpMap
	return json.MarshalIndent(doc, "", "  ")
}

// stageAgyWorkspaceMCPConfig injects servers into <wsRoot>/.agents/mcp_config.json
// while adding `.agents/mcp_config.json` to .git/info/exclude so automatic git
// snapshots never commit ephemeral task MCP endpoints, and restores prior state
// on cleanup.
func stageAgyWorkspaceMCPConfig(wsRoot string, servers []MCPServerConfig) (func(), error) {
	return stageWorkspaceJSONFile(wsRoot, ".agents", "mcp_config.json", servers, MergeAgyMCPConfigJSON)
}

// stageGeminiWorkspaceSettings injects servers into <wsRoot>/.gemini/settings.json
// while adding `.gemini/settings.json` to .git/info/exclude so automatic git
// snapshots never commit ephemeral task MCP endpoints, and restores prior state
// on cleanup.
func stageGeminiWorkspaceSettings(wsRoot string, servers []MCPServerConfig) (func(), error) {
	return stageWorkspaceJSONFile(wsRoot, ".gemini", "settings.json", servers, MergeGeminiSettingsJSON)
}

func stageWorkspaceJSONFile(wsRoot, subDir, fileName string, servers []MCPServerConfig, merge func([]byte, []MCPServerConfig) ([]byte, error)) (func(), error) {
	if wsRoot == "" || len(servers) == 0 {
		return func() {}, nil
	}
	targetDir := filepath.Join(wsRoot, subDir)
	targetPath := filepath.Join(targetDir, fileName)

	dirExisted := false
	if st, err := os.Stat(targetDir); err == nil && st.IsDir() {
		dirExisted = true
	}
	origBytes, origErr := os.ReadFile(targetPath)
	fileExisted := origErr == nil

	merged, err := merge(origBytes, servers)
	if err != nil {
		return func() {}, err
	}
	if err := os.MkdirAll(targetDir, 0o700); err != nil {
		return func() {}, err
	}
	if err := os.WriteFile(targetPath, merged, 0o600); err != nil {
		return func() {}, err
	}
	ensureGitLocalExclude(wsRoot, subDir+"/"+fileName)

	cleanup := func() {
		if fileExisted {
			_ = os.WriteFile(targetPath, origBytes, 0o600)
			return
		}
		_ = os.Remove(targetPath)
		if !dirExisted {
			_ = os.Remove(targetDir) // only removes if empty
		}
	}
	return cleanup, nil
}

func ensureGitLocalExclude(wsRoot, pattern string) {
	gitInfoDir := filepath.Join(wsRoot, ".git", "info")
	if st, err := os.Stat(gitInfoDir); err != nil || !st.IsDir() {
		return
	}
	excludePath := filepath.Join(gitInfoDir, "exclude")
	raw, _ := os.ReadFile(excludePath)
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.TrimSpace(line) == pattern {
			return
		}
	}
	var b strings.Builder
	b.Write(raw)
	if len(raw) > 0 && raw[len(raw)-1] != '\n' {
		b.WriteByte('\n')
	}
	b.WriteString(pattern)
	b.WriteByte('\n')
	_ = os.WriteFile(excludePath, []byte(b.String()), 0o644)
}

func sanitizeTOMLKey(k string) string {
	k = strings.TrimSpace(k)
	if k == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range k {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func tomlString(s string) string {
	// JSON double-quoted string escaping matches TOML basic string escaping for
	// standard printable text, backslashes, quotes, and control chars.
	b, _ := json.Marshal(s)
	return string(b)
}

func tomlStringArray(items []string) string {
	parts := make([]string, len(items))
	for i, it := range items {
		parts[i] = tomlString(it)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
