package cli

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

const (
	defaultIDEServerName = "mesh"
	skillFolderName      = "machine-mesh"
)

type ideInstallConfig struct {
	Targets     []string
	Mode        string // "local" | "remote"
	Scope       string // "global" | "project"
	ProjectDir  string
	HomeDir     string
	WorkDir     string
	ServerName  string
	ServerURL   string
	DefaultUser string
	Token       string
	UserToken   string
	EmbedToken  bool
	InstallSk   bool
	MeshCtlBin  string
	AgentBin    string
}

type ideActionResult struct {
	Target      string   `json:"target"`
	Scope       string   `json:"scope"`
	ConfigPaths []string `json:"config_paths"`
	SkillPaths  []string `json:"skill_paths,omitempty"`
	Configured  bool     `json:"configured"`
	SkillReady  bool     `json:"skill_ready"`
	TokenStored bool     `json:"token_stored,omitempty"`
}

func runIDE(opts *globalOpts, args []string, out io.Writer) error {
	if len(args) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "ide subcommand required (install|uninstall|status)")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "install":
		return runIDEInstall(opts, rest, out)
	case "uninstall":
		return runIDEUninstall(opts, rest, out)
	case "status":
		return runIDEStatus(opts, rest, out)
	default:
		return c.Errorf(c.CodeInvalidArgument, "unknown ide subcommand %q (expected install|uninstall|status)", sub)
	}
}

func runIDEInstall(opts *globalOpts, args []string, out io.Writer) error {
	cfg, err := parseIDEFlags("ide install", opts, args, true)
	if err != nil {
		return err
	}
	if cfg.Mode == "local" && cfg.EmbedToken {
		return c.Errorf(c.CodeInvalidArgument, "--embed-token is not needed in --mode local (auth uses loopback local.secret)")
	}
	if cfg.Mode == "remote" && cfg.Scope == "project" && cfg.EmbedToken {
		return c.Errorf(c.CodeInvalidArgument, "--embed-token is forbidden for --scope project to prevent committing secrets")
	}
	if cfg.Mode == "remote" && cfg.EmbedToken {
		if _, err := resolveEmbeddableUserToken(cfg); err != nil {
			return err
		}
	}
	results, err := applyIDEInstall(cfg)
	if err != nil {
		return err
	}
	return writeIDEResults(opts, "installed", results, out)
}

func runIDEUninstall(opts *globalOpts, args []string, out io.Writer) error {
	cfg, err := parseIDEFlags("ide uninstall", opts, args, false)
	if err != nil {
		return err
	}
	results, err := applyIDEUninstall(cfg)
	if err != nil {
		return err
	}
	return writeIDEResults(opts, "uninstalled", results, out)
}

func runIDEStatus(opts *globalOpts, args []string, out io.Writer) error {
	cfg, err := parseIDEFlags("ide status", opts, args, false)
	if err != nil {
		return err
	}
	results := inspectIDEStatus(cfg)
	return writeIDEResults(opts, "status", results, out)
}

func parseIDEFlags(name string, opts *globalOpts, args []string, withInstallFlags bool) (ideInstallConfig, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	targetRaw := fs.String("target", "agyide,gptide", "comma-separated targets (agyide|gptide|cursor|vscode|all)")
	mode := fs.String("mode", "local", "IDE connection mode (local=local meshagent session | remote=user-token meshctl)")
	scope := fs.String("scope", "global", "config scope (global|project)")
	projectDir := fs.String("dir", ".", "project directory (for --scope project)")
	homeDir := fs.String("home", "", "override home directory (for testing)")
	workDir := fs.String("workdir", envOr("MESH_WORKDIR", "./data/agent"), "local meshagent workdir (for --mode local)")
	serverName := fs.String("name", defaultIDEServerName, "MCP server entry name")
	defaultUser := fs.String("default-user", envOr("MESH_DEFAULT_USER", ""), "default user id for remote IDE task dispatch")
	binPath := fs.String("bin", "", "path to meshctl binary (defaults to current executable)")
	agentBin := fs.String("agent-bin", "", "path to meshagent binary (for --mode local)")
	userToken := fs.String("user-token", os.Getenv("MESH_USER_TOKEN"), "user API token (ut_..., for --mode remote --embed-token)")
	embedToken := false
	noSkill := false
	if withInstallFlags {
		fs.BoolVar(&embedToken, "embed-token", false, "embed MESH_USER_TOKEN (ut_...) into user-private global IDE config in --mode remote")
		fs.BoolVar(&noSkill, "no-skill", false, "skip installing the companion machine-mesh SKILL.md")
	}
	if err := fs.Parse(args); err != nil {
		return ideInstallConfig{}, c.Errorf(c.CodeInvalidArgument, "%v", err)
	}

	targets, err := normalizeIDETargets(*targetRaw)
	if err != nil {
		return ideInstallConfig{}, err
	}
	m := strings.ToLower(strings.TrimSpace(*mode))
	if m != "local" && m != "remote" {
		return ideInstallConfig{}, c.Errorf(c.CodeInvalidArgument, "invalid mode %q (expected local|remote)", *mode)
	}
	sc := strings.ToLower(strings.TrimSpace(*scope))
	if sc != "global" && sc != "project" {
		return ideInstallConfig{}, c.Errorf(c.CodeInvalidArgument, "invalid scope %q (expected global|project)", *scope)
	}
	home := strings.TrimSpace(*homeDir)
	if home == "" {
		home, err = os.UserHomeDir()
		if err != nil {
			return ideInstallConfig{}, c.Errorf(c.CodeInternal, "resolve home dir: %v", err)
		}
	}
	pdir := strings.TrimSpace(*projectDir)
	if sc == "project" {
		if abs, aErr := filepath.Abs(pdir); aErr == nil {
			pdir = abs
		}
	}
	wd := strings.TrimSpace(*workDir)
	if m == "local" && wd != "" {
		if abs, aErr := filepath.Abs(wd); aErr == nil {
			wd = abs
		}
	}
	exe := strings.TrimSpace(*binPath)
	if exe == "" {
		exe, _ = os.Executable()
	}
	if exe == "" {
		exe = "meshctl"
	}
	sname := sanitizeIDEKey(*serverName)
	if sname == "" {
		return ideInstallConfig{}, c.Errorf(c.CodeInvalidArgument, "invalid MCP server name %q", *serverName)
	}

	return ideInstallConfig{
		Targets:     targets,
		Mode:        m,
		Scope:       sc,
		ProjectDir:  pdir,
		HomeDir:     home,
		WorkDir:     wd,
		ServerName:  sname,
		ServerURL:   opts.server,
		DefaultUser: strings.TrimSpace(*defaultUser),
		Token:       strings.TrimSpace(opts.token),
		UserToken:   strings.TrimSpace(*userToken),
		EmbedToken:  embedToken,
		InstallSk:   !noSkill,
		MeshCtlBin:  exe,
		AgentBin:    resolveAgentBin(strings.TrimSpace(*agentBin), exe),
	}, nil
}

func normalizeIDETargets(raw string) ([]string, error) {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		t := strings.ToLower(strings.TrimSpace(part))
		switch t {
		case "":
			continue
		case "all":
			for _, v := range []string{"agyide", "gptide", "cursor", "vscode"} {
				if !slices.Contains(out, v) {
					out = append(out, v)
				}
			}
		case "agyide", "agy", "antigravity":
			if !slices.Contains(out, "agyide") {
				out = append(out, "agyide")
			}
		case "gptide", "codex", "codex-app", "codexide":
			if !slices.Contains(out, "gptide") {
				out = append(out, "gptide")
			}
		case "cursor":
			if !slices.Contains(out, "cursor") {
				out = append(out, "cursor")
			}
		case "vscode":
			if !slices.Contains(out, "vscode") {
				out = append(out, "vscode")
			}
		default:
			return nil, c.Errorf(c.CodeInvalidArgument, "unsupported IDE target %q (expected agyide|gptide|cursor|vscode|all)", part)
		}
	}
	if len(out) == 0 {
		return nil, c.Errorf(c.CodeInvalidArgument, "at least one IDE target is required")
	}
	return out, nil
}

func applyIDEInstall(cfg ideInstallConfig) ([]ideActionResult, error) {
	mcpBin, mcpArgs, mcpEnv, tokenStored := buildIDEMCPCommand(cfg)
	var results []ideActionResult

	for _, target := range cfg.Targets {
		cfgPaths := resolveIDEConfigPaths(target, cfg)
		skPaths := resolveIDESkillPaths(target, cfg)

		for _, p := range cfgPaths {
			var err error
			switch target {
			case "gptide":
				err = upsertCodexTOML(p, cfg.ServerName, mcpBin, mcpArgs, mcpEnv)
			case "vscode":
				entry := map[string]any{
					"type":    "stdio",
					"command": mcpBin,
					"args":    mcpArgs,
				}
				if len(mcpEnv) > 0 {
					entry["env"] = mcpEnv
				}
				err = upsertJSONMCP(p, "servers", cfg.ServerName, entry)
			default: // agyide, cursor
				entry := map[string]any{
					"command": mcpBin,
					"args":    mcpArgs,
				}
				if len(mcpEnv) > 0 {
					entry["env"] = mcpEnv
				}
				err = upsertJSONMCP(p, "mcpServers", cfg.ServerName, entry)
			}
			if err != nil {
				return nil, c.Errorf(c.CodeInternal, "install %s config %s: %v", target, p, err)
			}
		}

		installedSkills := []string(nil)
		if cfg.InstallSk {
			for _, sp := range skPaths {
				if err := writeSkillFile(sp); err != nil {
					return nil, c.Errorf(c.CodeInternal, "install %s skill %s: %v", target, sp, err)
				}
				installedSkills = append(installedSkills, sp)
			}
		}

		results = append(results, ideActionResult{
			Target:      target,
			Scope:       cfg.Scope,
			ConfigPaths: cfgPaths,
			SkillPaths:  installedSkills,
			Configured:  true,
			SkillReady:  len(installedSkills) > 0,
			TokenStored: tokenStored,
		})
	}
	return results, nil
}

func applyIDEUninstall(cfg ideInstallConfig) ([]ideActionResult, error) {
	var results []ideActionResult
	for _, target := range cfg.Targets {
		cfgPaths := resolveIDEConfigPaths(target, cfg)
		skPaths := resolveIDESkillPaths(target, cfg)
		for _, p := range cfgPaths {
			var err error
			switch target {
			case "gptide":
				err = removeCodexTOML(p, cfg.ServerName)
			case "vscode":
				err = removeJSONMCP(p, "servers", cfg.ServerName)
			default:
				err = removeJSONMCP(p, "mcpServers", cfg.ServerName)
			}
			if err != nil {
				return nil, c.Errorf(c.CodeInternal, "uninstall %s config %s: %v", target, p, err)
			}
		}
		for _, sp := range skPaths {
			_ = os.Remove(sp)
			_ = os.Remove(filepath.Dir(sp)) // best-effort remove empty skill dir
		}
		results = append(results, ideActionResult{
			Target:      target,
			Scope:       cfg.Scope,
			ConfigPaths: cfgPaths,
			SkillPaths:  skPaths,
			Configured:  false,
			SkillReady:  false,
		})
	}
	return results, nil
}

func inspectIDEStatus(cfg ideInstallConfig) []ideActionResult {
	var results []ideActionResult
	for _, target := range cfg.Targets {
		cfgPaths := resolveIDEConfigPaths(target, cfg)
		skPaths := resolveIDESkillPaths(target, cfg)
		configured := len(cfgPaths) > 0
		for _, p := range cfgPaths {
			var ok bool
			switch target {
			case "gptide":
				ok = hasCodexTOMLEntry(p, cfg.ServerName)
			case "vscode":
				ok = hasJSONMCPEntry(p, "servers", cfg.ServerName)
			default:
				ok = hasJSONMCPEntry(p, "mcpServers", cfg.ServerName)
			}
			if !ok {
				configured = false
			}
		}
		skillReady := len(skPaths) > 0
		for _, sp := range skPaths {
			if _, err := os.Stat(sp); err != nil {
				skillReady = false
			}
		}
		results = append(results, ideActionResult{
			Target:      target,
			Scope:       cfg.Scope,
			ConfigPaths: cfgPaths,
			SkillPaths:  skPaths,
			Configured:  configured,
			SkillReady:  skillReady,
		})
	}
	return results
}

func resolveIDEConfigPaths(target string, cfg ideInstallConfig) []string {
	if cfg.Scope == "project" {
		switch target {
		case "agyide":
			return []string{filepath.Join(cfg.ProjectDir, ".agents", "mcp_config.json")}
		case "gptide":
			return []string{filepath.Join(cfg.ProjectDir, ".codex", "config.toml")}
		case "cursor":
			return []string{filepath.Join(cfg.ProjectDir, ".cursor", "mcp.json")}
		case "vscode":
			return []string{filepath.Join(cfg.ProjectDir, ".vscode", "mcp.json")}
		}
		return nil
	}
	switch target {
	case "agyide":
		paths := []string{filepath.Join(cfg.HomeDir, ".gemini", "config", "mcp_config.json")}
		// Antigravity IDE / 2.0 App installations may also read ~/.gemini/antigravity/mcp_config.json.
		agDir := filepath.Join(cfg.HomeDir, ".gemini", "antigravity")
		if st, err := os.Stat(agDir); err == nil && st.IsDir() {
			paths = append(paths, filepath.Join(agDir, "mcp_config.json"))
		}
		return paths
	case "gptide":
		return []string{filepath.Join(cfg.HomeDir, ".codex", "config.toml")}
	case "cursor":
		return []string{filepath.Join(cfg.HomeDir, ".cursor", "mcp.json")}
	case "vscode":
		return []string{filepath.Join(cfg.HomeDir, ".vscode", "mcp.json")}
	}
	return nil
}

func resolveIDESkillPaths(target string, cfg ideInstallConfig) []string {
	if cfg.Scope == "project" {
		return []string{filepath.Join(cfg.ProjectDir, ".agents", "skills", skillFolderName, "SKILL.md")}
	}
	switch target {
	case "agyide":
		return []string{filepath.Join(cfg.HomeDir, ".gemini", "config", "skills", skillFolderName, "SKILL.md")}
	case "gptide":
		return []string{filepath.Join(cfg.HomeDir, ".codex", "skills", skillFolderName, "SKILL.md")}
	default:
		return nil
	}
}

func buildIDEMCPCommand(cfg ideInstallConfig) (bin string, args []string, env map[string]string, tokenStored bool) {
	if cfg.Mode != "remote" {
		return cfg.AgentBin, []string{"mcp-stdio", "-local", "-workdir", cfg.WorkDir}, nil, false
	}
	env = map[string]string{
		"MESH_SERVER": cfg.ServerURL,
	}
	if cfg.DefaultUser != "" {
		env["MESH_DEFAULT_USER"] = cfg.DefaultUser
	}
	if cfg.Scope == "global" && cfg.EmbedToken {
		if tok, err := resolveEmbeddableUserToken(cfg); err == nil && tok != "" {
			env["MESH_USER_TOKEN"] = tok
			tokenStored = true
		}
	}
	return cfg.MeshCtlBin, buildIDEMCPArgs(cfg), env, tokenStored
}

func resolveEmbeddableUserToken(cfg ideInstallConfig) (string, error) {
	tok := strings.TrimSpace(cfg.UserToken)
	if tok == "" {
		tok = strings.TrimSpace(cfg.Token)
	}
	if !strings.HasPrefix(tok, "ut_") {
		return "", c.Errorf(c.CodeInvalidArgument, "refusing to embed admin token into IDE config; use --mode local or a user token (ut_...)")
	}
	return tok, nil
}

func resolveAgentBin(explicit, meshctlBin string) string {
	if explicit != "" {
		return explicit
	}
	name := "meshagent"
	if runtime.GOOS == "windows" {
		name = "meshagent.exe"
	}
	if dir := filepath.Dir(meshctlBin); dir != "" && dir != "." {
		cand := filepath.Join(dir, name)
		if st, err := os.Stat(cand); err == nil && !st.IsDir() {
			return cand
		}
	}
	if p, err := exec.LookPath(name); err == nil {
		return p
	}
	return name
}

func buildIDEMCPArgs(cfg ideInstallConfig) []string {
	args := []string{"--server", cfg.ServerURL, "mcp-serve"}
	if cfg.DefaultUser != "" {
		args = append(args, "--default-user", cfg.DefaultUser)
	}
	return args
}

func sanitizeIDEKey(s string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(s) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func writeIDEResults(opts *globalOpts, action string, results []ideActionResult, out io.Writer) error {
	if opts.jsonOut {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(map[string]any{"action": action, "results": results})
	}
	for _, r := range results {
		fmt.Fprintf(out, "%s\tscope=%s\tconfigured=%v\tskill=%v\tconfigs=%s\n",
			r.Target, r.Scope, r.Configured, r.SkillReady, strings.Join(r.ConfigPaths, ","))
	}
	return nil
}
