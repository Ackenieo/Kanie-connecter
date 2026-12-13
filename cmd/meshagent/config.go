package main

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

const (
	agentConfigFileName       = "agent.json"
	defaultMaxLogBytes  int64 = 10 << 20
)

type agentConfig struct {
	CloudURL        string            `json:"cloud_url"`
	VCSURL          string            `json:"vcs_url,omitempty"`
	XferURL         string            `json:"xfer_url,omitempty"`
	RegisterURL     string            `json:"register_url,omitempty"`
	InMemory        bool              `json:"inmemory,omitempty"`
	WorkDir         string            `json:"workdir"`
	FSRoots         []string          `json:"fs_roots,omitempty"`
	Name            string            `json:"name,omitempty"`
	Owner           c.UserID          `json:"owner,omitempty"`
	Shared          *bool             `json:"shared,omitempty"`
	KeyFile         string            `json:"key_file,omitempty"`
	Provider        string            `json:"provider,omitempty"`
	CLIs            string            `json:"clis,omitempty"`
	MaxTasks        int               `json:"max_tasks,omitempty"`
	Caps            []string          `json:"caps,omitempty"`
	LogFile         string            `json:"log_file,omitempty"`
	AllowTools      string            `json:"allow_tools,omitempty"`
	AllowProjects   []c.ProjectID     `json:"allow_projects,omitempty"`
	DenyRemoteCalls bool              `json:"deny_remote_calls,omitempty"`
	RestrictCwd     *bool             `json:"restrict_cwd,omitempty"`
	AllowDirs       []string          `json:"allow_dirs,omitempty"`
	Env             map[string]string `json:"env,omitempty"`
}

var capturedEnvKeys = []string{
	"PATH",
	"Path",
	"HTTP_PROXY",
	"HTTPS_PROXY",
	"ALL_PROXY",
	"NO_PROXY",
	"http_proxy",
	"https_proxy",
	"all_proxy",
	"no_proxy",
	"HOME",
	"USERPROFILE",
	"APPDATA",
	"LOCALAPPDATA",
}

func captureServiceEnv() map[string]string {
	out := make(map[string]string)
	for _, k := range capturedEnvKeys {
		if k == "Path" {
			// Skip duplicate Windows alias if PATH already captured identically.
			if _, ok := out["PATH"]; ok {
				continue
			}
		}
		if v := strings.TrimSpace(os.Getenv(k)); v != "" {
			if k == "Path" {
				out["PATH"] = v
			} else {
				out[k] = v
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func applyConfigEnv(env map[string]string) {
	if len(env) == 0 {
		return
	}
	if pathVal := mergePathEnv(env["PATH"], env["Path"]); pathVal != "" {
		_ = os.Setenv("PATH", pathVal)
	}
	for k, v := range env {
		if strings.EqualFold(k, "PATH") || strings.TrimSpace(v) == "" {
			continue
		}
		if _, exists := os.LookupEnv(k); !exists {
			_ = os.Setenv(k, v)
		}
	}
}

func mergePathEnv(candidates ...string) string {
	cur := os.Getenv("PATH")
	var parts []string
	if cur != "" {
		parts = strings.Split(cur, string(filepath.ListSeparator))
	}
	changed := false
	for _, cand := range candidates {
		if strings.TrimSpace(cand) == "" {
			continue
		}
		for _, entry := range strings.Split(cand, string(filepath.ListSeparator)) {
			entry = strings.TrimSpace(entry)
			if entry == "" || slices.Contains(parts, entry) {
				continue
			}
			parts = append(parts, entry)
			changed = true
		}
	}
	if !changed {
		return ""
	}
	return strings.Join(parts, string(filepath.ListSeparator))
}

func normalizeAgentConfig(cfg agentConfig) (agentConfig, error) {
	if strings.TrimSpace(cfg.WorkDir) == "" {
		cfg.WorkDir = "./data/agent"
	}
	absWork, err := filepath.Abs(cfg.WorkDir)
	if err != nil {
		return cfg, c.Errorf(c.CodeInvalidArgument, "resolve workdir: %v", err)
	}
	cfg.WorkDir = absWork
	if strings.TrimSpace(cfg.Provider) == "" {
		cfg.Provider = "claude"
	}
	if cfg.MaxTasks <= 0 {
		cfg.MaxTasks = 2
	}
	if kf := strings.TrimSpace(cfg.KeyFile); kf != "" {
		absKey, err := filepath.Abs(kf)
		if err != nil {
			return cfg, c.Errorf(c.CodeInvalidArgument, "resolve key_file: %v", err)
		}
		cfg.KeyFile = absKey
	}
	if lf := strings.TrimSpace(cfg.LogFile); lf != "" {
		absLog, err := filepath.Abs(lf)
		if err != nil {
			return cfg, c.Errorf(c.CodeInvalidArgument, "resolve log_file: %v", err)
		}
		cfg.LogFile = absLog
	}
	if len(cfg.FSRoots) > 0 {
		absRoots := make([]string, 0, len(cfg.FSRoots))
		for _, r := range cfg.FSRoots {
			if t := strings.TrimSpace(r); t != "" {
				absR, err := filepath.Abs(t)
				if err != nil {
					return cfg, c.Errorf(c.CodeInvalidArgument, "resolve fs_root %q: %v", t, err)
				}
				absRoots = append(absRoots, absR)
			}
		}
		cfg.FSRoots = absRoots
	}
	if len(cfg.AllowDirs) > 0 {
		absDirs := make([]string, 0, len(cfg.AllowDirs))
		for _, d := range cfg.AllowDirs {
			if t := strings.TrimSpace(d); t != "" {
				absD, err := filepath.Abs(t)
				if err != nil {
					return cfg, c.Errorf(c.CodeInvalidArgument, "resolve allow_dir %q: %v", t, err)
				}
				absDirs = append(absDirs, absD)
			}
		}
		cfg.AllowDirs = absDirs
	}
	return cfg, nil
}

func loadAgentConfig(path string) (agentConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return agentConfig{}, c.Errorf(c.CodeNotFound, "read agent config %s: %v", path, err)
	}
	var cfg agentConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return agentConfig{}, c.Errorf(c.CodeInvalidArgument, "decode agent config %s: %v", path, err)
	}
	return cfg, nil
}

func saveAgentConfig(path string, cfg agentConfig) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return c.Errorf(c.CodeInternal, "create config dir: %v", err)
	}
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return c.Errorf(c.CodeInternal, "marshal agent config: %v", err)
	}
	raw = append(raw, '\n')

	tmp, err := os.CreateTemp(dir, "agent-*.json.tmp")
	if err != nil {
		return c.Errorf(c.CodeInternal, "create temp agent config: %v", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return c.Errorf(c.CodeInternal, "write agent config: %v", err)
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return c.Errorf(c.CodeInternal, "chmod agent config: %v", err)
	}
	if err := tmp.Close(); err != nil {
		return c.Errorf(c.CodeInternal, "close agent config: %v", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return c.Errorf(c.CodeInternal, "persist agent config: %v", err)
	}
	cleanup = false
	return nil
}

func openRotatingLog(path string, maxBytes int64) (*os.File, error) {
	if maxBytes <= 0 {
		maxBytes = defaultMaxLogBytes
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, c.Errorf(c.CodeInternal, "create log dir: %v", err)
	}
	if info, err := os.Stat(path); err == nil && info.Size() >= maxBytes {
		backup := path + ".1"
		if err := os.Remove(backup); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, c.Errorf(c.CodeInternal, "remove old log backup: %v", err)
		}
		if err := os.Rename(path, backup); err != nil {
			return nil, c.Errorf(c.CodeInternal, "rotate log file: %v", err)
		}
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "open log file %s: %v", path, err)
	}
	return f, nil
}
