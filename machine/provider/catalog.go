package provider

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

// CatalogProbe probes installed coding CLIs and local config files to build the
// machine's ClientCatalog snapshot reported during Hello.
type CatalogProbe struct {
	HomeDir    string
	RunCommand func(ctx context.Context, bin string, args ...string) (string, error)
}

func defaultRunCommand(ctx context.Context, bin string, args ...string) (string, error) {
	pCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	resolved := resolveCLIBinary(bin)
	if resolved == "" {
		resolved = bin
	}
	out, err := exec.CommandContext(pCtx, resolved, args...).Output()
	return string(out), err
}

// BuildClientCatalog probes models and supported effort levels for each CLI and IDE.
func BuildClientCatalog(ctx context.Context, availableCLIs, availableIDEs []string, overrides map[string][]string) []c.ClientCapability {
	home, _ := os.UserHomeDir()
	return (CatalogProbe{HomeDir: home, RunCommand: defaultRunCommand}).Build(ctx, availableCLIs, availableIDEs, overrides)
}

// Build builds the bounded ClientCatalog slice using p's home directory and command runner.
func (p CatalogProbe) Build(ctx context.Context, availableCLIs, availableIDEs []string, overrides map[string][]string) []c.ClientCapability {
	if p.RunCommand == nil {
		p.RunCommand = defaultRunCommand
	}
	availCLI := make(map[string]bool, len(availableCLIs))
	for _, cliName := range availableCLIs {
		availCLI[strings.ToLower(strings.TrimSpace(cliName))] = true
	}
	availIDE := make(map[string]bool, len(availableIDEs))
	for _, ideName := range availableIDEs {
		availIDE[strings.ToLower(strings.TrimSpace(ideName))] = true
	}

	var out []c.ClientCapability
	addEntry := func(capEntry c.ClientCapability) {
		capEntry.Models = dedupNonEmpty(append(capEntry.Models, overrides[capEntry.Client]...))
		if capEntry.DefaultModel == "" && len(capEntry.Models) > 0 {
			capEntry.DefaultModel = capEntry.Models[0]
		}
		out = append(out, capEntry)
	}

	agyModels, agyDefault := p.probeAgyModels(ctx, availCLI["agy"])
	if availCLI["agy"] {
		addEntry(c.ClientCapability{
			Client:       "agy",
			Kind:         "cli",
			Backend:      "agy",
			Available:    true,
			DefaultModel: agyDefault,
			Models:       agyModels,
			Efforts:      []string{"none", "low", "medium", "high", "xhigh", "max"},
		})
	}
	if availCLI["claude"] {
		models, defModel := p.probeClaudeModels()
		addEntry(c.ClientCapability{
			Client:       "claude",
			Kind:         "cli",
			Backend:      "claude",
			Available:    true,
			DefaultModel: defModel,
			Models:       models,
			Efforts:      []string{"low", "medium", "high", "xhigh", "max"},
		})
	}
	codexModels, codexDefault := p.probeCodexModels()
	if availCLI["codex"] {
		addEntry(c.ClientCapability{
			Client:       "codex",
			Kind:         "cli",
			Backend:      "codex",
			Available:    true,
			DefaultModel: codexDefault,
			Models:       codexModels,
			Efforts:      []string{"low", "medium", "high", "xhigh"},
		})
	}
	if availCLI["opencode"] {
		models, defModel := p.probeOpenCodeModels(ctx)
		addEntry(c.ClientCapability{
			Client:       "opencode",
			Kind:         "cli",
			Backend:      "opencode",
			Available:    true,
			DefaultModel: defModel,
			Models:       models,
			Efforts:      []string{"low", "medium", "high", "xhigh", "max"},
		})
	}
	if availCLI["gemini"] {
		models, defModel := p.probeGeminiModels()
		addEntry(c.ClientCapability{
			Client:       "gemini",
			Kind:         "cli",
			Backend:      "gemini",
			Available:    true,
			DefaultModel: defModel,
			Models:       models,
			Efforts:      nil,
		})
	}

	if availIDE["agyide"] {
		addEntry(c.ClientCapability{
			Client:       "agyide",
			Kind:         "ide",
			Backend:      "agy",
			Available:    availCLI["agy"],
			DefaultModel: agyDefault,
			Models:       agyModels,
			Efforts:      []string{"none", "low", "medium", "high", "xhigh", "max"},
		})
	}
	if availIDE["gptide"] {
		addEntry(c.ClientCapability{
			Client:       "gptide",
			Kind:         "ide",
			Backend:      "codex",
			Available:    availCLI["codex"],
			DefaultModel: codexDefault,
			Models:       codexModels,
			Efforts:      []string{"low", "medium", "high", "xhigh"},
		})
	}

	return c.BoundClientCatalog(out)
}

func (p CatalogProbe) probeOpenCodeModels(ctx context.Context) ([]string, string) {
	out, err := p.RunCommand(ctx, "opencode", "models")
	var models []string
	if err == nil || out != "" {
		models = parseModelLines(out)
	}
	if len(models) == 0 {
		models = []string{"opencode/big-pickle", "opencode/deepseek-v4.1-flash-free"}
	}
	return models, models[0]
}

func (p CatalogProbe) probeAgyModels(ctx context.Context, hasCLI bool) ([]string, string) {
	var models []string
	var defModel string
	if hasCLI {
		if out, err := p.RunCommand(ctx, "agy", "models"); err == nil || out != "" {
			models = append(models, parseModelLines(out)...)
		}
	}
	if p.HomeDir != "" {
		if cfgDef, cfgModels := readAgyConfigModels(filepath.Join(p.HomeDir, ".gemini", "config", "config.json")); len(cfgModels) > 0 || cfgDef != "" {
			if defModel == "" {
				defModel = cfgDef
			}
			models = append(models, cfgModels...)
		}
		if cliDef, cliModels := readAgyCLISettingsModels(filepath.Join(p.HomeDir, ".gemini", "antigravity-cli", "settings.json")); len(cliModels) > 0 || cliDef != "" {
			if defModel == "" {
				defModel = cliDef
			}
			models = append(models, cliModels...)
		}
	}
	models = append(models, "gemini-4-neon", "gemini-hydrogen", "claude-5.5", "gemini-3.1-pro", "gemini-3.1-flash")
	models = dedupNonEmpty(models)
	if defModel == "" && len(models) > 0 {
		defModel = models[0]
	}
	return models, defModel
}

func (p CatalogProbe) probeClaudeModels() ([]string, string) {
	var models []string
	var defModel string
	if p.HomeDir != "" {
		if raw, err := os.ReadFile(filepath.Join(p.HomeDir, ".claude", "settings.json")); err == nil {
			var doc struct {
				Model string `json:"model"`
			}
			if json.Unmarshal(raw, &doc) == nil && strings.TrimSpace(doc.Model) != "" {
				defModel = strings.TrimSpace(doc.Model)
				models = append(models, defModel)
			}
		}
	}
	models = append(models, "sonnet", "opus", "haiku", "claude-sonnet-5.5", "claude-opus-5.5")
	models = dedupNonEmpty(models)
	if defModel == "" {
		defModel = "sonnet"
	}
	return models, defModel
}

func (p CatalogProbe) probeCodexModels() ([]string, string) {
	var models []string
	var defModel string
	if p.HomeDir != "" {
		if raw, err := os.ReadFile(filepath.Join(p.HomeDir, ".codex", "config.toml")); err == nil {
			if m := extractTOMLTopString(string(raw), "model"); m != "" {
				defModel = m
				models = append(models, m)
			}
		}
	}
	models = append(models, "gpt-5.4", "gpt-5.3-codex", "o4-mini", "gpt-6.1-codex")
	models = dedupNonEmpty(models)
	if defModel == "" {
		defModel = models[0]
	}
	return models, defModel
}

func (p CatalogProbe) probeGeminiModels() ([]string, string) {
	var models []string
	var defModel string
	if p.HomeDir != "" {
		if raw, err := os.ReadFile(filepath.Join(p.HomeDir, ".gemini", "settings.json")); err == nil {
			var doc struct {
				Model string `json:"model"`
			}
			if json.Unmarshal(raw, &doc) == nil && strings.TrimSpace(doc.Model) != "" {
				defModel = strings.TrimSpace(doc.Model)
				models = append(models, defModel)
			}
		}
	}
	models = append(models, "gemini-2.5-pro", "gemini-2.5-flash", "gemini-3.1-pro")
	models = dedupNonEmpty(models)
	if defModel == "" {
		defModel = models[0]
	}
	return models, defModel
}

func readAgyConfigModels(path string) (string, []string) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", nil
	}
	var doc struct {
		Models struct {
			DefaultModelID string `json:"defaultModelId"`
			List           []struct {
				ModelID string `json:"modelId"`
			} `json:"list"`
		} `json:"models"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", nil
	}
	var out []string
	def := strings.TrimSpace(doc.Models.DefaultModelID)
	if def != "" {
		out = append(out, def)
	}
	for _, item := range doc.Models.List {
		if id := strings.TrimSpace(item.ModelID); id != "" {
			out = append(out, id)
		}
	}
	return def, dedupNonEmpty(out)
}

func readAgyCLISettingsModels(path string) (string, []string) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", nil
	}
	var doc struct {
		Model              string `json:"model"`
		CustomModelsConfig struct {
			CustomModels map[string]json.RawMessage `json:"customModels"`
		} `json:"customModelsConfig"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", nil
	}
	var out []string
	def := strings.TrimSpace(doc.Model)
	if def != "" {
		out = append(out, def)
	}
	for k := range doc.CustomModelsConfig.CustomModels {
		if id := strings.TrimSpace(k); id != "" {
			out = append(out, id)
		}
	}
	return def, dedupNonEmpty(out)
}

func extractTOMLTopString(tomlText, key string) string {
	sc := bufio.NewScanner(strings.NewReader(tomlText))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "[") {
			break
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok || strings.TrimSpace(k) != key {
			continue
		}
		v = strings.TrimSpace(v)
		v = strings.Trim(v, `"'`)
		return strings.TrimSpace(v)
	}
	return ""
}

func parseModelLines(out string) []string {
	var models []string
	sc := bufio.NewScanner(strings.NewReader(out))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		// `agy models` outputs "<model-id>\t<display-name>" and writes status lines to stderr.
		id, _, _ := strings.Cut(line, "\t")
		id = strings.TrimSpace(id)
		if id == "" || strings.ContainsAny(id, " \t") {
			continue
		}
		models = append(models, id)
	}
	return dedupNonEmpty(models)
}

func dedupNonEmpty(in []string) []string {
	var out []string
	for _, raw := range in {
		s := strings.TrimSpace(raw)
		if s == "" || slices.Contains(out, s) {
			continue
		}
		out = append(out, s)
	}
	return out
}
