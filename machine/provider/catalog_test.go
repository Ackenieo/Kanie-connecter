package provider

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"

	c "github.com/machine-mesh/mesh/contracts"
)

func TestCatalogProbeBuildsCLIsIDEsAndOverrides(t *testing.T) {
	home := t.TempDir()
	if err := os.MkdirAll(filepath.Join(home, ".gemini", "config"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, ".gemini", "config", "config.json"),
		[]byte(`{"models":{"defaultModelId":"gemini-4-neon","list":[{"modelId":"gemini-4-neon"},{"modelId":"claude-5.5"}]}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(home, ".codex"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, ".codex", "config.toml"),
		[]byte("model = \"gpt-5.4-custom\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	probe := CatalogProbe{
		HomeDir: home,
		RunCommand: func(_ context.Context, bin string, _ ...string) (string, error) {
			if bin == "opencode" {
				return "opencode/big-pickle\nopencode/deepseek-v4.1-flash-free\n", nil
			}
			return "", nil
		},
	}

	catalog := probe.Build(
		context.Background(),
		[]string{"opencode", "codex"},
		[]string{"agyide", "gptide"},
		map[string][]string{"opencode": {"opencode/custom-pro"}},
	)

	byName := map[string]c.ClientCapability{}
	for _, entry := range catalog {
		byName[entry.Client] = entry
	}

	oc, ok := byName["opencode"]
	if !ok || !oc.Available || !slices.Contains(oc.Models, "opencode/custom-pro") {
		t.Fatalf("unexpected opencode entry: %+v", oc)
	}
	agyIDE, ok := byName["agyide"]
	if !ok || agyIDE.Available || agyIDE.Backend != "agy" || !slices.Contains(agyIDE.Models, "claude-5.5") {
		t.Fatalf("unexpected agyide entry without agy CLI: %+v", agyIDE)
	}
	gptIDE, ok := byName["gptide"]
	if !ok || !gptIDE.Available || gptIDE.Backend != "codex" || !slices.Contains(gptIDE.Models, "gpt-5.4-custom") {
		t.Fatalf("unexpected gptide entry with codex CLI: %+v", gptIDE)
	}
}

func TestOpenCodeBuildArgsWithModelAndEffort(t *testing.T) {
	flags := parseOpenCodeSupportedFlags("--auto --standalone")
	got := buildOpenCodeArgs(flags, true, "opencode/big-pickle", "high")
	want := []string{"run", "--format", "json", "--model", "opencode/big-pickle#high", "--auto", "--standalone"}
	if !slices.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestParseModelLinesHandlesAgyTabColumns(t *testing.T) {
	raw := "Fetching available models...\ngemini-4-neon-high\tGemini 4 Neon (High)\nclaude-opus-5-5-high\tClaude Opus 5.5 (High)\n"
	got := parseModelLines(raw)
	want := []string{"gemini-4-neon-high", "claude-opus-5-5-high"}
	if !slices.Equal(got, want) {
		t.Fatalf("parseModelLines got %v, want %v", got, want)
	}
}
