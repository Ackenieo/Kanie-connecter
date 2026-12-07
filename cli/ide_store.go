package cli

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

func upsertJSONMCP(path, rootKey, name string, entry map[string]any) error {
	doc := map[string]any{}
	if raw, err := os.ReadFile(path); err == nil && len(strings.TrimSpace(string(raw))) > 0 {
		if err := json.Unmarshal(raw, &doc); err != nil {
			return fmt.Errorf("parse %s: %w", path, err)
		}
	}
	sec, _ := doc[rootKey].(map[string]any)
	if sec == nil {
		sec = map[string]any{}
	}
	sec[name] = entry
	doc[rootKey] = sec

	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(path, append(raw, '\n'), 0o600)
}

func removeJSONMCP(path, rootKey, name string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return nil
	}
	doc := map[string]any{}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	if sec, ok := doc[rootKey].(map[string]any); ok {
		delete(sec, name)
		doc[rootKey] = sec
	}
	out, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(path, append(out, '\n'), 0o600)
}

func hasJSONMCPEntry(path, rootKey, name string) bool {
	raw, err := os.ReadFile(path)
	if err != nil || len(strings.TrimSpace(string(raw))) == 0 {
		return false
	}
	doc := map[string]any{}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return false
	}
	sec, ok := doc[rootKey].(map[string]any)
	if !ok {
		return false
	}
	_, exists := sec[name]
	return exists
}

func upsertCodexTOML(path, name, command string, args []string, env map[string]string) error {
	var existing string
	if raw, err := os.ReadFile(path); err == nil {
		existing = string(raw)
	}
	cleaned := stripTOMLSections(existing, "mcp_servers."+name)
	block := renderCodexTOMLBlock(name, command, args, env)

	var b strings.Builder
	trimmed := strings.TrimRight(cleaned, "\r\n")
	if trimmed != "" {
		b.WriteString(trimmed)
		b.WriteString("\n\n")
	}
	b.WriteString(block)
	return writeFileAtomic(path, []byte(b.String()), 0o600)
}

func removeCodexTOML(path, name string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	cleaned := strings.TrimRight(stripTOMLSections(string(raw), "mcp_servers."+name), "\r\n")
	if cleaned != "" {
		cleaned += "\n"
	}
	return writeFileAtomic(path, []byte(cleaned), 0o600)
}

func hasCodexTOMLEntry(path, name string) bool {
	raw, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	header := "[mcp_servers." + name + "]"
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.TrimSpace(line) == header {
			return true
		}
	}
	return false
}

func stripTOMLSections(content, prefix string) string {
	lines := strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n")
	var kept []string
	skipping := false
	for _, line := range lines {
		tr := strings.TrimSpace(line)
		if strings.HasPrefix(tr, "[") && strings.HasSuffix(tr, "]") && !strings.HasPrefix(tr, "[[") {
			sec := strings.TrimSpace(tr[1 : len(tr)-1])
			skipping = sec == prefix || strings.HasPrefix(sec, prefix+".")
		}
		if !skipping {
			kept = append(kept, line)
		}
	}
	return strings.Join(kept, "\n")
}

func renderCodexTOMLBlock(name, command string, args []string, env map[string]string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "[mcp_servers.%s]\n", name)
	fmt.Fprintf(&b, "command = %s\n", tomlQuote(command))
	quotedArgs := make([]string, len(args))
	for i, a := range args {
		quotedArgs[i] = tomlQuote(a)
	}
	fmt.Fprintf(&b, "args = [%s]\n", strings.Join(quotedArgs, ", "))
	if len(env) > 0 {
		fmt.Fprintf(&b, "\n[mcp_servers.%s.env]\n", name)
		keys := make([]string, 0, len(env))
		for k := range env {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Fprintf(&b, "%s = %s\n", k, tomlQuote(env[k]))
		}
	}
	return b.String()
}

func tomlQuote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func writeSkillFile(path string) error {
	return writeFileAtomic(path, []byte(companionSkillMarkdown), 0o644)
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".mesh-tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	_ = os.Chmod(tmpName, perm)
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}
