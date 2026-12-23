package contracts

import (
	"fmt"
	"path"
	"slices"
	"strings"
)

// DefaultAgentCLICommands lists coding agent CLI executables blocked by default
// from direct invocation inside remote terminal tools by cross-owner peers.
var DefaultAgentCLICommands = []string{"agy", "claude", "codex", "opencode", "gemini"}

// DeniedCommandsFor returns the merged global and caller-specific command prefix blacklist.
func (m PeerPolicyManifest) DeniedCommandsFor(caller MachineID) []string {
	var out []string
	out = append(out, m.DeniedCommands...)
	for _, r := range m.Rules {
		if r.From == caller {
			out = append(out, r.DeniedCommands...)
			break
		}
	}
	if len(out) == 0 {
		return nil
	}
	norm, err := normalizeDeniedCommands(out)
	if err != nil {
		return out
	}
	return norm
}

// AllowsAgentCLIFor reports whether m explicitly grants caller permission to
// invoke agent CLI commands directly inside remote terminal tools.
func (m PeerPolicyManifest) AllowsAgentCLIFor(caller MachineID) bool {
	for _, r := range m.Rules {
		if r.From == caller {
			return r.AllowAgentCLI
		}
	}
	return false
}

// EvaluatePeerCommand checks whether command violates target's signed command prefix blacklist for caller.
// Self calls (caller == target) are never restricted by the peer command blacklist.
func EvaluatePeerCommand(caller, target MachineID, manifest *PeerPolicyManifest, command string) (matchedPrefix string, blocked bool) {
	if caller == "" || caller == target || manifest == nil {
		return "", false
	}
	return MatchDeniedCommandPrefix(command, manifest.DeniedCommandsFor(caller))
}

// EvaluatePeerTerminalCommand enforces both explicit command prefix blacklists
// and the default cross-owner agent CLI terminal restriction.
// Same-owner peers may invoke agent CLIs unless explicitly blacklisted; cross-owner
// peers are denied by default unless the target explicitly grants AllowAgentCLI.
func EvaluatePeerTerminalCommand(caller, target Machine, manifest *PeerPolicyManifest, command string, extraAgentCLIs []string) (reason string, blocked bool) {
	if caller.ID == "" || caller.ID == target.ID {
		return "", false
	}
	if manifest != nil {
		if prefix, denied := MatchDeniedCommandPrefix(command, manifest.DeniedCommandsFor(caller.ID)); denied {
			return fmt.Sprintf("command blocked by local peer blacklist prefix %q", prefix), true
		}
	}
	sameOwner := caller.Owner != "" && caller.Owner == target.Owner
	allowAgentCLI := manifest != nil && manifest.AllowsAgentCLIFor(caller.ID)
	if !sameOwner && !allowAgentCLI {
		if cli, denied := MatchAgentCLICommand(command, extraAgentCLIs); denied {
			return fmt.Sprintf("agent CLI %q blocked for cross-owner peer in terminal (use mesh_delegate or same-owner machine)", cli), true
		}
	}
	return "", false
}

// MatchAgentCLICommand reports whether command invokes a coding agent CLI binary
// (directly, via full path, with Windows extensions, or through a shell wrapper).
func MatchAgentCLICommand(command string, extraAgentCLIs []string) (matchedCLI string, blocked bool) {
	if strings.TrimSpace(command) == "" {
		return "", false
	}
	cliSet := make(map[string]bool, len(DefaultAgentCLICommands)+len(extraAgentCLIs))
	for _, name := range DefaultAgentCLICommands {
		cliSet[normalizeCommandBase(name)] = true
	}
	for _, name := range extraAgentCLIs {
		if base := normalizeCommandBase(name); base != "" {
			cliSet[base] = true
		}
	}
	return matchAgentCLIDepth(command, cliSet, 0)
}

func matchAgentCLIDepth(command string, cliSet map[string]bool, depth int) (string, bool) {
	if depth > 3 {
		return "", false
	}
	for _, seg := range splitShellCommandSegments(command) {
		tokens := tokenizeShellSegment(seg)
		if cli, denied := matchAgentCLITokens(tokens, cliSet, depth); denied {
			return cli, true
		}
	}
	return "", false
}

func matchAgentCLITokens(tokens []string, cliSet map[string]bool, depth int) (string, bool) {
	i := 0
	for i < len(tokens) {
		tok := tokens[i]
		// Skip PowerShell call operator and leading env assignments (KEY=VAL).
		if tok == "&" || tok == "." {
			i++
			continue
		}
		if isEnvAssignment(tok) {
			i++
			continue
		}
		base := normalizeCommandBase(tok)
		if base == "" {
			i++
			continue
		}
		if cliSet[base] {
			return base, true
		}
		// Unwrap common command wrappers (env, sudo, cmd /c, powershell -Command, bash -c).
		switch base {
		case "env", "sudo", "nohup", "nice", "time":
			i++
			continue
		case "cmd":
			for j := i + 1; j < len(tokens); j++ {
				flag := strings.ToLower(tokens[j])
				if flag == "/c" || flag == "/k" {
					return matchAgentCLIDepth(strings.Join(tokens[j+1:], " "), cliSet, depth+1)
				}
			}
			return "", false
		case "powershell", "pwsh":
			for j := i + 1; j < len(tokens); j++ {
				flag := strings.ToLower(tokens[j])
				if flag == "-command" || flag == "-c" {
					return matchAgentCLIDepth(strings.Join(tokens[j+1:], " "), cliSet, depth+1)
				}
			}
			return "", false
		case "bash", "sh", "zsh":
			for j := i + 1; j < len(tokens); j++ {
				if tokens[j] == "-c" || tokens[j] == "-lc" {
					return matchAgentCLIDepth(strings.Join(tokens[j+1:], " "), cliSet, depth+1)
				}
			}
			return "", false
		default:
			return "", false
		}
	}
	return "", false
}

func isEnvAssignment(tok string) bool {
	eq := strings.IndexByte(tok, '=')
	if eq <= 0 {
		return false
	}
	if strings.ContainsAny(tok[:eq], `/\`) {
		return false
	}
	return true
}

func normalizeCommandBase(tok string) string {
	s := strings.TrimSpace(tok)
	s = strings.Trim(s, `"'`)
	if s == "" {
		return ""
	}
	s = strings.ReplaceAll(s, `\`, `/`)
	s = strings.ToLower(path.Base(s))
	for _, ext := range []string{".exe", ".cmd", ".bat", ".ps1", ".com"} {
		if strings.HasSuffix(s, ext) {
			s = strings.TrimSuffix(s, ext)
			break
		}
	}
	return s
}

func tokenizeShellSegment(seg string) []string {
	var tokens []string
	var cur strings.Builder
	var quote byte
	flush := func() {
		if cur.Len() > 0 {
			tokens = append(tokens, cur.String())
			cur.Reset()
		}
	}
	for i := 0; i < len(seg); i++ {
		ch := seg[i]
		if quote != 0 {
			if ch == quote {
				quote = 0
			} else {
				cur.WriteByte(ch)
			}
			continue
		}
		switch ch {
		case '"', '\'':
			quote = ch
		case ' ', '\t':
			flush()
		default:
			cur.WriteByte(ch)
		}
	}
	flush()
	return tokens
}

// MatchDeniedCommandPrefix checks command (and each shell-separated segment) against denied prefixes
// using case-insensitive, whitespace-collapsed, boundary-aware prefix matching.
func MatchDeniedCommandPrefix(command string, denied []string) (matchedPrefix string, blocked bool) {
	if len(denied) == 0 || strings.TrimSpace(command) == "" {
		return "", false
	}
	normPrefixes := make([]string, 0, len(denied))
	for _, raw := range denied {
		if p := strings.ToLower(strings.Join(strings.Fields(raw), " ")); p != "" {
			normPrefixes = append(normPrefixes, p)
		}
	}
	slices.Sort(normPrefixes)
	normPrefixes = slices.Compact(normPrefixes)
	if len(normPrefixes) == 0 {
		return "", false
	}
	for _, seg := range splitShellCommandSegments(command) {
		normSeg := strings.ToLower(strings.Join(strings.Fields(seg), " "))
		for _, prefix := range normPrefixes {
			if hasCommandPrefix(normSeg, prefix) {
				return prefix, true
			}
		}
	}
	return "", false
}

func splitShellCommandSegments(cmd string) []string {
	var segs []string
	var cur strings.Builder
	var quote byte
	flush := func() {
		if s := strings.TrimSpace(cur.String()); s != "" {
			segs = append(segs, s)
		}
		cur.Reset()
	}
	for i := 0; i < len(cmd); i++ {
		ch := cmd[i]
		if quote != 0 {
			if ch == quote {
				quote = 0
			}
			cur.WriteByte(ch)
			continue
		}
		switch ch {
		case '"', '\'':
			quote = ch
			cur.WriteByte(ch)
		case ';', '|', '&', '\n', '\r':
			// Preserve standalone PowerShell call operator `& 'C:\path\agy.exe'`,
			// while still treating both bytes of `&&` as a segment separator.
			if ch == '&' && strings.TrimSpace(cur.String()) == "" && (i == 0 || cmd[i-1] != '&') && i+1 < len(cmd) && cmd[i+1] != '&' {
				cur.WriteByte(ch)
				continue
			}
			flush()
		default:
			cur.WriteByte(ch)
		}
	}
	flush()
	return segs
}

func hasCommandPrefix(normSeg, normPrefix string) bool {
	if !strings.HasPrefix(normSeg, normPrefix) {
		return false
	}
	if len(normSeg) == len(normPrefix) {
		return true
	}
	return isCommandBoundary(normSeg[len(normPrefix)])
}

func isCommandBoundary(b byte) bool {
	switch b {
	case ' ', '\t', '\r', '\n', ';', '|', '&', '/', '\\', '(', ')', '"', '\'', '=', ',':
		return true
	default:
		return false
	}
}
