package contracts

import (
	"context"
	"encoding/json"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
)

// MaxClientCatalogBytes caps serialized ClientCatalog per machine to protect the 2C2G cloud.
const MaxClientCatalogBytes = 16 << 10

// ClientCapability describes one coding CLI or desktop IDE client exposed by a machine,
// together with its discovered/configured models and supported reasoning effort levels.
type ClientCapability struct {
	Client       string   `json:"client"`
	Kind         string   `json:"kind,omitempty"`          // "cli" | "ide"
	Backend      string   `json:"backend,omitempty"`       // backing CLI name (e.g. "agy" for "agyide")
	Available    bool     `json:"available"`               // runnable on this machine right now
	DefaultModel string   `json:"default_model,omitempty"` // default model when task.Model is empty
	Models       []string `json:"models,omitempty"`
	Efforts      []string `json:"efforts,omitempty"`
}

// UserRouting stores one user's active IM dispatch routing selection.
type UserRouting struct {
	UserID          UserID    `json:"user_id"`
	MachineID       MachineID `json:"machine_id,omitempty"`
	Client          string    `json:"client,omitempty"`
	Model           string    `json:"model,omitempty"`
	Effort          string    `json:"effort,omitempty"`
	DefaultWorkflow string    `json:"default_workflow,omitempty"`
	UpdatedAt       time.Time `json:"updated_at,omitempty"`
}

// RoutingStore persists per-user IM routing preferences (/mesh, /clt, /md, /eft).
type RoutingStore interface {
	GetUserRouting(ctx context.Context, user UserID) (UserRouting, error)
	SetUserRouting(ctx context.Context, r UserRouting) error
}

// MachineAlias pairs a machine with its deterministic 2-letter short alias (+ disambiguating ordinal).
type MachineAlias struct {
	Alias   string
	Prefix  string
	Ordinal int // 1-based index within machines sharing the same Prefix
	Unique  bool
	Machine Machine
}

var supportedEfforts = []string{"none", "low", "medium", "high", "xhigh", "max"}

// SupportedEfforts returns a copy of the canonical effort levels.
func SupportedEfforts() []string {
	return slices.Clone(supportedEfforts)
}

// NormalizeEffort validates raw effort input into canonical lowercase form.
func NormalizeEffort(raw string) (string, bool) {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return "", false
	}
	return v, slices.Contains(supportedEfforts, v)
}

// MachineAliasPrefix derives a deterministic 2-letter lowercase ASCII prefix from a machine name
// (falling back to machine ID characters if fewer than 2 ASCII letters appear in name).
func MachineAliasPrefix(name string, id MachineID) string {
	var letters [2]byte
	n := 0
	for i := 0; i < len(name) && n < 2; i++ {
		b := name[i]
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		if b >= 'a' && b <= 'z' {
			letters[n] = b
			n++
		}
	}
	idBody := strings.TrimPrefix(string(id), PrefixMachine)
	for i := len(idBody) - 1; i >= 0 && n < 2; i-- {
		b := idBody[i]
		if b >= 'A' && b <= 'Z' {
			b += 'a' - 'A'
		}
		if (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') {
			letters[n] = b
			n++
		}
	}
	for n < 2 {
		letters[n] = 'x'
		n++
	}
	return string(letters[:])
}

// AssignMachineAliases deterministically assigns short aliases to non-revoked machines
// within a caller-visible set, ordered by (CreatedAt ASC, ID ASC) so indexes stay stable.
func AssignMachineAliases(machines []Machine) []MachineAlias {
	active := make([]Machine, 0, len(machines))
	for _, m := range machines {
		if !m.Revoked {
			active = append(active, m)
		}
	}
	sort.Slice(active, func(i, j int) bool {
		ti, tj := active[i].CreatedAt, active[j].CreatedAt
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		return active[i].ID < active[j].ID
	})

	counts := make(map[string]int, len(active))
	prefixes := make([]string, len(active))
	for i, m := range active {
		p := MachineAliasPrefix(m.Name, m.ID)
		prefixes[i] = p
		counts[p]++
	}

	seen := make(map[string]int, len(counts))
	out := make([]MachineAlias, 0, len(active))
	for i, m := range active {
		p := prefixes[i]
		seen[p]++
		ord := seen[p]
		unique := counts[p] == 1
		alias := p
		if !unique {
			alias = p + strconv.Itoa(ord)
		}
		out = append(out, MachineAlias{
			Alias:   alias,
			Prefix:  p,
			Ordinal: ord,
			Unique:  unique,
			Machine: m,
		})
	}
	return out
}

// ResolveMachineAlias matches user input against assigned short aliases (accepting both
// `<prefix>` and `<prefix>1` when unique), exact machine ID, or unambiguous machine name.
func ResolveMachineAlias(aliases []MachineAlias, input string) (MachineAlias, bool) {
	q := strings.ToLower(strings.TrimSpace(input))
	if q == "" {
		return MachineAlias{}, false
	}
	for _, a := range aliases {
		if a.Alias == q {
			return a, true
		}
		if a.Unique && a.Prefix+"1" == q {
			return a, true
		}
	}
	for _, a := range aliases {
		if strings.ToLower(string(a.Machine.ID)) == q {
			return a, true
		}
	}
	var nameMatches []MachineAlias
	for _, a := range aliases {
		if strings.ToLower(a.Machine.Name) == q {
			nameMatches = append(nameMatches, a)
		}
	}
	if len(nameMatches) == 1 {
		return nameMatches[0], true
	}
	return MachineAlias{}, false
}

// CloneClientCatalog deep-clones a ClientCatalog slice.
func CloneClientCatalog(in []ClientCapability) []ClientCapability {
	if len(in) == 0 {
		return nil
	}
	out := make([]ClientCapability, len(in))
	for i, c := range in {
		c.Models = slices.Clone(c.Models)
		c.Efforts = slices.Clone(c.Efforts)
		out[i] = c
	}
	return out
}

// BoundClientCatalog trims ClientCatalog models/entries so its JSON encoding fits
// within MaxClientCatalogBytes (2C2G bound).
func BoundClientCatalog(in []ClientCapability) []ClientCapability {
	out := CloneClientCatalog(in)
	if len(out) == 0 {
		return nil
	}
	for {
		b, err := json.Marshal(out)
		if err == nil && len(b) <= MaxClientCatalogBytes {
			return out
		}
		trimmed := false
		for i := len(out) - 1; i >= 0; i-- {
			if len(out[i].Models) > 1 {
				half := len(out[i].Models) / 2
				if half < 1 {
					half = 1
				}
				out[i].Models = out[i].Models[:half]
				trimmed = true
				break
			}
		}
		if trimmed {
			continue
		}
		if len(out) <= 1 {
			return out
		}
		out = out[:len(out)-1]
	}
}

// LogicalClientBackend maps logical IDE clients to their backing headless CLI.
func LogicalClientBackend(client string) string {
	switch strings.ToLower(strings.TrimSpace(client)) {
	case "agyide":
		return "agy"
	case "gptide":
		return "codex"
	default:
		return strings.ToLower(strings.TrimSpace(client))
	}
}

// MachineSupportsClient reports whether machine m can run the requested client.
func MachineSupportsClient(m Machine, client string) bool {
	c := strings.ToLower(strings.TrimSpace(client))
	if c == "" {
		return true
	}
	for _, entry := range m.ClientCatalog {
		if strings.EqualFold(entry.Client, c) {
			return entry.Available
		}
	}
	backend := LogicalClientBackend(c)
	return slices.Contains(m.Capabilities, "cli:"+c) ||
		slices.Contains(m.Capabilities, "cli:"+backend) ||
		slices.Contains(m.Capabilities, "provider:"+c) ||
		slices.Contains(m.Capabilities, "provider:"+backend)
}
