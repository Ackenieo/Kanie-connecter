package imgw

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

func findAliasByMachineID(aliases []c.MachineAlias, id c.MachineID) (c.MachineAlias, bool) {
	if id == "" {
		return c.MachineAlias{}, false
	}
	for _, a := range aliases {
		if a.Machine.ID == id {
			return a, true
		}
	}
	return c.MachineAlias{}, false
}

func machineClientCatalog(m c.Machine) []c.ClientCapability {
	if len(m.ClientCatalog) > 0 {
		return m.ClientCatalog
	}
	var out []c.ClientCapability
	seen := map[string]bool{}
	add := func(client, kind, backend string, avail bool, efforts []string) {
		if seen[client] {
			return
		}
		seen[client] = true
		out = append(out, c.ClientCapability{
			Client:    client,
			Kind:      kind,
			Backend:   backend,
			Available: avail,
			Efforts:   efforts,
		})
	}
	for _, capTag := range m.Capabilities {
		if name, ok := strings.CutPrefix(capTag, "cli:"); ok && name != "" {
			eff := []string{"low", "medium", "high", "xhigh"}
			if name == "gemini" {
				eff = nil
			}
			add(name, "cli", name, true, eff)
		}
		if name, ok := strings.CutPrefix(capTag, "provider:"); ok && name != "" {
			add(name, "cli", name, true, []string{"low", "medium", "high"})
		}
	}
	for _, capTag := range m.Capabilities {
		if name, ok := strings.CutPrefix(capTag, "ide:"); ok && name != "" {
			backend := c.LogicalClientBackend(name)
			add(name, "ide", backend, seen[backend], []string{"low", "medium", "high", "xhigh"})
		}
	}
	return out
}

func findClientCapability(catalog []c.ClientCapability, name string) (c.ClientCapability, bool) {
	for _, entry := range catalog {
		if strings.EqualFold(entry.Client, name) {
			return entry, true
		}
	}
	return c.ClientCapability{}, false
}

func defaultAvailableClient(catalog []c.ClientCapability) string {
	for _, entry := range catalog {
		if entry.Available && entry.Kind != "ide" {
			return entry.Client
		}
	}
	for _, entry := range catalog {
		if entry.Available {
			return entry.Client
		}
	}
	return ""
}

func (g *Gateway) formatMachineList(header string, r c.UserRouting, aliases []c.MachineAlias) string {
	if len(aliases) == 0 {
		return header + "\n(暂无可用机器)"
	}
	var b strings.Builder
	b.WriteString(header)
	for _, a := range aliases {
		mark := "  "
		if a.Machine.ID == r.MachineID {
			mark = "* "
		}
		clients := availableClientNames(machineClientCatalog(a.Machine))
		clientDesc := "none"
		if len(clients) > 0 {
			clientDesc = strings.Join(clients, ",")
		}
		fmt.Fprintf(&b, "\n%s/%s  %s  [%s]  clients=[%s]  (%s)",
			mark, a.Alias, a.Machine.Name, g.onlineTag(a.Machine.ID), clientDesc, a.Machine.ID)
	}
	return b.String()
}

func formatClientList(header, active string, catalog []c.ClientCapability) string {
	if len(catalog) == 0 {
		return header + "\n(该机器未上报可用客户端)"
	}
	var b strings.Builder
	b.WriteString(header)
	for _, entry := range catalog {
		mark := "  "
		if strings.EqualFold(entry.Client, active) {
			mark = "* "
		}
		status := "ready"
		if !entry.Available {
			status = "unavailable"
			if entry.Backend != "" {
				status = "needs " + entry.Backend + " CLI"
			}
		}
		fmt.Fprintf(&b, "\n%s%s (%s, %s, default=%s)",
			mark, entry.Client, entry.Kind, status, displayOrDefault(entry.DefaultModel, "default"))
	}
	return b.String()
}

func formatModelList(header, active string, capEntry c.ClientCapability) string {
	if len(capEntry.Models) == 0 {
		return header + "\n(未探测到模型列表，可联系管理员在 agent.json 的 client_models 补充或用 /md default)"
	}
	var b strings.Builder
	b.WriteString(header)
	for _, m := range capEntry.Models {
		mark := "  "
		if strings.EqualFold(m, active) {
			mark = "* "
		}
		fmt.Fprintf(&b, "\n%s%s", mark, m)
	}
	return b.String()
}

func availableClientNames(catalog []c.ClientCapability) []string {
	var out []string
	for _, entry := range catalog {
		if entry.Available {
			out = append(out, entry.Client)
		}
	}
	return out
}

func (g *Gateway) onlineTag(id c.MachineID) string {
	if g.deps.OnlineFn == nil {
		return "unknown"
	}
	if g.deps.OnlineFn(id) {
		return "online"
	}
	return "offline"
}

func containsFold(items []string, target string) bool {
	_, ok := matchFoldExact(items, target)
	return ok
}

func matchFoldExact(items []string, target string) (string, bool) {
	t := strings.TrimSpace(target)
	for _, item := range items {
		if strings.EqualFold(item, t) {
			return item, true
		}
	}
	return "", false
}

func suggestModels(models []string, query string, limit int) []string {
	q := strings.ToLower(strings.TrimSpace(query))
	if q == "" || len(models) == 0 || limit <= 0 {
		return nil
	}
	type scored struct {
		name  string
		score int
	}
	var cands []scored
	for _, m := range models {
		lm := strings.ToLower(m)
		if strings.Contains(lm, q) || strings.Contains(q, lm) {
			cands = append(cands, scored{name: m, score: 0})
			continue
		}
		d := levenshtein(lm, q)
		if d <= max(3, len(q)/2) {
			cands = append(cands, scored{name: m, score: d})
		}
	}
	sort.Slice(cands, func(i, j int) bool {
		if cands[i].score != cands[j].score {
			return cands[i].score < cands[j].score
		}
		return cands[i].name < cands[j].name
	})
	var out []string
	for _, sc := range cands {
		if len(out) >= limit {
			break
		}
		if !slices.Contains(out, sc.name) {
			out = append(out, sc.name)
		}
	}
	return out
}

func levenshtein(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	prev := make([]int, len(rb)+1)
	for j := range prev {
		prev[j] = j
	}
	for i, ca := range ra {
		cur := make([]int, len(rb)+1)
		cur[0] = i + 1
		for j, cb := range rb {
			cost := 1
			if ca == cb {
				cost = 0
			}
			cur[j+1] = min(cur[j]+1, prev[j+1]+1, prev[j]+cost)
		}
		prev = cur
	}
	return prev[len(rb)]
}

func displayOrDefault(val, fallback string) string {
	if strings.TrimSpace(val) == "" {
		return fallback
	}
	return val
}
