package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/daemon"
	"github.com/machine-mesh/mesh/machine/tunnel"
)

func runPeerCmd(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "usage: meshagent peer <list|grant|revoke|set-default|deny-cmd|allow-cmd|peers|verify> [flags]")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "list":
		return runPeerList(rest, out)
	case "grant":
		return runPeerGrant(ctx, rest, out)
	case "revoke":
		return runPeerRevoke(ctx, rest, out)
	case "set-default":
		return runPeerSetDefault(ctx, rest, out)
	case "deny-cmd":
		return runPeerDenyCmd(ctx, rest, out)
	case "allow-cmd":
		return runPeerAllowCmd(ctx, rest, out)
	case "peers":
		return runPeerCacheList(rest, out)
	case "verify":
		return runPeerVerify(rest, out)
	default:
		return c.Errorf(c.CodeInvalidArgument, "unknown peer subcommand %q (expected list|grant|revoke|set-default|deny-cmd|allow-cmd|peers|verify)", sub)
	}
}

func loadLocalPeerContext(workDir string, explicitMachine string) (c.MachineID, tunnel.EphemeralCert, c.PeerPolicyManifest, bool, error) {
	idPath := filepath.Join(workDir, identityFileName)
	mid := c.MachineID(strings.TrimSpace(explicitMachine))
	if mid == "" {
		if id, ok, err := readSavedIdentity(idPath); err == nil && ok {
			mid = id.MachineID
		}
	}
	certPath := filepath.Join(workDir, daemon.PeerIdentityFileName)
	ec, err := tunnel.LoadOrCreateCert(certPath)
	if err != nil {
		return "", tunnel.EphemeralCert{}, c.PeerPolicyManifest{}, false, err
	}
	polPath := filepath.Join(workDir, daemon.PeerPolicyFileName)
	existing, exists, err := daemon.ReadVerifiedPeerPolicyFile(polPath, mid, ec.PublicKey())
	if err != nil {
		return "", tunnel.EphemeralCert{}, c.PeerPolicyManifest{}, false, err
	}
	if exists && mid == "" {
		mid = existing.Machine
	}
	if mid == "" {
		return "", tunnel.EphemeralCert{}, c.PeerPolicyManifest{}, false, c.Errorf(c.CodeInvalidArgument, "machine id unknown; register first or pass -machine <id>")
	}
	return mid, ec, existing, exists, nil
}

func mutateAndSavePeerPolicy(ctx context.Context, workDir, explicitMachine string, mutate func(*c.PeerPolicyManifest) error) (c.PeerPolicyManifest, string, error) {
	mid, ec, existing, exists, err := loadLocalPeerContext(workDir, explicitMachine)
	if err != nil {
		return c.PeerPolicyManifest{}, "", err
	}
	next := c.PeerPolicyManifest{
		Machine:        mid,
		Revision:       1,
		AllowSameOwner: true,
		Rules:          []c.PeerPolicyEntry{},
	}
	if exists {
		next = c.ClonePeerPolicy(existing)
		next.Revision = existing.Revision + 1
	}
	if err := mutate(&next); err != nil {
		return c.PeerPolicyManifest{}, "", err
	}
	next.Machine = mid
	next.IssuedAt = time.Now().UTC()
	signed, err := c.SignPeerPolicy(ec.PrivateKey(), next)
	if err != nil {
		return c.PeerPolicyManifest{}, "", err
	}
	if err := writePeerPolicyFileAtomic(filepath.Join(workDir, daemon.PeerPolicyFileName), signed); err != nil {
		return c.PeerPolicyManifest{}, "", err
	}
	syncState := "pending"
	if tryReloadDaemonPeerPolicy(ctx, workDir) == nil {
		syncState = "live"
	}
	return signed, syncState, nil
}

func runPeerList(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("peer list", flag.ContinueOnError)
	wd := fs.String("workdir", "./data/agent", "meshagent workdir")
	mid := fs.String("machine", "", "optional machine id override")
	jsonOut := fs.Bool("json", false, "emit JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	mID, ec, existing, exists, err := loadLocalPeerContext(*wd, *mid)
	if err != nil {
		return err
	}
	if !exists {
		existing = c.PeerPolicyManifest{
			Version:        c.PeerPolicyVersion,
			Machine:        mID,
			PubKey:         ec.PublicKey(),
			Revision:       0,
			AllowSameOwner: true,
			Rules:          []c.PeerPolicyEntry{},
		}
	}
	if *jsonOut {
		return writePrettyJSON(out, existing)
	}
	fmt.Fprintf(out, "machine=%s fingerprint=%s rev=%d allow_same_owner=%v\n",
		existing.Machine, c.PubKeyFingerprint(ec.PublicKey()), existing.Revision, existing.AllowSameOwner)
	if len(existing.DeniedCommands) > 0 {
		fmt.Fprintf(out, "  denied_commands=%s\n", strings.Join(existing.DeniedCommands, ","))
	}
	for _, r := range existing.Rules {
		tools := strings.Join(r.Tools, ",")
		if len(r.Tools) == 0 {
			tools = "(denied)"
		}
		exp := ""
		if r.ExpiresAt != nil {
			exp = " expires=" + r.ExpiresAt.UTC().Format(time.RFC3339)
		}
		denied := ""
		if len(r.DeniedCommands) > 0 {
			denied = " denied_commands=" + strings.Join(r.DeniedCommands, ",")
		}
		allowCLI := ""
		if r.AllowAgentCLI {
			allowCLI = " allow_agent_cli=true"
		}
		fmt.Fprintf(out, "  from=%s tools=%s%s%s%s\n", r.From, tools, allowCLI, denied, exp)
	}
	return nil
}

func runPeerGrant(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("peer grant", flag.ContinueOnError)
	wd := fs.String("workdir", "./data/agent", "meshagent workdir")
	mid := fs.String("machine", "", "optional machine id override")
	from := fs.String("from", "", "caller machine id to authorize")
	tools := fs.String("tools", "", "comma-separated tools (e.g. console_exec,file_transfer or *)")
	denyCmds := fs.String("deny-cmds", "", "optional comma-separated command prefix blacklist for this caller")
	allowAgentCLI := fs.Bool("allow-agent-cli", false, "allow this cross-owner caller to invoke agent CLIs directly in terminal tools")
	expires := fs.String("expires", "", "optional expiry duration (e.g. 24h)")
	jsonOut := fs.Bool("json", false, "emit JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var setDenyCmds bool
	var setAllowAgentCLI bool
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "deny-cmds" {
			setDenyCmds = true
		}
		if f.Name == "allow-agent-cli" {
			setAllowAgentCLI = true
		}
	})
	fromID := c.MachineID(strings.TrimSpace(*from))
	toolList := splitCaps(*tools)
	denyList := splitCaps(*denyCmds)
	if fromID == "" || len(toolList) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "-from and -tools are required")
	}
	var expPtr *time.Time
	if raw := strings.TrimSpace(*expires); raw != "" {
		dur, err := time.ParseDuration(raw)
		if err != nil || dur <= 0 {
			return c.Errorf(c.CodeInvalidArgument, "invalid -expires %q", raw)
		}
		t := time.Now().UTC().Add(dur).Truncate(time.Second)
		expPtr = &t
	}
	signed, syncState, err := mutateAndSavePeerPolicy(ctx, *wd, *mid, func(m *c.PeerPolicyManifest) error {
		found := false
		for i := range m.Rules {
			if m.Rules[i].From == fromID {
				m.Rules[i].Tools = slices.Clone(toolList)
				m.Rules[i].ExpiresAt = expPtr
				if setDenyCmds {
					m.Rules[i].DeniedCommands = slices.Clone(denyList)
				}
				if setAllowAgentCLI {
					m.Rules[i].AllowAgentCLI = *allowAgentCLI
				}
				found = true
				break
			}
		}
		if !found {
			m.Rules = append(m.Rules, c.PeerPolicyEntry{
				From:           fromID,
				Tools:          slices.Clone(toolList),
				DeniedCommands: slices.Clone(denyList),
				AllowAgentCLI:  *allowAgentCLI,
				ExpiresAt:      expPtr,
			})
		}
		return nil
	})
	if err != nil {
		return err
	}
	if *jsonOut {
		return writePrettyJSON(out, signed)
	}
	fmt.Fprintf(out, "ok=true rev=%d from=%s tools=%s synced=%s\n", signed.Revision, fromID, strings.Join(toolList, ","), syncState)
	return nil
}

func runPeerRevoke(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("peer revoke", flag.ContinueOnError)
	wd := fs.String("workdir", "./data/agent", "meshagent workdir")
	mid := fs.String("machine", "", "optional machine id override")
	from := fs.String("from", "", "caller machine id to revoke or explicitly deny")
	deny := fs.Bool("deny", false, "write explicit deny entry (overrides allow_same_owner)")
	jsonOut := fs.Bool("json", false, "emit JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	fromID := c.MachineID(strings.TrimSpace(*from))
	if fromID == "" {
		return c.Errorf(c.CodeInvalidArgument, "-from is required")
	}
	signed, syncState, err := mutateAndSavePeerPolicy(ctx, *wd, *mid, func(m *c.PeerPolicyManifest) error {
		if *deny {
			for i := range m.Rules {
				if m.Rules[i].From == fromID {
					m.Rules[i].Tools = []string{}
					m.Rules[i].ExpiresAt = nil
					return nil
				}
			}
			m.Rules = append(m.Rules, c.PeerPolicyEntry{From: fromID, Tools: []string{}})
			return nil
		}
		filtered := make([]c.PeerPolicyEntry, 0, len(m.Rules))
		for _, r := range m.Rules {
			if r.From != fromID {
				filtered = append(filtered, r)
			}
		}
		m.Rules = filtered
		return nil
	})
	if err != nil {
		return err
	}
	if *jsonOut {
		return writePrettyJSON(out, signed)
	}
	action := "removed"
	if *deny {
		action = "denied"
	}
	fmt.Fprintf(out, "ok=true rev=%d from=%s action=%s synced=%s\n", signed.Revision, fromID, action, syncState)
	return nil
}

func runPeerSetDefault(ctx context.Context, args []string, out io.Writer) error {
	fs := flag.NewFlagSet("peer set-default", flag.ContinueOnError)
	wd := fs.String("workdir", "./data/agent", "meshagent workdir")
	mid := fs.String("machine", "", "optional machine id override")
	sameOwner := fs.Bool("same-owner", true, "allow unlisted same-owner machines by default")
	jsonOut := fs.Bool("json", false, "emit JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var setFlag bool
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "same-owner" {
			setFlag = true
		}
	})
	if !setFlag {
		return c.Errorf(c.CodeInvalidArgument, "-same-owner=<true|false> is required")
	}
	signed, syncState, err := mutateAndSavePeerPolicy(ctx, *wd, *mid, func(m *c.PeerPolicyManifest) error {
		m.AllowSameOwner = *sameOwner
		return nil
	})
	if err != nil {
		return err
	}
	if *jsonOut {
		return writePrettyJSON(out, signed)
	}
	fmt.Fprintf(out, "ok=true rev=%d allow_same_owner=%v synced=%s\n", signed.Revision, signed.AllowSameOwner, syncState)
	return nil
}

func runPeerDenyCmd(ctx context.Context, args []string, out io.Writer) error {
	return updatePeerDeniedCommands(ctx, "deny-cmd", args, true, out)
}

func runPeerAllowCmd(ctx context.Context, args []string, out io.Writer) error {
	return updatePeerDeniedCommands(ctx, "allow-cmd", args, false, out)
}

func updatePeerDeniedCommands(ctx context.Context, sub string, args []string, add bool, out io.Writer) error {
	fs := flag.NewFlagSet("peer "+sub, flag.ContinueOnError)
	wd := fs.String("workdir", "./data/agent", "meshagent workdir")
	mid := fs.String("machine", "", "optional machine id override")
	from := fs.String("from", "", "optional caller machine id (defaults to global blacklist)")
	cmds := fs.String("cmd", "", "comma-separated command prefixes (e.g. rm -rf,sudo,shutdown)")
	jsonOut := fs.Bool("json", false, "emit JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	prefixes := splitCaps(*cmds)
	if len(prefixes) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "-cmd is required")
	}
	normTargets := make([]string, 0, len(prefixes))
	for _, p := range prefixes {
		if n := strings.ToLower(strings.Join(strings.Fields(p), " ")); n != "" {
			normTargets = append(normTargets, n)
		}
	}
	if len(normTargets) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "-cmd contains no valid command prefixes")
	}
	fromID := c.MachineID(strings.TrimSpace(*from))
	signed, syncState, err := mutateAndSavePeerPolicy(ctx, *wd, *mid, func(m *c.PeerPolicyManifest) error {
		apply := func(cur []string) []string {
			if add {
				return append(slices.Clone(cur), normTargets...)
			}
			var kept []string
			for _, item := range cur {
				normItem := strings.ToLower(strings.Join(strings.Fields(item), " "))
				if !slices.Contains(normTargets, normItem) {
					kept = append(kept, item)
				}
			}
			return kept
		}
		if fromID == "" {
			m.DeniedCommands = apply(m.DeniedCommands)
			return nil
		}
		for i := range m.Rules {
			if m.Rules[i].From == fromID {
				m.Rules[i].DeniedCommands = apply(m.Rules[i].DeniedCommands)
				return nil
			}
		}
		return c.Errorf(c.CodeNotFound, "peer rule for %s not found; grant it first or omit -from for global blacklist", fromID)
	})
	if err != nil {
		return err
	}
	if *jsonOut {
		return writePrettyJSON(out, signed)
	}
	scope := "global"
	if fromID != "" {
		scope = string(fromID)
	}
	action := "removed"
	if add {
		action = "added"
	}
	fmt.Fprintf(out, "ok=true rev=%d scope=%s action=%s cmds=%s synced=%s\n",
		signed.Revision, scope, action, strings.Join(normTargets, ","), syncState)
	return nil
}

func runPeerCacheList(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("peer peers", flag.ContinueOnError)
	wd := fs.String("workdir", "./data/agent", "meshagent workdir")
	jsonOut := fs.Bool("json", false, "emit JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	raw, err := os.ReadFile(filepath.Join(*wd, daemon.PeerPolicyCacheFileName))
	if err != nil {
		if os.IsNotExist(err) {
			fmt.Fprintln(out, "(no cached peer policies)")
			return nil
		}
		return err
	}
	var cache struct {
		Peers map[c.MachineID]daemon.CachedPeerPolicy `json:"peers"`
	}
	if err := json.Unmarshal(raw, &cache); err != nil {
		return c.Errorf(c.CodeUnauthenticated, "corrupt peer_policy_cache.json: %v", err)
	}
	if *jsonOut {
		return writePrettyJSON(out, cache.Peers)
	}
	for mid, entry := range cache.Peers {
		valid := c.VerifyPeerPolicy(entry.Manifest, mid, ed25519.PublicKey(entry.PubKey), 1) == nil
		fmt.Fprintf(out, "%s\towner=%s\trev=%d\tallow_same_owner=%v\tvalid=%v\tfp=%s\n",
			mid, entry.Owner, entry.Manifest.Revision, entry.Manifest.AllowSameOwner, valid, c.PubKeyFingerprint(entry.PubKey))
	}
	return nil
}

func runPeerVerify(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("peer verify", flag.ContinueOnError)
	wd := fs.String("workdir", "./data/agent", "meshagent workdir")
	mid := fs.String("machine", "", "optional machine id override")
	if err := fs.Parse(args); err != nil {
		return err
	}
	certPath := filepath.Join(*wd, daemon.PeerIdentityFileName)
	ec, err := tunnel.LoadOrCreateCert(certPath)
	if err != nil {
		return err
	}
	polPath := filepath.Join(*wd, daemon.PeerPolicyFileName)
	m, exists, err := daemon.ReadVerifiedPeerPolicyFile(polPath, c.MachineID(strings.TrimSpace(*mid)), ec.PublicKey())
	if err != nil {
		return err
	}
	if exists {
		fmt.Fprintf(out, "local=ok machine=%s rev=%d fp=%s\n", m.Machine, m.Revision, c.PubKeyFingerprint(ec.PublicKey()))
	} else {
		fmt.Fprintf(out, "local=absent fp=%s\n", c.PubKeyFingerprint(ec.PublicKey()))
	}
	cachePath := filepath.Join(*wd, daemon.PeerPolicyCacheFileName)
	if raw, rErr := os.ReadFile(cachePath); rErr == nil {
		var cache struct {
			Peers map[c.MachineID]daemon.CachedPeerPolicy `json:"peers"`
		}
		if err := json.Unmarshal(raw, &cache); err != nil {
			return c.Errorf(c.CodeUnauthenticated, "corrupt peer_policy_cache.json: %v", err)
		}
		for peerID, entry := range cache.Peers {
			if err := c.VerifyPeerPolicy(entry.Manifest, peerID, ed25519.PublicKey(entry.PubKey), 1); err != nil {
				return c.Errorf(c.CodeUnauthenticated, "peer %s cache verification failed: %v", peerID, err)
			}
		}
		fmt.Fprintf(out, "cache=ok peers=%d\n", len(cache.Peers))
	}
	return nil
}

func tryReloadDaemonPeerPolicy(ctx context.Context, workDir string) error {
	epRaw, err := os.ReadFile(filepath.Join(workDir, "local.endpoint"))
	if err != nil {
		return err
	}
	secRaw, err := os.ReadFile(filepath.Join(workDir, "local.secret"))
	if err != nil {
		return err
	}
	ep := strings.TrimSpace(string(epRaw))
	base := strings.TrimSuffix(ep, "/mcp/local")
	if base == "" || base == ep {
		return c.Errorf(c.CodeUnavailable, "unexpected local endpoint")
	}
	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, base+"/local/peer-policy/reload", bytes.NewReader(nil))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(secRaw)))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return c.Errorf(c.CodeFromHTTP(resp.StatusCode), "reload failed: %s", strings.TrimSpace(string(body)))
	}
	return nil
}

func writePeerPolicyFileAtomic(path string, m c.PeerPolicyManifest) error {
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".peer-policy-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	_, wErr := tmp.Write(raw)
	cErr := tmp.Close()
	if wErr != nil || cErr != nil {
		_ = os.Remove(tmpPath)
		return c.Errorf(c.CodeInternal, "write peer policy failed")
	}
	_ = os.Chmod(tmpPath, 0o600)
	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

func writePrettyJSON(out io.Writer, v any) error {
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
