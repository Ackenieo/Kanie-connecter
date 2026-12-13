// Command meshagent runs on each registered machine as a dedicated OS user,
// connecting outbound to meshd and exposing local console/CLI/workspace MCP
// capabilities to the authority agent.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/machine/daemon"
	"github.com/Ackenieo/ssrconnecter/machine/provider"
	"github.com/Ackenieo/ssrconnecter/machine/wsclient"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "mcp-stdio":
			if err := daemon.RunMCPStdio(os.Args[2:]); err != nil {
				fmt.Fprintln(os.Stderr, "mcp-stdio:", err)
				os.Exit(1)
			}
			return
		case "mcp-config":
			if err := runMCPConfigCmd(os.Args[2:]); err != nil {
				fmt.Fprintln(os.Stderr, "mcp-config:", err)
				os.Exit(1)
			}
			return
		case "service":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			err := runServiceCmd(ctx, os.Args[2:], os.Stdout)
			stop()
			if err != nil {
				fmt.Fprintln(os.Stderr, "service:", err)
				os.Exit(1)
			}
			return
		}
	}

	configPath := flag.String("config", "", "path to persistent agent.json config file")
	logFile := flag.String("log-file", "", "optional rotating log file path")
	cloudURL := flag.String("cloud", "ws://127.0.0.1:8080/v1/machine/connect", "meshd WebSocket URL")
	vcsURL := flag.String("vcs", "", "meshd Git Smart-HTTP base URL (derived from -cloud if empty)")
	xferURL := flag.String("xfer", "", "meshd file transfer HTTP base URL (derived from -cloud if empty)")
	registerURL := flag.String("register-url", "", "meshd machine self-register URL (derived from -cloud if empty)")
	inMemory := flag.Bool("inmemory", false, "use in-memory workspace instead of git wsclient")
	token := flag.String("token", os.Getenv("MESH_MACHINE_TOKEN"), "machine bearer token")
	keyFile := flag.String("key", os.Getenv("MESH_KEY_FILE"), "server startup private key file (auto-saved to <workdir>/mesh.key)")
	name := flag.String("name", "", "machine name (defaults to hostname)")
	owner := flag.String("owner", "", "optional owner user id")
	workDir := flag.String("workdir", "./data/agent", "local workspaces directory")
	fsRoots := flag.String("fs-roots", "", "comma-separated allowed filesystem roots for file transfers (defaults to -workdir)")
	prov := flag.String("provider", "claude", "authority agent CLI provider (agy|claude|codex|opencode|gemini|script)")
	clis := flag.String("clis", "", "comma-separated available CLIs to register (defaults to auto-detecting PATH + -provider)")
	maxTasks := flag.Int("max-tasks", 2, "maximum concurrent tasks")
	caps := flag.String("caps", "", "comma-separated extra machine capabilities")
	flag.Parse()

	cfg := agentConfig{
		CloudURL:    *cloudURL,
		VCSURL:      *vcsURL,
		XferURL:     *xferURL,
		RegisterURL: *registerURL,
		InMemory:    *inMemory,
		WorkDir:     *workDir,
		FSRoots:     splitCaps(*fsRoots),
		Name:        *name,
		Owner:       c.UserID(strings.TrimSpace(*owner)),
		KeyFile:     *keyFile,
		Provider:    *prov,
		CLIs:        *clis,
		MaxTasks:    *maxTasks,
		Caps:        splitCaps(*caps),
		LogFile:     *logFile,
	}
	if cp := strings.TrimSpace(*configPath); cp != "" {
		loaded, err := loadAgentConfig(cp)
		if err != nil {
			log.Fatal(err)
		}
		setFlags := make(map[string]bool)
		flag.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })
		cfg = mergeAgentFlags(loaded, cfg, setFlags)
	}
	var err error
	cfg, err = normalizeAgentConfig(cfg)
	if err != nil {
		log.Fatal(err)
	}
	applyConfigEnv(cfg.Env)

	if cfg.LogFile != "" {
		lf, err := openRotatingLog(cfg.LogFile, defaultMaxLogBytes)
		if err != nil {
			log.Fatal(err)
		}
		defer lf.Close()
		log.SetOutput(lf)
	}

	derivedVCS := cfg.VCSURL
	if derivedVCS == "" && !cfg.InMemory {
		derivedVCS = deriveVCSURL(cfg.CloudURL)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	availCLIs := resolveAvailableCLIs(cfg.CLIs, cfg.Provider)
	regCaps := appendCLICaps(cfg.Caps, cfg.Provider, availCLIs)
	id, err := resolveMachineIdentity(ctx, registerOpts{
		CloudURL:       cfg.CloudURL,
		RegisterURL:    cfg.RegisterURL,
		WorkDir:        cfg.WorkDir,
		Name:           cfg.Name,
		Owner:          cfg.Owner,
		Token:          *token,
		KeyFile:        cfg.KeyFile,
		ExtraCaps:      regCaps,
		WaitForNetwork: true,
	})
	if err != nil {
		log.Fatal(err)
	}

	var ws c.Workspace
	if cfg.InMemory || derivedVCS == "" {
		ws = wsclient.NewInMemory(c.SystemClock{})
	} else {
		var err error
		ws, err = wsclient.NewGit(wsclient.Config{
			RemoteBaseURL: derivedVCS,
			Token:         id.Token,
			CacheDir:      filepath.Join(cfg.WorkDir, "cache"),
			WorktreesDir:  filepath.Join(cfg.WorkDir, "worktrees"),
		}, c.SystemClock{})
		if err != nil {
			log.Fatal(err)
		}
	}

	derivedXfer := strings.TrimSpace(cfg.XferURL)
	if derivedXfer == "" {
		derivedXfer = deriveHTTPURL(cfg.CloudURL, "")
	}
	d := daemon.New(daemon.Config{
		CloudURL:      cfg.CloudURL,
		XferURL:       derivedXfer,
		Token:         id.Token,
		KeyFile:       cfg.KeyFile,
		MachineID:     id.MachineID,
		WorkDir:       cfg.WorkDir,
		FSRoots:       cfg.FSRoots,
		Provider:      cfg.Provider,
		AvailableCLIs: availCLIs,
		MaxTasks:      cfg.MaxTasks,
		ExtraCaps:     cfg.Caps,
	}, ws)

	log.Printf("meshagent starting (machine_id=%s, name=%s, cloud=%s, vcs=%s, inmemory=%v, provider=%s, clis=%v, tools=%d)",
		id.MachineID, id.Name, cfg.CloudURL, derivedVCS, cfg.InMemory, cfg.Provider, availCLIs, len(d.ToolSpecs()))
	if err := d.Run(ctx); err != nil {
		log.Fatal(err)
	}
}

func mergeAgentFlags(base, over agentConfig, setFlags map[string]bool) agentConfig {
	if setFlags["cloud"] {
		base.CloudURL = over.CloudURL
	}
	if setFlags["vcs"] {
		base.VCSURL = over.VCSURL
	}
	if setFlags["xfer"] {
		base.XferURL = over.XferURL
	}
	if setFlags["register-url"] {
		base.RegisterURL = over.RegisterURL
	}
	if setFlags["inmemory"] {
		base.InMemory = over.InMemory
	}
	if setFlags["workdir"] {
		base.WorkDir = over.WorkDir
	}
	if setFlags["fs-roots"] {
		base.FSRoots = over.FSRoots
	}
	if setFlags["name"] {
		base.Name = over.Name
	}
	if setFlags["owner"] {
		base.Owner = over.Owner
	}
	if setFlags["key"] {
		base.KeyFile = over.KeyFile
	}
	if setFlags["provider"] {
		base.Provider = over.Provider
	}
	if setFlags["clis"] {
		base.CLIs = over.CLIs
	}
	if setFlags["max-tasks"] {
		base.MaxTasks = over.MaxTasks
	}
	if setFlags["caps"] {
		base.Caps = over.Caps
	}
	if setFlags["log-file"] {
		base.LogFile = over.LogFile
	}
	return base
}

func resolveAvailableCLIs(clisFlag, primary string) []string {
	var list []string
	if strings.TrimSpace(clisFlag) != "" {
		list = splitCaps(clisFlag)
	} else {
		list = provider.DetectAvailableCLIs()
	}
	if p := strings.ToLower(strings.TrimSpace(primary)); p != "" && p != "script" {
		list = append([]string{p}, list...)
	}
	return provider.NormalizeCLIList(list)
}

func appendCLICaps(extra []string, primary string, clis []string) []string {
	out := make([]string, 0, len(extra)+len(clis)+1)
	if p := strings.ToLower(strings.TrimSpace(primary)); p != "" {
		out = append(out, "provider:"+p)
	}
	for _, cliName := range clis {
		out = append(out, "cli:"+cliName)
	}
	out = append(out, extra...)
	return out
}

func runMCPConfigCmd(args []string) error {
	fs := flag.NewFlagSet("mcp-config", flag.ContinueOnError)
	cliName := fs.String("cli", "opencode", "target CLI format (agy|claude|codex|codex-args|opencode|gemini)")
	url := fs.String("url", "http://127.0.0.1:8080/mcp/example", "local MCP HTTP endpoint URL")
	bin := fs.String("bin", "", "path to meshagent binary (defaults to current executable)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	exe := *bin
	if exe == "" {
		exe, _ = os.Executable()
	}
	servers := []provider.MCPServerConfig{{
		Name:    "mesh",
		Command: exe,
		Args:    []string{"mcp-stdio", "-url", *url},
		URL:     *url,
	}}
	switch strings.ToLower(strings.TrimSpace(*cliName)) {
	case "agy":
		b, err := provider.MergeAgyMCPConfigJSON(nil, servers)
		if err != nil {
			return err
		}
		fmt.Println(string(b))
	case "claude":
		b, err := provider.FormatClaudeMCPJSON(servers)
		if err != nil {
			return err
		}
		fmt.Println(string(b))
	case "opencode":
		b, err := provider.FormatOpenCodeConfigJSON(servers)
		if err != nil {
			return err
		}
		fmt.Println(string(b))
	case "codex":
		fmt.Print(provider.FormatCodexMCPTOML(servers))
	case "codex-args":
		fmt.Println(strings.Join(provider.FormatCodexMCPConfigArgs(servers), " "))
	case "gemini":
		b, err := provider.MergeGeminiSettingsJSON(nil, servers)
		if err != nil {
			return err
		}
		fmt.Println(string(b))
	default:
		return c.Errorf(c.CodeInvalidArgument, "unsupported cli %q (expected agy|claude|codex|codex-args|opencode|gemini)", *cliName)
	}
	return nil
}

func deriveVCSURL(cloudURL string) string {
	return deriveHTTPURL(cloudURL, "/git")
}

func splitCaps(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(s, ",") {
		if t := strings.TrimSpace(part); t != "" {
			out = append(out, t)
		}
	}
	return out
}
