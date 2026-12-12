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

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/daemon"
	"github.com/machine-mesh/mesh/machine/provider"
	"github.com/machine-mesh/mesh/machine/wsclient"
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
		}
	}

	cloudURL := flag.String("cloud", "ws://127.0.0.1:8080/v1/machine/connect", "meshd WebSocket URL")
	vcsURL := flag.String("vcs", "", "meshd Git Smart-HTTP base URL (derived from -cloud if empty)")
	registerURL := flag.String("register-url", "", "meshd machine self-register URL (derived from -cloud if empty)")
	inMemory := flag.Bool("inmemory", false, "use in-memory workspace instead of git wsclient")
	token := flag.String("token", os.Getenv("MESH_MACHINE_TOKEN"), "machine bearer token")
	keyFile := flag.String("key", os.Getenv("MESH_KEY_FILE"), "server startup private key file (auto-saved to <workdir>/mesh.key)")
	name := flag.String("name", "", "machine name (defaults to hostname)")
	owner := flag.String("owner", "", "optional owner user id")
	shared := flag.Bool("shared", false, "allow all team members to dispatch (defaults to true when -owner is empty, false when -owner is set)")
	workDir := flag.String("workdir", "./data/agent", "local workspaces directory")
	prov := flag.String("provider", "claude", "authority agent CLI provider (agy|claude|codex|opencode|gemini|script)")
	clis := flag.String("clis", "", "comma-separated available CLIs to register (defaults to auto-detecting PATH + -provider)")
	maxTasks := flag.Int("max-tasks", 2, "maximum concurrent tasks")
	caps := flag.String("caps", "", "comma-separated extra machine capabilities")
	allowTools := flag.String("allow-tools", "", "comma-separated local tools to allow (defaults to all; 'none' disables all local tools)")
	allowProjects := flag.String("allow-projects", "", "comma-separated project IDs this machine is restricted to")
	denyRemoteCalls := flag.Bool("deny-remote-calls", false, "deny incoming remote mesh_machine_call invocations locally")
	restrictCwd := flag.Bool("restrict-cwd", true, "restrict console_exec working directory to active task workspace or -allow-dirs")
	allowDirs := flag.String("allow-dirs", "", "comma-separated extra directories allowed when -restrict-cwd is enabled")
	flag.Parse()

	var sharedPtr *bool
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "shared" {
			v := *shared
			sharedPtr = &v
		}
	})

	allowedTools, deniedTools, err := resolveLocalToolPolicy(*allowTools)
	if err != nil {
		log.Fatal(err)
	}
	allowedProjects := toProjectIDs(splitCaps(*allowProjects))
	allowedWorkRoots := splitCaps(*allowDirs)

	derivedVCS := *vcsURL
	if derivedVCS == "" && !*inMemory {
		derivedVCS = deriveVCSURL(*cloudURL)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	availCLIs := resolveAvailableCLIs(*clis, *prov)
	extraCaps := splitCaps(*caps)
	regCaps := appendCLICaps(extraCaps, *prov, availCLIs)
	id, err := resolveMachineIdentity(ctx, registerOpts{
		CloudURL:        *cloudURL,
		RegisterURL:     *registerURL,
		WorkDir:         *workDir,
		Name:            *name,
		Owner:           c.UserID(strings.TrimSpace(*owner)),
		Shared:          sharedPtr,
		Token:           *token,
		KeyFile:         *keyFile,
		ExtraCaps:       regCaps,
		AllowedProjects: allowedProjects,
		DeniedTools:     deniedTools,
	})
	if err != nil {
		log.Fatal(err)
	}

	var ws c.Workspace
	if *inMemory || derivedVCS == "" {
		ws = wsclient.NewInMemory(c.SystemClock{})
	} else {
		var err error
		ws, err = wsclient.NewGit(wsclient.Config{
			RemoteBaseURL: derivedVCS,
			Token:         id.Token,
			CacheDir:      filepath.Join(*workDir, "cache"),
			WorktreesDir:  filepath.Join(*workDir, "worktrees"),
		}, c.SystemClock{})
		if err != nil {
			log.Fatal(err)
		}
	}

	d := daemon.New(daemon.Config{
		CloudURL:         *cloudURL,
		Token:            id.Token,
		KeyFile:          *keyFile,
		MachineID:        id.MachineID,
		WorkDir:          *workDir,
		Provider:         *prov,
		AvailableCLIs:    availCLIs,
		MaxTasks:         *maxTasks,
		ExtraCaps:        extraCaps,
		AllowedTools:     allowedTools,
		DenyRemoteCalls:  *denyRemoteCalls,
		RestrictCwd:      *restrictCwd,
		AllowedWorkRoots: allowedWorkRoots,
	}, ws)

	log.Printf("meshagent starting (machine_id=%s, name=%s, cloud=%s, vcs=%s, inmemory=%v, provider=%s, clis=%v, tools=%d)",
		id.MachineID, id.Name, *cloudURL, derivedVCS, *inMemory, *prov, availCLIs, len(d.ToolSpecs()))
	if err := d.Run(ctx); err != nil {
		log.Fatal(err)
	}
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
