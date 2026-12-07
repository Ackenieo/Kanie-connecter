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
	"github.com/Ackenieo/ssrconnecter/machine/wsclient"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "mcp-stdio" {
		if err := daemon.RunMCPStdio(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, "mcp-stdio:", err)
			os.Exit(1)
		}
		return
	}

	cloudURL := flag.String("cloud", "ws://127.0.0.1:8080/v1/machine/connect", "meshd WebSocket URL")
	vcsURL := flag.String("vcs", "", "meshd Git Smart-HTTP base URL (derived from -cloud if empty)")
	registerURL := flag.String("register-url", "", "meshd machine self-register URL (derived from -cloud if empty)")
	inMemory := flag.Bool("inmemory", false, "use in-memory workspace instead of git wsclient")
	token := flag.String("token", os.Getenv("MESH_MACHINE_TOKEN"), "machine bearer token")
	name := flag.String("name", "", "machine name (defaults to hostname)")
	owner := flag.String("owner", "", "optional owner user id")
	workDir := flag.String("workdir", "./data/agent", "local workspaces directory")
	prov := flag.String("provider", "claude", "authority agent CLI provider (claude|codex|antigravity|dsh|opencode|script)")
	maxTasks := flag.Int("max-tasks", 2, "maximum concurrent tasks")
	caps := flag.String("caps", "", "comma-separated extra machine capabilities")
	flag.Parse()

	derivedVCS := *vcsURL
	if derivedVCS == "" && !*inMemory {
		derivedVCS = deriveVCSURL(*cloudURL)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	extraCaps := splitCaps(*caps)
	id, err := resolveMachineIdentity(ctx, registerOpts{
		CloudURL:    *cloudURL,
		RegisterURL: *registerURL,
		WorkDir:     *workDir,
		Name:        *name,
		Owner:       c.UserID(strings.TrimSpace(*owner)),
		Token:       *token,
		ExtraCaps:   extraCaps,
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
		CloudURL:  *cloudURL,
		Token:     id.Token,
		MachineID: id.MachineID,
		WorkDir:   *workDir,
		Provider:  *prov,
		MaxTasks:  *maxTasks,
		ExtraCaps: extraCaps,
	}, ws)

	log.Printf("meshagent starting (machine_id=%s, name=%s, cloud=%s, vcs=%s, inmemory=%v, provider=%s, tools=%d)",
		id.MachineID, id.Name, *cloudURL, derivedVCS, *inMemory, *prov, len(d.ToolSpecs()))
	if err := d.Run(ctx); err != nil {
		log.Fatal(err)
	}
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
