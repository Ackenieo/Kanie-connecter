// Command meshagent runs on each registered machine as a dedicated OS user,
// connecting outbound to meshd and exposing local console/CLI/workspace MCP
// capabilities to the authority agent.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/daemon"
	"github.com/machine-mesh/mesh/machine/wsclient"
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
	inMemory := flag.Bool("inmemory", false, "use in-memory workspace instead of git wsclient")
	token := flag.String("token", os.Getenv("MESH_MACHINE_TOKEN"), "machine bearer token")
	workDir := flag.String("workdir", "./data/agent", "local workspaces directory")
	prov := flag.String("provider", "claude", "authority agent CLI provider (claude|codex|script)")
	maxTasks := flag.Int("max-tasks", 2, "maximum concurrent tasks")
	caps := flag.String("caps", "", "comma-separated extra machine capabilities")
	flag.Parse()

	derivedVCS := *vcsURL
	if derivedVCS == "" && !*inMemory {
		derivedVCS = deriveVCSURL(*cloudURL)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var ws c.Workspace
	if *inMemory || derivedVCS == "" {
		ws = wsclient.NewInMemory(c.SystemClock{})
	} else {
		var err error
		ws, err = wsclient.NewGit(wsclient.Config{
			RemoteBaseURL: derivedVCS,
			Token:         *token,
			CacheDir:      filepath.Join(*workDir, "cache"),
			WorktreesDir:  filepath.Join(*workDir, "worktrees"),
		}, c.SystemClock{})
		if err != nil {
			log.Fatal(err)
		}
	}

	d := daemon.New(daemon.Config{
		CloudURL:  *cloudURL,
		Token:     *token,
		WorkDir:   *workDir,
		Provider:  *prov,
		MaxTasks:  *maxTasks,
		ExtraCaps: splitCaps(*caps),
	}, ws)

	log.Printf("meshagent starting (cloud=%s, vcs=%s, inmemory=%v, provider=%s, tools=%d)",
		*cloudURL, derivedVCS, *inMemory, *prov, len(d.ToolSpecs()))
	if err := d.Run(ctx); err != nil {
		log.Fatal(err)
	}
}

func deriveVCSURL(cloudURL string) string {
	u, err := url.Parse(cloudURL)
	if err != nil {
		return ""
	}
	switch u.Scheme {
	case "wss":
		u.Scheme = "https"
	case "ws":
		u.Scheme = "http"
	}
	u.Path = "/git"
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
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
