// Command meshagent runs on each registered machine as a dedicated OS user,
// connecting outbound to meshd and exposing local console/CLI/workspace MCP
// capabilities to the authority agent.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/daemon"
	"github.com/machine-mesh/mesh/machine/wsclient"
)

func main() {
	cloudURL := flag.String("cloud", "ws://127.0.0.1:8080/v1/machine/connect", "meshd WebSocket URL")
	token := flag.String("token", os.Getenv("MESH_MACHINE_TOKEN"), "machine bearer token")
	workDir := flag.String("workdir", "./data/agent", "local workspaces directory")
	prov := flag.String("provider", "claude", "authority agent CLI provider (claude|codex)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ws := wsclient.NewInMemory(c.SystemClock{})
	d := daemon.New(daemon.Config{
		CloudURL: *cloudURL,
		Token:    *token,
		WorkDir:  *workDir,
		Provider: *prov,
	}, ws)

	log.Printf("meshagent starting (cloud=%s, provider=%s, tools=%d)", *cloudURL, *prov, len(d.ToolSpecs()))
	if err := d.Run(ctx); err != nil {
		log.Fatal(err)
	}
}
