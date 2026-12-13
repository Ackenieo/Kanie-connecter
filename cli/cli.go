// Package cli implements the meshctl operator/admin subcommands:
//
//	meshctl user create|bind-code
//	meshctl machine register|list|rename|grant-peer|revoke
//	meshctl task submit|status|cancel
//	meshctl milestone tag|promote
//	meshctl console attach
//	meshctl file put|get|ls
//	meshctl ide install|uninstall|status
//	meshctl mcp-serve
//
// Owner: Daemon Agent (machine/daemon + machine/provider + cli).
package cli

import (
	"context"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

type globalOpts struct {
	server  string
	token   string
	jsonOut bool
}

// Run executes meshctl with args and writes output to out.
func Run(args []string, out io.Writer) error {
	return RunWithClient(context.Background(), args, out, nil)
}

// RunWithClient executes meshctl using an optional custom http.Client.
func RunWithClient(ctx context.Context, args []string, out io.Writer, httpClient *http.Client) error {
	opts := globalOpts{
		server: envOr("MESH_SERVER", "http://127.0.0.1:8080"),
		token:  os.Getenv("MESH_ADMIN_TOKEN"),
	}
	fs := flag.NewFlagSet("meshctl", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&opts.server, "server", opts.server, "meshd base URL")
	fs.StringVar(&opts.token, "token", opts.token, "admin bearer token")
	fs.BoolVar(&opts.jsonOut, "json", false, "emit JSON output")
	if err := fs.Parse(args); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "%v", err)
	}
	rest := fs.Args()
	if len(rest) == 0 || rest[0] == "-h" || rest[0] == "--help" || rest[0] == "help" {
		printHelp(out)
		return nil
	}

	cl := NewClient(opts.server, opts.token, httpClient)
	group, subArgs := rest[0], rest[1:]
	switch group {
	case "user":
		return runUser(ctx, cl, &opts, subArgs, out)
	case "machine":
		return runMachine(ctx, cl, &opts, subArgs, out)
	case "task":
		return runTask(ctx, cl, &opts, subArgs, out)
	case "milestone":
		return runMilestone(ctx, cl, &opts, subArgs, out)
	case "console":
		return runConsole(ctx, cl, &opts, subArgs, out)
	case "file":
		return runFile(ctx, cl, &opts, subArgs, out)
	case "ide":
		return runIDE(&opts, subArgs, out)
	case "mcp-serve":
		return runMCPServe(ctx, cl, &opts, subArgs, out)
	default:
		return c.Errorf(c.CodeInvalidArgument, "unknown command %q", group)
	}
}

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func printHelp(out io.Writer) {
	fmt.Fprintln(out, "meshctl — Machine Mesh admin, task & IDE MCP CLI")
	fmt.Fprintln(out, "Usage: meshctl [--server URL] [--token TOK] [--json] <user|machine|task|milestone|console|file|ide|mcp-serve> [subcommand] [flags]")
}
