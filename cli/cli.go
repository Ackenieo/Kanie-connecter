// Package cli implements the meshctl operator/admin subcommands:
//
//	meshctl user create|bind-code
//	meshctl machine register|list|grant-peer|revoke
//	meshctl task submit|status|cancel
//	meshctl milestone tag|promote
//
// Owner: Daemon Agent (machine/daemon + machine/provider + cli).
package cli

import (
	"fmt"
	"io"
)

// Run executes meshctl with args and writes output to out.
func Run(args []string, out io.Writer) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Fprintln(out, "meshctl — Machine Mesh admin & task CLI")
		fmt.Fprintln(out, "Usage: meshctl <user|machine|task|milestone> <subcommand> [flags]")
		return nil
	}
	return fmt.Errorf("subcommand %q not implemented yet (P1: cli package)", args[0])
}
