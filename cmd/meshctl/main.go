// Command meshctl is the operator and admin CLI for Machine Mesh.
package main

import (
	"fmt"
	"os"

	"github.com/Ackenieo/ssrconnecter/cli"
)

func main() {
	if err := cli.Run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
