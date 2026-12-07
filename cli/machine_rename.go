package cli

import (
	"context"
	"fmt"
	"io"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func runMachineRename(ctx context.Context, cl *Client, opts *globalOpts, args []string, out io.Writer) error {
	fs := newSubFlagSet("machine rename", opts)
	id := fs.String("machine", "", "machine id")
	name := fs.String("name", "", "new machine name")
	if err := fs.Parse(args); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "%v", err)
	}
	newName := strings.TrimSpace(*name)
	if fs.NArg() != 0 || !c.MachineID(*id).Valid() || newName == "" {
		return c.Errorf(c.CodeInvalidArgument, "usage: meshctl machine rename --machine MACHINE_ID --name NAME")
	}
	resp, err := cl.RenameMachine(ctx, c.MachineID(*id), newName)
	if err != nil {
		return err
	}
	if opts.jsonOut {
		return writeJSON(out, resp)
	}
	_, err = fmt.Fprintf(out, "machine %s renamed to %s\n", *id, newName)
	return err
}
