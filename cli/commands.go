package cli

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func runUser(ctx context.Context, cl *Client, opts *globalOpts, args []string, out io.Writer) error {
	if len(args) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "usage: meshctl user <create|bind-code> [flags]")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "create":
		fs := newSubFlagSet("user create", opts)
		name := fs.String("name", "", "user name")
		role := fs.String("role", string(c.RoleMember), "user role (member|admin|viewer)")
		if err := fs.Parse(rest); err != nil {
			return c.Errorf(c.CodeInvalidArgument, "%v", err)
		}
		if *name == "" {
			return c.Errorf(c.CodeInvalidArgument, "--name is required")
		}
		r := c.Role(*role)
		if r != c.RoleMember && r != c.RoleAdmin && r != c.RoleViewer {
			return c.Errorf(c.CodeInvalidArgument, "invalid --role %q", *role)
		}
		u, err := cl.CreateUser(ctx, c.CreateUserRequest{Name: *name, Role: r})
		if err != nil {
			return err
		}
		if opts.jsonOut {
			return writeJSON(out, u)
		}
		fmt.Fprintf(out, "user %s (%s, role=%s)\n", u.ID, u.Name, u.Role)
		return nil

	case "bind-code":
		fs := newSubFlagSet("user bind-code", opts)
		uid := fs.String("user", "", "user id")
		if err := fs.Parse(rest); err != nil {
			return c.Errorf(c.CodeInvalidArgument, "%v", err)
		}
		if *uid == "" {
			return c.Errorf(c.CodeInvalidArgument, "--user is required")
		}
		resp, err := cl.CreateBindCode(ctx, c.UserID(*uid))
		if err != nil {
			return err
		}
		if opts.jsonOut {
			return writeJSON(out, resp)
		}
		fmt.Fprintf(out, "bind_code=%s expires_at=%s\n", resp.Code, resp.ExpiresAt)
		return nil

	default:
		return c.Errorf(c.CodeInvalidArgument, "unknown user subcommand %q", sub)
	}
}

func runMachine(ctx context.Context, cl *Client, opts *globalOpts, args []string, out io.Writer) error {
	if len(args) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "usage: meshctl machine <register|list|rename|grant-peer|revoke> [flags]")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "register":
		fs := newSubFlagSet("machine register", opts)
		name := fs.String("name", "", "machine name")
		owner := fs.String("owner", "", "owner user id")
		shared := fs.Bool("shared", false, "allow all members to dispatch")
		caps := fs.String("caps", "", "comma-separated capabilities")
		if err := fs.Parse(rest); err != nil {
			return c.Errorf(c.CodeInvalidArgument, "%v", err)
		}
		if *name == "" || *owner == "" {
			return c.Errorf(c.CodeInvalidArgument, "--name and --owner are required")
		}
		resp, err := cl.RegisterMachine(ctx, c.RegisterMachineRequest{
			Name:         *name,
			Owner:        c.UserID(*owner),
			Shared:       *shared,
			Capabilities: splitCSV(*caps),
		})
		if err != nil {
			return err
		}
		if opts.jsonOut {
			return writeJSON(out, resp)
		}
		fmt.Fprintf(out, "machine %s (%s) owner=%s shared=%v\ntoken=%s\n",
			resp.Machine.ID, resp.Machine.Name, resp.Machine.Owner, resp.Machine.Shared, resp.Token)
		return nil

	case "list":
		fs := newSubFlagSet("machine list", opts)
		if err := fs.Parse(rest); err != nil {
			return c.Errorf(c.CodeInvalidArgument, "%v", err)
		}
		resp, err := cl.ListMachines(ctx)
		if err != nil {
			return err
		}
		if opts.jsonOut {
			return writeJSON(out, resp)
		}
		for _, m := range resp.Machines {
			fmt.Fprintf(out, "%s\t%s\towner=%s\tonline=%v\tshared=%v\tcaps=%s\n",
				m.ID, m.Name, m.Owner, m.Online, m.Shared, strings.Join(m.Capabilities, ","))
		}
		return nil

	case "rename":
		return runMachineRename(ctx, cl, opts, rest, out)

	case "grant-peer":
		fs := newSubFlagSet("machine grant-peer", opts)
		from := fs.String("from", "", "caller machine id")
		to := fs.String("to", "", "target machine id")
		tools := fs.String("tools", "", "comma-separated tool names")
		if err := fs.Parse(rest); err != nil {
			return c.Errorf(c.CodeInvalidArgument, "%v", err)
		}
		toolList := splitCSV(*tools)
		if *from == "" || *to == "" || len(toolList) == 0 {
			return c.Errorf(c.CodeInvalidArgument, "--from, --to, and --tools are required")
		}
		resp, err := cl.GrantPeer(ctx, c.PeerRule{
			From:  c.MachineID(*from),
			To:    c.MachineID(*to),
			Tools: toolList,
		})
		if err != nil {
			return err
		}
		if opts.jsonOut {
			return writeJSON(out, resp)
		}
		fmt.Fprintf(out, "ok=%v peer %s -> %s tools=%s\n", resp.OK, *from, *to, strings.Join(toolList, ","))
		return nil

	case "revoke":
		fs := newSubFlagSet("machine revoke", opts)
		mid := fs.String("machine", "", "machine id")
		if err := fs.Parse(rest); err != nil {
			return c.Errorf(c.CodeInvalidArgument, "%v", err)
		}
		if *mid == "" {
			return c.Errorf(c.CodeInvalidArgument, "--machine is required")
		}
		resp, err := cl.RevokeMachine(ctx, c.MachineID(*mid))
		if err != nil {
			return err
		}
		if opts.jsonOut {
			return writeJSON(out, resp)
		}
		fmt.Fprintf(out, "ok=%v revoked=%s\n", resp.OK, *mid)
		return nil

	default:
		return c.Errorf(c.CodeInvalidArgument, "unknown machine subcommand %q", sub)
	}
}

func runTask(ctx context.Context, cl *Client, opts *globalOpts, args []string, out io.Writer) error {
	if len(args) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "usage: meshctl task <submit|status|cancel> [flags]")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "submit":
		fs := newSubFlagSet("task submit", opts)
		uid := fs.String("user", "", "user id")
		pid := fs.String("project", "", "project id")
		prompt := fs.String("prompt", "", "task prompt")
		machine := fs.String("machine", "", "target machine id")
		caps := fs.String("caps", "", "comma-separated required capabilities")
		base := fs.String("base", "", "base changeset id")
		if err := fs.Parse(rest); err != nil {
			return c.Errorf(c.CodeInvalidArgument, "%v", err)
		}
		if *uid == "" || *pid == "" || *prompt == "" {
			return c.Errorf(c.CodeInvalidArgument, "--user, --project, and --prompt are required")
		}
		t, err := cl.SubmitTask(ctx, c.SubmitRequest{
			CreatedBy:     c.UserID(*uid),
			Project:       c.ProjectID(*pid),
			Prompt:        *prompt,
			TargetMachine: c.MachineID(*machine),
			RequiredCaps:  splitCSV(*caps),
			BaseChangeset: c.ChangesetID(*base),
		})
		if err != nil {
			return err
		}
		if opts.jsonOut {
			return writeJSON(out, t)
		}
		fmt.Fprintf(out, "task %s state=%s project=%s\n", t.ID, t.State, t.Project)
		return nil

	case "status":
		fs := newSubFlagSet("task status", opts)
		tid := fs.String("task", "", "task id")
		waitS := fs.Int("wait", 0, "wait up to N seconds for terminal state")
		if err := fs.Parse(rest); err != nil {
			return c.Errorf(c.CodeInvalidArgument, "%v", err)
		}
		if *tid == "" {
			return c.Errorf(c.CodeInvalidArgument, "--task is required")
		}
		resp, err := waitTaskStatus(ctx, cl, c.TaskID(*tid), *waitS)
		if err != nil {
			return err
		}
		if opts.jsonOut {
			return writeJSON(out, resp)
		}
		fmt.Fprintf(out, "task %s state=%s", resp.Task.ID, resp.Task.State)
		if resp.Task.HeadChangeset != "" {
			fmt.Fprintf(out, " head=%s", resp.Task.HeadChangeset)
		}
		if resp.Task.Result != nil && resp.Task.Result.Summary != "" {
			fmt.Fprintf(out, " summary=%q", resp.Task.Result.Summary)
		}
		fmt.Fprintln(out)
		for _, ev := range resp.Events {
			fmt.Fprintf(out, "  [%d] %s %s\n", ev.Seq, ev.Kind, ev.Text)
		}
		return nil

	case "cancel":
		fs := newSubFlagSet("task cancel", opts)
		tid := fs.String("task", "", "task id")
		by := fs.String("by", "", "cancelling user id")
		if err := fs.Parse(rest); err != nil {
			return c.Errorf(c.CodeInvalidArgument, "%v", err)
		}
		if *tid == "" || *by == "" {
			return c.Errorf(c.CodeInvalidArgument, "--task and --by are required")
		}
		resp, err := cl.CancelTask(ctx, c.TaskID(*tid), c.UserID(*by))
		if err != nil {
			return err
		}
		if opts.jsonOut {
			return writeJSON(out, resp)
		}
		fmt.Fprintf(out, "ok=%v cancelled=%s\n", resp.OK, *tid)
		return nil

	default:
		return c.Errorf(c.CodeInvalidArgument, "unknown task subcommand %q", sub)
	}
}

func runMilestone(ctx context.Context, cl *Client, opts *globalOpts, args []string, out io.Writer) error {
	if len(args) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "usage: meshctl milestone <tag|promote> [flags]")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "tag":
		fs := newSubFlagSet("milestone tag", opts)
		pid := fs.String("project", "", "project id")
		chg := fs.String("changeset", "", "changeset id")
		name := fs.String("name", "", "tag name")
		if err := fs.Parse(rest); err != nil {
			return c.Errorf(c.CodeInvalidArgument, "%v", err)
		}
		if *pid == "" || *chg == "" || *name == "" {
			return c.Errorf(c.CodeInvalidArgument, "--project, --changeset, and --name are required")
		}
		resp, err := cl.TagMilestone(ctx, c.ProjectID(*pid), c.MilestoneArgs{
			Changeset: c.ChangesetID(*chg),
			Name:      *name,
		})
		if err != nil {
			return err
		}
		if opts.jsonOut {
			return writeJSON(out, resp)
		}
		fmt.Fprintf(out, "ok=%v tag=%s changeset=%s\n", resp.OK, *name, *chg)
		return nil

	case "promote":
		fs := newSubFlagSet("milestone promote", opts)
		pid := fs.String("project", "", "project id")
		chg := fs.String("changeset", "", "changeset id")
		target := fs.String("target", "main", "target branch")
		grant := fs.String("grant", "", "single-use approval grant")
		by := fs.String("by", "", "user id")
		if err := fs.Parse(rest); err != nil {
			return c.Errorf(c.CodeInvalidArgument, "%v", err)
		}
		if *pid == "" || *chg == "" {
			return c.Errorf(c.CodeInvalidArgument, "--project and --changeset are required")
		}
		resp, err := cl.Promote(ctx, c.ProjectID(*pid), c.PromoteRequest{
			Changeset: c.ChangesetID(*chg),
			Target:    *target,
			Grant:     *grant,
			By:        c.UserID(*by),
		})
		if err != nil {
			return err
		}
		if opts.jsonOut {
			return writeJSON(out, resp)
		}
		fmt.Fprintf(out, "ok=%v promoted=%s target=%s\n", resp.OK, *chg, *target)
		return nil

	default:
		return c.Errorf(c.CodeInvalidArgument, "unknown milestone subcommand %q", sub)
	}
}

func waitTaskStatus(ctx context.Context, cl *Client, taskID c.TaskID, waitS int) (c.TaskStatusResponse, error) {
	if waitS <= 0 {
		return cl.TaskStatus(ctx, taskID, 0, 0)
	}
	deadline := time.Now().Add(time.Duration(waitS) * time.Second)
	var allEvents []c.TaskEvent
	cursor := 0
	for {
		rem := int(time.Until(deadline).Seconds())
		if rem < 1 {
			rem = 1
		}
		resp, err := cl.TaskStatus(ctx, taskID, cursor, rem)
		if err != nil {
			return c.TaskStatusResponse{}, err
		}
		allEvents = append(allEvents, resp.Events...)
		cursor = resp.NextCursor
		if resp.Task.State.Terminal() || !time.Now().Before(deadline) {
			resp.Events = allEvents
			return resp, nil
		}
		select {
		case <-ctx.Done():
			return c.TaskStatusResponse{}, c.Errorf(c.CodeCancelled, "%v", ctx.Err())
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func newSubFlagSet(name string, opts *globalOpts) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&opts.server, "server", opts.server, "meshd base URL")
	fs.StringVar(&opts.token, "token", opts.token, "admin bearer token")
	fs.BoolVar(&opts.jsonOut, "json", opts.jsonOut, "emit JSON output")
	return fs
}

func splitCSV(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func writeJSON(out io.Writer, v any) error {
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
