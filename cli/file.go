package cli

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/machine/wsclient"
)

func runFile(ctx context.Context, cl *Client, opts *globalOpts, args []string, out io.Writer) error {
	if len(args) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "usage: meshctl file <put|get|ls> [flags]")
	}
	sub, rest := args[0], args[1:]
	fcl := fileClient(cl, opts)
	switch sub {
	case "put":
		return runFilePut(ctx, fcl, opts, rest, out)
	case "get":
		return runFileGet(ctx, fcl, opts, rest, out)
	case "ls":
		return runFileList(ctx, fcl, opts, rest, out)
	default:
		return c.Errorf(c.CodeInvalidArgument, "unknown file subcommand %q (expected put|get|ls)", sub)
	}
}

func fileClient(cl *Client, opts *globalOpts) *Client {
	if strings.TrimSpace(cl.token) != "" {
		return cl
	}
	if tok := strings.TrimSpace(os.Getenv("MESH_USER_TOKEN")); tok != "" {
		return NewClient(opts.server, tok, cl.http)
	}
	return cl
}

func parseMachinePathSpec(spec string) (machine c.MachineID, path string, ok bool) {
	idx := strings.IndexByte(spec, ':')
	if idx <= 1 {
		return "", "", false
	}
	m := strings.TrimSpace(spec[:idx])
	p := strings.TrimSpace(spec[idx+1:])
	if m == "" || p == "" {
		return "", "", false
	}
	return c.MachineID(m), p, true
}

func runFilePut(ctx context.Context, cl *Client, opts *globalOpts, args []string, out io.Writer) error {
	fs := newSubFlagSet("file put", opts)
	machine := fs.String("machine", "", "optional destination machine id")
	dst := fs.String("dst", "", "optional destination path on target machine")
	if err := fs.Parse(args); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "%v", err)
	}
	pos := fs.Args()
	if len(pos) == 0 || len(pos) > 2 {
		return c.Errorf(c.CodeInvalidArgument, "usage: meshctl file put [--machine <id> --dst <path>] <local_file> [<machine>:<dst_path>]")
	}
	localPath := pos[0]
	target := c.MachineID(strings.TrimSpace(*machine))
	dstPath := strings.TrimSpace(*dst)
	if len(pos) == 2 {
		m, p, ok := parseMachinePathSpec(pos[1])
		if !ok {
			return c.Errorf(c.CodeInvalidArgument, "invalid remote target %q (expected <machine>:<path>)", pos[1])
		}
		if target == "" {
			target = m
		}
		if dstPath == "" {
			dstPath = p
		}
	}

	info, err := os.Stat(localPath)
	if err != nil {
		return c.Errorf(c.CodeNotFound, "stat local file: %v", err)
	}
	if info.IsDir() {
		return c.Errorf(c.CodeInvalidArgument, "%s is a directory", localPath)
	}

	var created c.CreateTransferResponse
	if err := cl.doJSON(ctx, http.MethodPost, c.RouteXferCreate, c.CreateTransferRequest{
		FileName:  filepath.Base(localPath),
		Size:      info.Size(),
		ToMachine: target,
		DstPath:   dstPath,
	}, &created); err != nil {
		return err
	}

	xc := wsclient.XferClient{BaseURL: cl.baseURL, HTTPClient: cl.http}
	rec, err := xc.UploadFile(ctx, created.Transfer.ID, created.UploadGrant, localPath)
	if err != nil {
		return err
	}

	if target == "" {
		if opts.jsonOut {
			return writeJSON(out, struct {
				Transfer      c.TransferRecord `json:"transfer"`
				DownloadGrant string           `json:"download_grant"`
			}{Transfer: rec, DownloadGrant: created.DownloadGrant})
		}
		fmt.Fprintf(out, "staged %s (%d B, sha256=%s) download_grant=%s\n", rec.ID, rec.Size, rec.SHA256, created.DownloadGrant)
		return nil
	}

	if dstPath == "" {
		dstPath = filepath.Base(localPath)
	}
	var done c.XferDone
	deliverPath := strings.Replace(c.RouteXferDeliver, "{id}", url.PathEscape(string(rec.ID)), 1)
	if err := cl.doJSON(ctx, http.MethodPost, deliverPath, c.TransferDeliverRequest{
		Machine: target,
		DstPath: dstPath,
		Grant:   created.DownloadGrant,
	}, &done); err != nil {
		return err
	}
	if done.Error != nil {
		return done.Error
	}
	if opts.jsonOut {
		return writeJSON(out, done)
	}
	fmt.Fprintf(out, "delivered %s to %s:%s (%d B, sha256=%s)\n", rec.ID, target, dstPath, done.Size, done.SHA256)
	return nil
}

func runFileGet(ctx context.Context, cl *Client, opts *globalOpts, args []string, out io.Writer) error {
	fs := newSubFlagSet("file get", opts)
	machine := fs.String("machine", "", "source machine id")
	src := fs.String("src", "", "source path on remote machine")
	idFlag := fs.String("id", "", "existing transfer id")
	grantFlag := fs.String("grant", "", "download grant when using --id")
	shaFlag := fs.String("sha256", "", "optional expected sha256 hex")
	if err := fs.Parse(args); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "%v", err)
	}
	pos := fs.Args()

	xc := wsclient.XferClient{BaseURL: cl.baseURL, HTTPClient: cl.http}
	if strings.TrimSpace(*idFlag) != "" {
		if len(pos) != 1 {
			return c.Errorf(c.CodeInvalidArgument, "usage: meshctl file get --id <xfer_id> --grant <grant> <local_file>")
		}
		localPath := pos[0]
		xferID := c.TransferID(strings.TrimSpace(*idFlag))
		saved, size, err := xc.DownloadFile(ctx, xferID, strings.TrimSpace(*grantFlag), localPath, strings.TrimSpace(*shaFlag))
		if err != nil {
			return err
		}
		return printGetResult(out, opts, xferID, localPath, saved, size)
	}

	source := c.MachineID(strings.TrimSpace(*machine))
	srcPath := strings.TrimSpace(*src)
	var localPath string
	switch len(pos) {
	case 1:
		localPath = pos[0]
	case 2:
		m, p, ok := parseMachinePathSpec(pos[0])
		if !ok {
			return c.Errorf(c.CodeInvalidArgument, "invalid remote source %q (expected <machine>:<path>)", pos[0])
		}
		if source == "" {
			source = m
		}
		if srcPath == "" {
			srcPath = p
		}
		localPath = pos[1]
	default:
		return c.Errorf(c.CodeInvalidArgument, "usage: meshctl file get [--machine <id> --src <path>] <local_file> | <machine>:<src_path> <local_file>")
	}
	if source == "" || srcPath == "" {
		return c.Errorf(c.CodeInvalidArgument, "source machine and source path are required")
	}

	var created c.CreateTransferResponse
	if err := cl.doJSON(ctx, http.MethodPost, c.RouteXferCreate, c.CreateTransferRequest{
		FileName:    filepath.Base(srcPath),
		FromMachine: source,
	}, &created); err != nil {
		return err
	}

	var fetched c.TransferRecord
	fetchPath := strings.Replace(c.RouteXferFetch, "{id}", url.PathEscape(string(created.Transfer.ID)), 1)
	if err := cl.doJSON(ctx, http.MethodPost, fetchPath, c.TransferFetchRequest{
		Machine: source,
		SrcPath: srcPath,
		Grant:   created.UploadGrant,
	}, &fetched); err != nil {
		return err
	}
	expectedSHA := strings.TrimSpace(*shaFlag)
	if expectedSHA == "" {
		expectedSHA = fetched.SHA256
	}
	saved, size, err := xc.DownloadFile(ctx, created.Transfer.ID, created.DownloadGrant, localPath, expectedSHA)
	if err != nil {
		return err
	}
	return printGetResult(out, opts, created.Transfer.ID, localPath, saved, size)
}

func printGetResult(out io.Writer, opts *globalOpts, xferID c.TransferID, localPath, sha256Hex string, size int64) error {
	if opts.jsonOut {
		return writeJSON(out, struct {
			Transfer c.TransferID `json:"transfer_id"`
			Path     string       `json:"path"`
			SHA256   string       `json:"sha256"`
			Size     int64        `json:"size"`
		}{Transfer: xferID, Path: localPath, SHA256: sha256Hex, Size: size})
	}
	fmt.Fprintf(out, "downloaded %s to %s (%d B, sha256=%s)\n", xferID, localPath, size, sha256Hex)
	return nil
}

func runFileList(ctx context.Context, cl *Client, opts *globalOpts, args []string, out io.Writer) error {
	fs := newSubFlagSet("file ls", opts)
	machine := fs.String("machine", "", "optional machine filter")
	user := fs.String("user", "", "optional user filter (admin)")
	if err := fs.Parse(args); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "%v", err)
	}
	q := url.Values{}
	if strings.TrimSpace(*machine) != "" {
		q.Set("machine", strings.TrimSpace(*machine))
	}
	if strings.TrimSpace(*user) != "" {
		q.Set("user", strings.TrimSpace(*user))
	}
	path := c.RouteXferCreate
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}
	var resp c.ListTransfersResponse
	if err := cl.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return err
	}
	if opts.jsonOut {
		return writeJSON(out, resp)
	}
	for _, tr := range resp.Transfers {
		fmt.Fprintf(out, "%s\t%s\t%d\t%s\t%s\n", tr.ID, tr.State, tr.Size, tr.FileName, tr.SHA256)
	}
	return nil
}
