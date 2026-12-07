package daemon

import (
	"bufio"
	"bytes"
	"context"
	"flag"
	"io"
	"net/http"
	"os"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

// RunMCPStdio bridges line-delimited JSON-RPC 2.0 on stdin/stdout to the
// daemon's local loopback MCP HTTP endpoint (--url).
func RunMCPStdio(args []string) error {
	fs := flag.NewFlagSet("mcp-stdio", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	endpoint := fs.String("url", "", "local MCP HTTP endpoint URL")
	if err := fs.Parse(args); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "%v", err)
	}
	if *endpoint == "" {
		return c.Errorf(c.CodeInvalidArgument, "--url is required")
	}
	return runMCPStdioRW(context.Background(), *endpoint, os.Stdin, os.Stdout, &http.Client{Timeout: 10 * time.Minute})
}

func runMCPStdioRW(ctx context.Context, endpoint string, in io.Reader, out io.Writer, client *http.Client) error {
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Minute}
	}
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64*1024), 4<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(line))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if readErr != nil {
			return readErr
		}
		body = bytes.TrimSpace(body)
		if resp.StatusCode == http.StatusNoContent || len(body) == 0 {
			continue
		}
		if _, err := out.Write(append(body, '\n')); err != nil {
			return err
		}
	}
	return sc.Err()
}
