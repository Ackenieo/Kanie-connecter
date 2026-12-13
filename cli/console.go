package cli

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func runConsole(ctx context.Context, cl *Client, opts *globalOpts, args []string, out io.Writer) error {
	if len(args) == 0 {
		return c.Errorf(c.CodeInvalidArgument, "usage: meshctl console attach --machine <id> [--shell <sh>] [--cwd <dir>] [--cols 120] [--rows 40]")
	}
	sub, rest := args[0], args[1:]
	if sub != "attach" {
		return c.Errorf(c.CodeInvalidArgument, "unknown console subcommand %q (expected attach)", sub)
	}

	fs := newSubFlagSet("console attach", opts)
	machine := fs.String("machine", "", "target machine id")
	shell := fs.String("shell", "", "optional shell binary")
	cwd := fs.String("cwd", "", "optional working directory")
	cols := fs.Int("cols", 120, "terminal columns")
	rows := fs.Int("rows", 40, "terminal rows")
	if err := fs.Parse(rest); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "%v", err)
	}
	if strings.TrimSpace(*machine) == "" {
		return c.Errorf(c.CodeInvalidArgument, "--machine is required")
	}

	tok := strings.TrimSpace(opts.token)
	if tok == "" {
		tok = strings.TrimSpace(os.Getenv("MESH_USER_TOKEN"))
	}
	wsURL, err := buildConsoleWSURL(opts.server, strings.TrimSpace(*machine), strings.TrimSpace(*shell), strings.TrimSpace(*cwd), *cols, *rows)
	if err != nil {
		return err
	}
	return attachConsoleStream(ctx, wsURL, tok, os.Stdin, out, cl.http, false)
}

func buildConsoleWSURL(baseURL, machine, shell, cwd string, cols, rows int) (string, error) {
	u, err := url.Parse(strings.TrimRight(baseURL, "/"))
	if err != nil {
		return "", c.Errorf(c.CodeInvalidArgument, "invalid server url: %v", err)
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	case "ws", "wss":
	default:
		return "", c.Errorf(c.CodeInvalidArgument, "unsupported server scheme %q", u.Scheme)
	}
	u.Path = strings.TrimRight(u.Path, "/") + c.RouteConsoleAttach
	q := u.Query()
	q.Set("machine", machine)
	if shell != "" {
		q.Set("shell", shell)
	}
	if cwd != "" {
		q.Set("cwd", cwd)
	}
	if cols > 0 {
		q.Set("cols", strconv.Itoa(cols))
	}
	if rows > 0 {
		q.Set("rows", strconv.Itoa(rows))
	}
	u.RawQuery = q.Encode()
	return u.String(), nil
}

func attachConsoleStream(
	ctx context.Context,
	wsURL string,
	token string,
	in io.Reader,
	out io.Writer,
	httpClient *http.Client,
	waitStdinOnExit bool,
) error {
	hdr := http.Header{}
	if token != "" {
		hdr.Set("Authorization", "Bearer "+token)
	}
	conn, resp, err := websocket.Dial(ctx, wsURL, &websocket.DialOptions{
		HTTPHeader: hdr,
		HTTPClient: httpClient,
	})
	if err != nil {
		if resp != nil {
			return c.Errorf(c.CodeFromHTTP(resp.StatusCode), "console attach HTTP %d: %v", resp.StatusCode, err)
		}
		return c.Errorf(c.CodeUnavailable, "console dial failed: %v", err)
	}
	conn.SetReadLimit(256 << 10)
	defer conn.CloseNow()

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var stdinWG sync.WaitGroup
	if in != nil {
		stdinWG.Add(1)
		go func() {
			defer stdinWG.Done()
			buf := make([]byte, 4096)
			for {
				n, rErr := in.Read(buf)
				if n > 0 {
					env, eErr := c.NewEnvelope(c.MsgConsoleData, c.ConsoleData{
						Stream: "in",
						Data:   append([]byte(nil), buf[:n]...),
					})
					if eErr != nil || wsjson.Write(streamCtx, conn, env) != nil {
						return
					}
				}
				if rErr != nil {
					return
				}
			}
		}()
	}

	var retErr error
	for {
		var env c.Envelope
		if err := wsjson.Read(streamCtx, conn, &env); err != nil {
			if ctx.Err() != nil {
				sendCtx, sCancel := context.WithTimeout(context.Background(), time.Second)
				if cEnv, cErr := c.NewEnvelope(c.MsgConsoleClose, c.ConsoleClose{Reason: "client cancelled"}); cErr == nil {
					_ = wsjson.Write(sendCtx, conn, cEnv)
				}
				sCancel()
				retErr = c.Errorf(c.CodeCancelled, "console cancelled")
			} else {
				retErr = c.Errorf(c.CodeUnavailable, "console read: %v", err)
			}
			break
		}

		switch env.Type {
		case c.MsgConsoleData:
			var dt c.ConsoleData
			if err := env.Decode(&dt); err == nil && len(dt.Data) > 0 {
				if out != nil {
					_, _ = out.Write(dt.Data)
				}
				if ackEnv, aErr := c.NewEnvelope(c.MsgConsoleAck, c.ConsoleAck{
					Session: dt.Session,
					Bytes:   len(dt.Data),
				}); aErr == nil {
					_ = wsjson.Write(streamCtx, conn, ackEnv)
				}
			}
		case c.MsgConsoleExit:
			var ex c.ConsoleExit
			_ = env.Decode(&ex)
			if ex.Error != "" {
				retErr = c.Errorf(c.CodeUnavailable, "console exited (%d): %s", ex.ExitCode, ex.Error)
			} else if ex.ExitCode != 0 {
				retErr = c.Errorf(c.CodeInternal, "console exit code %d", ex.ExitCode)
			}
			cancel()
			_ = conn.Close(websocket.StatusNormalClosure, "done")
			if waitStdinOnExit {
				stdinWG.Wait()
			}
			return retErr
		case c.MsgError:
			var ce c.Error
			if env.Decode(&ce) == nil && ce.Message != "" {
				retErr = &ce
			} else {
				retErr = c.Errorf(c.CodeInternal, "console error: %s", string(env.Payload))
			}
			cancel()
			if waitStdinOnExit {
				stdinWG.Wait()
			}
			return retErr
		}
	}

	cancel()
	if waitStdinOnExit {
		stdinWG.Wait()
	}
	return retErr
}
