package daemon

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/wsclient"
)

func (d *Daemon) xferBaseURL() string {
	if u := strings.TrimRight(strings.TrimSpace(d.cfg.XferURL), "/"); u != "" {
		return u
	}
	u, err := url.Parse(strings.TrimSpace(d.cfg.CloudURL))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return ""
	}
	switch u.Scheme {
	case "wss":
		u.Scheme = "https"
	case "ws":
		u.Scheme = "http"
	}
	u.Path = ""
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

func (d *Daemon) xferClient() *wsclient.XferClient {
	return &wsclient.XferClient{
		BaseURL:    d.xferBaseURL(),
		HTTPClient: d.cfg.HTTPClient,
	}
}

func (d *Daemon) allowedFSRoots(at *activeTask) []string {
	var roots []string
	if at != nil && at.wsHandle.Root != "" {
		roots = append(roots, at.wsHandle.Root)
	}
	hasExplicitRoots := false
	for _, r := range d.cfg.FSRoots {
		if t := strings.TrimSpace(r); t != "" && !slices.Contains(roots, t) {
			roots = append(roots, t)
			hasExplicitRoots = true
		}
	}
	// Only fall back to WorkDir when no explicit -fs-roots were configured.
	// Sensitive daemon state files inside WorkDir are still blocked by resolveTransferPath.
	if !hasExplicitRoots {
		if wd := strings.TrimSpace(d.cfg.WorkDir); wd != "" && !slices.Contains(roots, wd) {
			roots = append(roots, wd)
		}
	}
	// Include any active task workspaces for incoming xfer offers targeting task files.
	d.mu.Lock()
	for _, task := range d.tasks {
		if task.wsHandle.Root != "" && !slices.Contains(roots, task.wsHandle.Root) {
			roots = append(roots, task.wsHandle.Root)
		}
	}
	d.mu.Unlock()
	return roots
}

var reservedWorkDirEntries = []string{
	"machine.json",
	"mesh.key",
	"p2p_identity.pem",
	"auth_identity.pem",
	"local.secret",
	"local.endpoint",
	"peers.json",
	"agent.json",
	"peer_policy.json",
	"meshagent.log",
	"cache",
}

func (d *Daemon) resolveTransferPath(rawPath string, at *activeTask) (string, error) {
	resolved, err := wsclient.ResolveAllowedPath(rawPath, d.allowedFSRoots(at))
	if err != nil {
		return "", err
	}
	for _, seg := range strings.Split(filepath.ToSlash(resolved), "/") {
		if strings.EqualFold(seg, ".git") {
			return "", c.Errorf(c.CodeDenied, "access to .git internals via file transfer is denied")
		}
	}
	if wd := strings.TrimSpace(d.cfg.WorkDir); wd != "" {
		absWD, aErr := filepath.Abs(wd)
		if aErr == nil {
			if evalWD, eErr := filepath.EvalSymlinks(absWD); eErr == nil {
				absWD = evalWD
			}
			if rel, rErr := filepath.Rel(absWD, resolved); rErr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				first := strings.Split(filepath.ToSlash(rel), "/")[0]
				for _, res := range reservedWorkDirEntries {
					if strings.EqualFold(first, res) {
						return "", c.Errorf(c.CodeDenied, "access to daemon state path %q is denied", first)
					}
				}
			}
		}
	}
	return resolved, nil
}

func (d *Daemon) toolFilePush(ctx context.Context, at *activeTask, rawArgs json.RawMessage) (c.FileTransferResult, error) {
	var args c.FilePushArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil || args.Target == "" || args.Src == "" || args.Dst == "" {
		return c.FileTransferResult{}, c.Errorf(c.CodeInvalidArgument, "target, src, dst required")
	}
	if d.xferBaseURL() == "" {
		return c.FileTransferResult{}, c.Errorf(c.CodeUnavailable, "xfer url not configured")
	}

	srcPath, err := d.resolveTransferPath(args.Src, at)
	if err != nil {
		return c.FileTransferResult{}, err
	}
	st, err := os.Stat(srcPath)
	if err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeNotFound, "stat src: %v", err)
	}
	if st.IsDir() {
		return c.FileTransferResult{}, c.Errorf(c.CodeInvalidArgument, "src must be a file")
	}

	// Prefer direct P2P QUIC streaming to bypass cloud disk staging.
	if mgr := d.getTunnelManager(); mgr != nil {
		origin := c.OriginLocal
		var taskID c.TaskID
		var epoch int64
		var callerUser c.UserID
		if at != nil {
			origin = c.OriginTask
			taskID = at.task.ID
			epoch = at.epoch
			callerUser = at.task.CreatedBy
		}
		tCtx, cancel := context.WithTimeout(ctx, c.DefaultTunnelPunchTimeout+2*time.Second)
		pt, tErr := mgr.EnsureTunnel(tCtx, args.Target, origin, taskID, epoch, d.isCloudOnline())
		cancel()
		if tErr == nil && (callerUser == "" || pt.TicketOnBehalfOf() == callerUser) {
			directRes, dErr := mgr.PushFile(ctx, pt, srcPath, args.Dst)
			if dErr == nil {
				return directRes, nil
			}
			if c.IsCode(dErr, c.CodeDenied) || c.IsCode(dErr, c.CodeOutcomeUnknown) {
				return c.FileTransferResult{}, dErr
			}
		}
	}

	started := d.clock.Now()
	var created c.CreateTransferResponse
	if err := d.doXferJSON(ctx, http.MethodPost, c.RouteXferCreate, c.CreateTransferRequest{
		FileName:    filepath.Base(srcPath),
		Size:        st.Size(),
		FromMachine: d.cfg.MachineID,
		ToMachine:   args.Target,
		DstPath:     args.Dst,
	}, &created); err != nil {
		return c.FileTransferResult{}, err
	}

	rec, err := d.xferClient().UploadFile(ctx, created.Transfer.ID, created.UploadGrant, srcPath)
	if err != nil {
		return c.FileTransferResult{}, err
	}

	var done c.XferDone
	deliverPath := "/v1/xfer/" + string(created.Transfer.ID) + "/deliver"
	err = d.doXferJSON(ctx, http.MethodPost, deliverPath, c.TransferDeliverRequest{
		Machine: args.Target,
		DstPath: args.Dst,
		Grant:   created.DownloadGrant,
	}, &done)
	if err != nil {
		if args.AllowOffline && c.IsCode(err, c.CodeMachineOffline) {
			return c.FileTransferResult{
				Transfer: rec.ID,
				SHA256:   rec.SHA256,
				Size:     rec.Size,
				Dst:      args.Dst,
				State:    c.XferReady,
			}, nil
		}
		return c.FileTransferResult{}, err
	}
	if d.cfg.Metrics != nil {
		d.cfg.Metrics.ObserveLatency(c.MetricCloudXfer, d.clock.Now().Sub(started))
		d.cfg.Metrics.ObserveThroughput("cloud", 0, rec.Size, 0, 1)
	}
	return c.FileTransferResult{
		Transfer: rec.ID,
		SHA256:   rec.SHA256,
		Size:     rec.Size,
		Dst:      done.Path,
		State:    c.XferDelivered,
	}, nil
}

func (d *Daemon) toolFilePull(ctx context.Context, at *activeTask, rawArgs json.RawMessage) (c.FileTransferResult, error) {
	var args c.FilePullArgs
	if err := json.Unmarshal(rawArgs, &args); err != nil || args.Target == "" || args.Src == "" || args.Dst == "" {
		return c.FileTransferResult{}, c.Errorf(c.CodeInvalidArgument, "target, src, dst required")
	}
	if d.xferBaseURL() == "" {
		return c.FileTransferResult{}, c.Errorf(c.CodeUnavailable, "xfer url not configured")
	}

	dstPath, err := d.resolveTransferPath(args.Dst, at)
	if err != nil {
		return c.FileTransferResult{}, err
	}

	// Prefer direct P2P QUIC streaming to bypass cloud disk staging.
	if mgr := d.getTunnelManager(); mgr != nil {
		origin := c.OriginLocal
		var taskID c.TaskID
		var epoch int64
		var callerUser c.UserID
		if at != nil {
			origin = c.OriginTask
			taskID = at.task.ID
			epoch = at.epoch
			callerUser = at.task.CreatedBy
		}
		tCtx, cancel := context.WithTimeout(ctx, c.DefaultTunnelPunchTimeout+2*time.Second)
		pt, tErr := mgr.EnsureTunnel(tCtx, args.Target, origin, taskID, epoch, d.isCloudOnline())
		cancel()
		if tErr == nil && (callerUser == "" || pt.TicketOnBehalfOf() == callerUser) {
			directRes, dErr := mgr.PullFile(ctx, pt, args.Src, dstPath)
			if dErr == nil {
				d.snapshotAfterWriteIfInWorkspace(ctx, at, dstPath, "auto: p2p_file_pull")
				return directRes, nil
			}
			if c.IsCode(dErr, c.CodeDenied) || c.IsCode(dErr, c.CodeOutcomeUnknown) {
				return c.FileTransferResult{}, dErr
			}
		}
	}

	started := d.clock.Now()
	var created c.CreateTransferResponse
	if err := d.doXferJSON(ctx, http.MethodPost, c.RouteXferCreate, c.CreateTransferRequest{
		FileName:    filepath.Base(args.Src),
		FromMachine: args.Target,
		ToMachine:   d.cfg.MachineID,
		DstPath:     args.Dst,
	}, &created); err != nil {
		return c.FileTransferResult{}, err
	}

	var fetched c.TransferRecord
	fetchPath := "/v1/xfer/" + string(created.Transfer.ID) + "/fetch"
	if err := d.doXferJSON(ctx, http.MethodPost, fetchPath, c.TransferFetchRequest{
		Machine: args.Target,
		SrcPath: args.Src,
		Grant:   created.UploadGrant,
	}, &fetched); err != nil {
		return c.FileTransferResult{}, err
	}

	shaHex, size, err := d.xferClient().DownloadFile(ctx, created.Transfer.ID, created.DownloadGrant, dstPath, fetched.SHA256)
	if err != nil {
		return c.FileTransferResult{}, err
	}
	d.snapshotAfterWriteIfInWorkspace(ctx, at, dstPath, "auto: mesh_file_pull")
	if d.cfg.Metrics != nil {
		d.cfg.Metrics.ObserveLatency(c.MetricCloudXfer, d.clock.Now().Sub(started))
		d.cfg.Metrics.ObserveThroughput("cloud", size, 0, 1, 0)
	}

	return c.FileTransferResult{
		Transfer: created.Transfer.ID,
		SHA256:   shaHex,
		Size:     size,
		Dst:      dstPath,
		State:    c.XferDelivered,
	}, nil
}

func (d *Daemon) handleXferOffer(ctx context.Context, offer c.XferOffer) {
	done := c.XferDone{Transfer: offer.Transfer}
	if offer.Caller != "" {
		if err := d.authorizeInboundPeer(offer.Caller, "file_transfer"); err != nil {
			done.Error = asContractErr(err)
			d.sendXferDone(done)
			return
		}
	}
	if d.xferBaseURL() == "" {
		done.Error = c.Errorf(c.CodeUnavailable, "xfer url not configured")
		d.sendXferDone(done)
		return
	}
	resolved, err := d.resolveTransferPath(offer.Path, nil)
	if err != nil {
		done.Error = asContractErr(err)
		d.sendXferDone(done)
		return
	}

	switch offer.Direction {
	case "upload":
		rec, uErr := d.xferClient().UploadFile(ctx, offer.Transfer, offer.Grant, resolved)
		if uErr != nil {
			done.Error = asContractErr(uErr)
		} else {
			done.SHA256 = rec.SHA256
			done.Size = rec.Size
			done.Path = resolved
		}
	case "download":
		shaHex, size, dErr := d.xferClient().DownloadFile(ctx, offer.Transfer, offer.Grant, resolved, offer.ExpectedSHA256)
		if dErr != nil {
			done.Error = asContractErr(dErr)
		} else {
			done.SHA256 = shaHex
			done.Size = size
			done.Path = resolved
			d.snapshotTaskWorkspaceForPath(ctx, resolved, "auto: xfer_download")
		}
	default:
		done.Error = c.Errorf(c.CodeInvalidArgument, "unknown xfer direction %q", offer.Direction)
	}
	d.sendXferDone(done)
}

func (d *Daemon) sendXferDone(done c.XferDone) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = d.sendEnvelope(ctx, c.MsgXferDone, done)
}

func (d *Daemon) snapshotAfterWriteIfInWorkspace(ctx context.Context, at *activeTask, absPath, reason string) {
	if at == nil || at.wsHandle.Root == "" {
		return
	}
	if _, err := wsclient.ResolveAllowedPath(absPath, []string{at.wsHandle.Root}); err == nil {
		_, _ = d.snapshotAndEmit(ctx, at, reason)
	}
}

func (d *Daemon) snapshotTaskWorkspaceForPath(ctx context.Context, absPath, reason string) {
	d.mu.Lock()
	var match *activeTask
	for _, at := range d.tasks {
		if at.wsHandle.Root == "" {
			continue
		}
		if _, err := wsclient.ResolveAllowedPath(absPath, []string{at.wsHandle.Root}); err == nil {
			match = at
			break
		}
	}
	d.mu.Unlock()
	if match != nil {
		_, _ = d.snapshotAndEmit(ctx, match, reason)
	}
}

func (d *Daemon) doXferJSON(ctx context.Context, method, path string, reqBody, respBody any) error {
	var body io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return c.Errorf(c.CodeInvalidArgument, "marshal xfer request: %v", err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, d.xferBaseURL()+path, body)
	if err != nil {
		return c.Errorf(c.CodeInvalidArgument, "build xfer request: %v", err)
	}
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if d.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+d.cfg.Token)
	}

	cl := d.cfg.HTTPClient
	if cl == nil {
		cl = &http.Client{Timeout: 5 * time.Minute}
	}
	resp, err := cl.Do(req)
	if err != nil {
		return c.Errorf(c.CodeUnavailable, "http %s %s: %v", method, path, err)
	}
	defer resp.Body.Close()

	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if err != nil {
		return c.Errorf(c.CodeUnavailable, "read xfer response: %v", err)
	}
	if resp.StatusCode >= http.StatusBadRequest {
		var wireErr c.Error
		if json.Unmarshal(rawResp, &wireErr) == nil && wireErr.Code != "" {
			return &wireErr
		}
		msg := strings.TrimSpace(string(rawResp))
		if msg == "" {
			msg = resp.Status
		}
		return c.Errorf(c.CodeFromHTTP(resp.StatusCode), "%s", msg)
	}
	if respBody != nil && len(bytes.TrimSpace(rawResp)) > 0 {
		if err := json.Unmarshal(rawResp, respBody); err != nil {
			return c.Errorf(c.CodeInternal, "decode xfer response: %v", err)
		}
	}
	return nil
}
