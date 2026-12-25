package daemon

import (
	"context"
	"crypto/ed25519"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/machine/provider"
	"github.com/machine-mesh/mesh/machine/tunnel"
	"github.com/machine-mesh/mesh/machine/wsclient"
	"github.com/quic-go/quic-go"
)

func (d *Daemon) startTunnelManager(ctx context.Context) error {
	if d.cfg.DisableP2P {
		return nil
	}
	peersPath := ""
	certPath := ""
	if wd := strings.TrimSpace(d.cfg.WorkDir); wd != "" {
		peersPath = filepath.Join(wd, "peers.json")
		certPath = filepath.Join(wd, "p2p_identity.pem")
	}
	mgr, err := tunnel.Start(ctx, tunnel.Config{
		MachineID:   d.cfg.MachineID,
		ListenPort:  d.cfg.P2PListenPort,
		PeersPath:   peersPath,
		CertPath:    certPath,
		Cert:        &d.identity,
		IdleTTL:     d.cfg.P2PIdleTTL,
		STUNServers: slices.Clone(d.cfg.STUNServers),
		Clock:       d.clock,
		Metrics:     d.cfg.Metrics,
		Handlers: tunnel.Handlers{
			OnRPC:              d.handleDirectRPC,
			OnFilePush:         d.handleDirectFilePush,
			OnFilePull:         d.handleDirectFilePull,
			OnConsole:          d.handleDirectConsole,
			AuthorizePeerOffer: d.peerHasAnyAccess,
			OnPeerPolicy: func(peer c.MachineID, peerCertPub ed25519.PublicKey, manifest c.PeerPolicyManifest) {
				var keys map[c.MachineID]ed25519.PublicKey
				if len(peerCertPub) == ed25519.PublicKeySize {
					keys = map[c.MachineID]ed25519.PublicKey{peer: peerCertPub}
				}
				d.applyRemotePeerPolicies([]c.PeerPolicyManifest{manifest}, nil, keys)
			},
			SendSignal: func(sCtx context.Context, typ c.MsgType, payload any) error {
				return d.sendEnvelope(sCtx, typ, payload)
			},
		},
	})
	if err != nil {
		return err
	}
	d.mu.Lock()
	d.tunnelMgr = mgr
	d.mu.Unlock()
	return nil
}

func (d *Daemon) stopTunnelManager() {
	d.mu.Lock()
	mgr := d.tunnelMgr
	d.tunnelMgr = nil
	d.mu.Unlock()
	if mgr != nil {
		mgr.Close()
	}
}

func (d *Daemon) getTunnelManager() *tunnel.Manager {
	d.mu.Lock()
	mgr := d.tunnelMgr
	d.mu.Unlock()
	return mgr
}

// TunnelManager exposes the local P2P manager for diagnostics/tests.
func (d *Daemon) TunnelManager() *tunnel.Manager {
	return d.getTunnelManager()
}

// MetricsSnapshot returns a credential-free snapshot of local daemon metrics.
func (d *Daemon) MetricsSnapshot() c.MetricsSnapshot {
	if d.cfg.Metrics == nil {
		return c.MetricsSnapshot{Role: "meshagent", NodeID: string(d.cfg.MachineID), Timestamp: d.clock.Now().UTC()}
	}
	return d.cfg.Metrics.Snapshot()
}

// CloudState returns the daemon's current control WebSocket state.
func (d *Daemon) CloudState() string {
	d.mu.Lock()
	online := d.conn != nil
	killed := d.killed
	d.mu.Unlock()
	if killed {
		return "revoked"
	}
	if online {
		return "online"
	}
	return "offline"
}

func (d *Daemon) isCloudOnline() bool {
	d.mu.Lock()
	ok := d.conn != nil
	d.mu.Unlock()
	return ok
}

func (d *Daemon) wireMetricsProviders() {
	if d.cfg.Metrics == nil {
		return
	}
	d.cfg.Metrics.SetProviders(
		func() c.QueueSnapshot {
			d.mu.Lock()
			running := len(d.tasks)
			depth, qcap := 0, 0
			if d.conn != nil {
				depth = len(d.conn.writeCh)
				qcap = cap(d.conn.writeCh)
			}
			d.mu.Unlock()
			return c.QueueSnapshot{
				RunningTasks:       running,
				OutboundQueueDepth: depth,
				OutboundQueueCap:   qcap,
			}
		},
		func() c.ActiveSessionsSnapshot {
			d.mu.Lock()
			agents := len(d.agents)
			consoles := len(d.consoles)
			mgr := d.tunnelMgr
			online := 0
			if d.conn != nil {
				online = 1
			}
			d.mu.Unlock()
			var tunnels []c.TunnelStatusItem
			if mgr != nil {
				tunnels = mgr.ActiveTunnels()
			}
			return c.ActiveSessionsSnapshot{
				OnlineMachines:      online,
				ActiveP2PTunnels:    len(tunnels),
				ActiveAgentSessions: agents,
				ActiveConsoles:      consoles,
				Tunnels:             tunnels,
			}
		},
		d.CloudState,
	)
}

func (d *Daemon) onWelcomeTunnel(ctx context.Context, w c.Welcome) {
	mgr := d.getTunnelManager()
	if mgr == nil {
		return
	}
	servers := resolveWelcomeSTUNServers(w.STUNServers, d.cfg.CloudURL)
	if len(servers) == 0 {
		servers = append(servers, d.cfg.STUNServers...)
	}
	if len(servers) == 0 {
		servers = deriveDefaultSTUNServers(d.cfg.CloudURL)
	}
	mgr.SetBrokerWelcome(servers, w.TicketVerifyPub, w.TunnelIdleSeconds)

	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		pCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		rep := mgr.BuildNatReport(pCtx)
		_ = d.sendEnvelope(pCtx, c.MsgTunnelNatReport, rep)
	}()
}

func resolveWelcomeSTUNServers(advertised []string, cloudURL string) []string {
	if len(advertised) == 0 {
		return nil
	}
	cloudHost := ""
	if u, err := url.Parse(strings.TrimSpace(cloudURL)); err == nil {
		cloudHost = u.Hostname()
	}
	out := make([]string, 0, len(advertised))
	for _, raw := range advertised {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if host, port, err := net.SplitHostPort(s); err == nil {
			if (host == "" || host == "0.0.0.0" || host == "::") && cloudHost != "" {
				out = append(out, net.JoinHostPort(cloudHost, port))
				continue
			}
		}
		out = append(out, s)
	}
	return out
}

func deriveDefaultSTUNServers(cloudURL string) []string {
	u, err := url.Parse(strings.TrimSpace(cloudURL))
	if err != nil || u.Hostname() == "" {
		return nil
	}
	host := u.Hostname()
	return []string{
		net.JoinHostPort(host, strconv.Itoa(c.DefaultSTUNPortPrimary)),
		net.JoinHostPort(host, strconv.Itoa(c.DefaultSTUNPortSecondary)),
	}
}

func (d *Daemon) handleDirectRPC(ctx context.Context, peer c.MachineID, req tunnel.RPCPacket) tunnel.RPCPacket {
	if err := d.authorizeInboundPeer(peer, req.Tool); err != nil {
		return tunnel.RPCPacket{
			Call:  req.Call,
			Error: asContractErr(err),
		}
	}
	if !slices.Contains(c.LocalTools, req.Tool) {
		return tunnel.RPCPacket{
			Call:  req.Call,
			Error: c.Errorf(c.CodeDenied, "tool %q is not remotely invocable", req.Tool),
		}
	}
	if slices.Contains(c.TeamLeadOnlyTools, req.Tool) {
		return tunnel.RPCPacket{
			Call:  req.Call,
			Error: c.Errorf(c.CodeDenied, "tool %q requires team_lead session", req.Tool),
		}
	}
	res, err := d.execLocalTool(ctx, nil, c.RoleSubagent, peer, req.Tool, req.Arguments)
	reply := tunnel.RPCPacket{Call: req.Call}
	if err != nil {
		reply.Error = asContractErr(err)
	} else {
		reply.Result = truncateToolResult(res)
	}
	return reply
}

func (d *Daemon) handleDirectFilePush(ctx context.Context, peer c.MachineID, hdr tunnel.FileHeader, stream *quic.Stream) tunnel.FileHeader {
	if err := d.authorizeInboundPeer(peer, "file_transfer"); err != nil {
		return tunnel.FileHeader{Error: asContractErr(err)}
	}
	resolved, err := wsclient.ResolveAllowedPath(hdr.Path, d.allowedFSRoots(nil))
	if err != nil {
		return tunnel.FileHeader{Error: asContractErr(err)}
	}
	if err := os.MkdirAll(filepath.Dir(resolved), 0o700); err != nil {
		return tunnel.FileHeader{Error: asContractErr(err)}
	}
	tmpPath := resolved + ".part"
	f, err := os.Create(tmpPath)
	if err != nil {
		return tunnel.FileHeader{Error: asContractErr(err)}
	}
	n, shaHex, copyErr := tunnel.CopyLimitWithSHA256(f, stream, hdr.Size)
	closeErr := f.Close()
	if copyErr != nil || closeErr != nil {
		_ = os.Remove(tmpPath)
		return tunnel.FileHeader{Error: c.Errorf(c.CodeInternal, "write direct push: %v / %v", copyErr, closeErr)}
	}
	if hdr.SHA256 != "" && hdr.SHA256 != shaHex {
		_ = os.Remove(tmpPath)
		return tunnel.FileHeader{Error: c.Errorf(c.CodeInternal, "sha256 mismatch")}
	}
	if err := os.Rename(tmpPath, resolved); err != nil {
		_ = os.Remove(tmpPath)
		return tunnel.FileHeader{Error: asContractErr(err)}
	}
	d.snapshotTaskWorkspaceForPath(ctx, resolved, "auto: p2p_file_push")
	return tunnel.FileHeader{Path: resolved, Size: n, SHA256: shaHex}
}

func (d *Daemon) handleDirectFilePull(_ context.Context, peer c.MachineID, hdr tunnel.FileHeader, stream *quic.Stream) {
	if err := d.authorizeInboundPeer(peer, "file_transfer"); err != nil {
		_ = tunnel.WriteFileHeader(stream, tunnel.FileHeader{Error: asContractErr(err)})
		return
	}
	resolved, err := wsclient.ResolveAllowedPath(hdr.Path, d.allowedFSRoots(nil))
	if err != nil {
		_ = tunnel.WriteFileHeader(stream, tunnel.FileHeader{Error: asContractErr(err)})
		return
	}
	f, err := os.Open(resolved)
	if err != nil {
		_ = tunnel.WriteFileHeader(stream, tunnel.FileHeader{Error: c.Errorf(c.CodeNotFound, "open src: %v", err)})
		return
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		_ = tunnel.WriteFileHeader(stream, tunnel.FileHeader{Error: asContractErr(err)})
		return
	}
	if err := tunnel.WriteFileHeader(stream, tunnel.FileHeader{Path: resolved, Size: st.Size()}); err != nil {
		return
	}
	_, _ = io.Copy(stream, f)
}

func (d *Daemon) handleDirectConsole(ctx context.Context, peer c.MachineID, hdr tunnel.ConsoleHeader, stream *quic.Stream) {
	if err := d.authorizeInboundPeer(peer, "console_attach"); err != nil {
		_ = tunnel.WriteConsoleHeader(stream, tunnel.ConsoleHeader{Session: hdr.Session, Error: asContractErr(err)})
		return
	}
	if hdr.Shell != "" {
		if err := d.authorizeInboundPeerCommand(peer, hdr.Shell); err != nil {
			_ = tunnel.WriteConsoleHeader(stream, tunnel.ConsoleHeader{Session: hdr.Session, Error: asContractErr(err)})
			return
		}
	}
	d.evictIdleConsoles()
	d.mu.Lock()
	full := len(d.consoles) >= maxLocalConsoles
	d.mu.Unlock()
	if full {
		_ = tunnel.WriteConsoleHeader(stream, tunnel.ConsoleHeader{
			Session: hdr.Session,
			Error:   c.Errorf(c.CodeQuotaExceeded, "console session limit (%d) reached", maxLocalConsoles),
		})
		return
	}
	sess, err := provider.OpenConsole(ctx, provider.ConsoleSpec{
		Shell: hdr.Shell,
		Cwd:   d.defaultConsoleCwd(nil, hdr.Cwd),
		Cols:  hdr.Cols,
		Rows:  hdr.Rows,
		Env:   hdr.Env,
	})
	if err != nil {
		_ = tunnel.WriteConsoleHeader(stream, tunnel.ConsoleHeader{Session: hdr.Session, Error: asContractErr(err)})
		return
	}
	cCtx, cCancel := context.WithCancel(ctx)
	dc := &daemonConsole{
		id:           hdr.Session,
		sess:         sess,
		remoteCaller: peer,
		cancel:       cCancel,
		lastActive:   d.clock.Now(),
	}
	if err := d.registerConsole(hdr.Session, dc); err != nil {
		cCancel()
		_ = sess.Close()
		_ = tunnel.WriteConsoleHeader(stream, tunnel.ConsoleHeader{Session: hdr.Session, Error: asContractErr(err)})
		return
	}
	defer func() {
		d.deleteConsole(hdr.Session)
		cCancel()
		_ = sess.Close()
	}()
	if err := tunnel.WriteConsoleHeader(stream, tunnel.ConsoleHeader{Session: hdr.Session}); err != nil {
		return
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		defer cCancel()
		buf := make([]byte, 4096)
		for {
			n, rErr := stream.Read(buf)
			if n > 0 {
				dc.touch(d.clock.Now())
				if fErr := dc.filterCommandInput(buf[:n], func(cmd string) error {
					return d.authorizeInboundPeerCommand(peer, cmd)
				}); fErr != nil {
					_, _ = stream.Write([]byte("\r\n[" + fErr.Error() + "]\r\n"))
					continue
				}
				if _, wErr := sess.Write(buf[:n]); wErr != nil {
					return
				}
			}
			if rErr != nil {
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		defer cCancel()
		for {
			chunk, eof, rErr := sess.Read(cCtx, c.MaxConsoleFrameBytes, 0)
			if len(chunk) > 0 {
				dc.touch(d.clock.Now())
				if _, wErr := stream.Write(chunk); wErr != nil {
					return
				}
			}
			if eof || rErr != nil {
				return
			}
		}
	}()
	wg.Wait()
}
