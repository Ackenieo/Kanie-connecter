package tunnel

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/quic-go/quic-go"
)

func (m *Manager) acceptLoop(ctx context.Context) {
	for {
		conn, err := m.ln.Accept(ctx)
		if err != nil {
			return
		}
		state := conn.ConnectionState()
		if len(state.TLS.PeerCertificates) == 0 {
			_ = conn.CloseWithError(1, "missing peer cert")
			continue
		}
		fp := certSHA256(state.TLS.PeerCertificates[0].Raw)
		var peerID c.MachineID
		var tid c.TunnelID
		var strategy c.PunchStrategy
		var tk c.PeerTicket
		mode := "direct"

		m.mu.Lock()
		ai, ok := m.allowedPeers[fp]
		m.mu.Unlock()
		if ok {
			peerID, tid, strategy, tk = ai.peer, ai.tunnelID, ai.strategy, ai.ticket
		} else {
			for _, p := range m.store.AllPeers() {
				if p.CertSHA256 == fp {
					peerID, tid, strategy, tk = p.MachineID, c.NewTunnelID(), c.StrategyLANDirect, p.Ticket
					mode = "offline_direct"
					break
				}
			}
		}
		if peerID == "" {
			_ = conn.CloseWithError(2, "unknown peer cert")
			continue
		}
		if mode == "offline_direct" && m.cfg.Handlers.AuthorizePeerOffer != nil {
			if ok, reason := m.cfg.Handlers.AuthorizePeerOffer(peerID); !ok {
				_ = conn.CloseWithError(3, reason)
				continue
			}
		}
		m.registerTunnel(peerID, tid, conn, strategy, mode, tk)
	}
}

func (m *Manager) serveConnStreams(pt *peerTunnel) {
	defer func() {
		m.mu.Lock()
		if m.tunnels[pt.peer] == pt {
			delete(m.tunnels, pt.peer)
		}
		m.mu.Unlock()
	}()
	for {
		stream, err := pt.conn.AcceptStream(pt.conn.Context())
		if err != nil {
			return
		}
		m.wg.Add(1)
		go func(st *quic.Stream) {
			defer m.wg.Done()
			m.dispatchStream(pt, st)
		}(stream)
	}
}

func (m *Manager) dispatchStream(pt *peerTunnel, stream *quic.Stream) {
	kind, err := readStreamType(stream)
	if err != nil {
		_ = stream.Close()
		return
	}
	if kind == StreamKeepalive {
		_ = stream.Close()
		return
	}
	// Only business streams refresh lastBizActive.
	pt.touchBiz(m.clock.Now())

	switch kind {
	case StreamRPC:
		defer stream.Close()
		var req RPCPacket
		inB, err := readJSONFrame(stream, &req)
		if err != nil {
			return
		}
		pt.bytesRecv.Add(inB)
		var resp RPCPacket
		if m.cfg.Handlers.OnRPC == nil {
			resp = RPCPacket{Call: req.Call, Error: c.Errorf(c.CodeUnavailable, "rpc handler unavailable")}
		} else if err := m.verifyIncomingTicket(pt.peer, req.Ticket); err != nil {
			resp = RPCPacket{Call: req.Call, Error: asContractErr(err)}
		} else if !req.Ticket.AllowsTool(req.Tool) {
			resp = RPCPacket{Call: req.Call, Error: c.Errorf(c.CodeDenied, "ticket forbids tool %q", req.Tool)}
		} else {
			resp = m.cfg.Handlers.OnRPC(pt.conn.Context(), pt.peer, req)
		}
		outB, _ := writeJSONFrame(stream, resp)
		pt.bytesSent.Add(outB)
		if m.cfg.Metrics != nil {
			m.cfg.Metrics.ObserveThroughput("p2p", inB, outB, 1, 1)
		}

	case StreamFilePush:
		defer stream.Close()
		var hdr FileHeader
		inB, err := readJSONFrame(stream, &hdr)
		if err != nil {
			return
		}
		pt.bytesRecv.Add(inB)
		var ack FileHeader
		if m.cfg.Handlers.OnFilePush == nil {
			ack = FileHeader{Error: c.Errorf(c.CodeUnavailable, "file push handler unavailable")}
		} else if err := m.verifyIncomingTicket(pt.peer, hdr.Ticket); err != nil {
			ack = FileHeader{Error: asContractErr(err)}
		} else if !hdr.Ticket.AllowFileTransfer {
			ack = FileHeader{Error: c.Errorf(c.CodeDenied, "ticket forbids file transfer")}
		} else {
			ack = m.cfg.Handlers.OnFilePush(pt.conn.Context(), pt.peer, hdr, stream)
		}
		outB, _ := writeJSONFrame(stream, ack)
		pt.bytesSent.Add(outB)
		pt.bytesRecv.Add(ack.Size)

	case StreamFilePull:
		defer stream.Close()
		var hdr FileHeader
		inB, err := readJSONFrame(stream, &hdr)
		if err != nil {
			return
		}
		pt.bytesRecv.Add(inB)
		if m.cfg.Handlers.OnFilePull == nil {
			_, _ = writeJSONFrame(stream, FileHeader{Error: c.Errorf(c.CodeUnavailable, "file pull handler unavailable")})
			return
		}
		if err := m.verifyIncomingTicket(pt.peer, hdr.Ticket); err != nil {
			_, _ = writeJSONFrame(stream, FileHeader{Error: asContractErr(err)})
			return
		}
		if !hdr.Ticket.AllowFileTransfer {
			_, _ = writeJSONFrame(stream, FileHeader{Error: c.Errorf(c.CodeDenied, "ticket forbids file transfer")})
			return
		}
		m.cfg.Handlers.OnFilePull(pt.conn.Context(), pt.peer, hdr, stream)

	case StreamConsole:
		defer stream.Close()
		var hdr ConsoleHeader
		if _, err := readJSONFrame(stream, &hdr); err != nil {
			return
		}
		if m.cfg.Handlers.OnConsole == nil {
			_, _ = writeJSONFrame(stream, ConsoleHeader{Session: hdr.Session, Error: c.Errorf(c.CodeUnavailable, "console handler unavailable")})
			return
		}
		if err := m.verifyIncomingTicket(pt.peer, hdr.Ticket); err != nil {
			_, _ = writeJSONFrame(stream, ConsoleHeader{Session: hdr.Session, Error: asContractErr(err)})
			return
		}
		if !hdr.Ticket.AllowConsole {
			_, _ = writeJSONFrame(stream, ConsoleHeader{Session: hdr.Session, Error: c.Errorf(c.CodeDenied, "ticket forbids console")})
			return
		}
		m.cfg.Handlers.OnConsole(pt.conn.Context(), pt.peer, hdr, stream)

	case StreamPolicySync:
		defer stream.Close()
		var pkt PolicySyncPacket
		if _, err := readJSONFrame(stream, &pkt); err != nil {
			return
		}
		if m.cfg.Handlers.OnPeerPolicy != nil {
			m.cfg.Handlers.OnPeerPolicy(pt.peer, pt.peerPub, pkt.Manifest)
		}

	default:
		_ = stream.Close()
	}
}

// PushPolicy best-effort pushes a signed PeerPolicyManifest over all active P2P tunnels.
func (m *Manager) PushPolicy(ctx context.Context, manifest c.PeerPolicyManifest) {
	m.mu.Lock()
	peers := make([]*peerTunnel, 0, len(m.tunnels))
	for _, pt := range m.tunnels {
		if pt.conn.Context().Err() == nil {
			peers = append(peers, pt)
		}
	}
	m.mu.Unlock()

	for _, pt := range peers {
		sCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		stream, err := pt.conn.OpenStreamSync(sCtx)
		cancel()
		if err != nil {
			continue
		}
		_ = writeStreamType(stream, StreamPolicySync)
		_, _ = writeJSONFrame(stream, PolicySyncPacket{Manifest: manifest})
		_ = stream.Close()
	}
}

func (m *Manager) verifyIncomingTicket(peer c.MachineID, tk c.PeerTicket) error {
	m.mu.Lock()
	revoked := m.revokedPeers[peer]
	m.mu.Unlock()
	if revoked {
		return c.Errorf(c.CodeDenied, "peer %s tunnel was revoked", peer)
	}
	pub := ed25519.PublicKey(m.store.TicketVerifyPub())
	if err := c.VerifyPeerTicket(pub, tk, m.clock.Now()); err != nil {
		return err
	}
	if tk.FromMachine != peer || tk.ToMachine != m.cfg.MachineID {
		return c.Errorf(c.CodeDenied, "ticket machine binding mismatch")
	}
	if tk.PeerCertSHA256 != "" && subtle.ConstantTimeCompare([]byte(tk.PeerCertSHA256), []byte(m.cert.Fingerprint)) != 1 {
		return c.Errorf(c.CodeDenied, "ticket target cert binding mismatch")
	}
	return nil
}

// CallRPC sends an authorized tool call over an existing direct tunnel.
// delivered=false allows the caller to fall back to the cloud relay cleanly.
func (m *Manager) CallRPC(ctx context.Context, peer c.MachineID, callID c.ToolCallID, tool string, rawArgs json.RawMessage) (res *c.ToolResult, delivered bool, err error) {
	pt := m.getActive(peer)
	if pt == nil {
		return nil, false, c.Errorf(c.CodeUnavailable, "no direct tunnel to %s", peer)
	}
	if !pt.ticket.AllowsTool(tool) {
		return nil, false, c.Errorf(c.CodeDenied, "direct ticket forbids tool %q", tool)
	}
	started := m.clock.Now()
	pt.touchBiz(started)

	stream, err := pt.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, false, c.Errorf(c.CodeUnavailable, "open quic rpc stream: %v", err)
	}
	defer stream.Close()

	if err := writeStreamType(stream, StreamRPC); err != nil {
		return nil, false, c.Errorf(c.CodeUnavailable, "write stream type: %v", err)
	}
	outB, err := writeJSONFrame(stream, RPCPacket{
		Call:      callID,
		Tool:      tool,
		Arguments: rawArgs,
		Ticket:    pt.ticket,
	})
	if err != nil {
		return nil, false, c.Errorf(c.CodeUnavailable, "write rpc frame: %v", err)
	}
	pt.bytesSent.Add(outB)

	var resp RPCPacket
	inB, err := readJSONFrame(stream, &resp)
	if err != nil {
		return nil, true, c.Errorf(c.CodeOutcomeUnknown, "direct rpc read failed after delivery: %v", err)
	}
	pt.bytesRecv.Add(inB)
	lat := m.clock.Now().Sub(started)
	pt.setRTT(float64(lat) / float64(time.Millisecond))
	if m.cfg.Metrics != nil {
		m.cfg.Metrics.ObserveLatency(c.MetricP2PRPC, lat)
		m.cfg.Metrics.ObserveThroughput("p2p", inB, outB, 1, 1)
	}
	var errCode c.Code
	if resp.Error != nil {
		errCode = c.CodeOf(resp.Error)
	}
	m.emitAudit(c.TunnelAuditReport{
		TunnelID:   pt.id,
		Peer:       peer,
		OnBehalfOf: pt.ticket.OnBehalfOf,
		Kind:       c.AuditTunnelCall,
		Tool:       tool,
		Bytes:      inB + outB,
		LatencyMs:  float64(lat) / float64(time.Millisecond),
		Allowed:    true,
		Code:       errCode,
	})
	if resp.Error != nil {
		return resp.Result, true, resp.Error
	}
	return resp.Result, true, nil
}

// PushFile streams a local file directly to peer over QUIC without cloud staging.
func (m *Manager) PushFile(ctx context.Context, pt *peerTunnel, srcPath, dstPath string) (c.FileTransferResult, error) {
	if pt == nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeUnavailable, "no direct tunnel")
	}
	if !pt.ticket.AllowFileTransfer {
		return c.FileTransferResult{}, c.Errorf(c.CodeDenied, "direct ticket forbids file transfer")
	}
	f, err := os.Open(srcPath)
	if err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeNotFound, "open src: %v", err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeInternal, "stat src: %v", err)
	}
	if st.Size() < 0 || st.Size() > c.MaxTransferBytes {
		return c.FileTransferResult{}, c.Errorf(c.CodeInvalidArgument, "file exceeds max transfer size (%d bytes)", c.MaxTransferBytes)
	}
	srcSHA, err := fileSHA256Hex(f)
	if err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeInternal, "hash src: %v", err)
	}

	started := m.clock.Now()
	pt.touchBiz(started)
	stream, err := pt.conn.OpenStreamSync(ctx)
	if err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeUnavailable, "open quic push stream: %v", err)
	}
	defer stream.Close()

	if err := writeStreamType(stream, StreamFilePush); err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeUnavailable, "write stream type: %v", err)
	}
	hdrB, err := writeJSONFrame(stream, FileHeader{
		Path:   dstPath,
		Size:   st.Size(),
		SHA256: srcSHA,
		Ticket: pt.ticket,
	})
	if err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeUnavailable, "write file header: %v", err)
	}
	n, shaHex, err := copyWithSHA256(stream, f)
	if err != nil || n != st.Size() || shaHex != srcSHA {
		stream.CancelWrite(1)
		if err != nil {
			return c.FileTransferResult{}, c.Errorf(c.CodeInternal, "stream file body: %v", err)
		}
		return c.FileTransferResult{}, c.Errorf(c.CodeInternal, "source file changed during transfer")
	}
	pt.bytesSent.Add(hdrB + n)

	var ack FileHeader
	inB, err := readJSONFrame(stream, &ack)
	if err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeOutcomeUnknown, "read file ack: %v", err)
	}
	pt.bytesRecv.Add(inB)
	if ack.Error != nil {
		return c.FileTransferResult{}, ack.Error
	}
	if ack.SHA256 != "" && ack.SHA256 != shaHex {
		return c.FileTransferResult{}, c.Errorf(c.CodeInternal, "direct push sha256 mismatch")
	}
	lat := m.clock.Now().Sub(started)
	if m.cfg.Metrics != nil {
		m.cfg.Metrics.ObserveLatency(c.MetricP2PXfer, lat)
		m.cfg.Metrics.ObserveThroughput("p2p", inB, hdrB+n, 1, 1)
	}
	m.emitAudit(c.TunnelAuditReport{
		TunnelID:   pt.id,
		Peer:       pt.peer,
		OnBehalfOf: pt.ticket.OnBehalfOf,
		Kind:       c.AuditTunnelXfer,
		Tool:       c.ToolFilePush,
		Bytes:      n,
		LatencyMs:  float64(lat) / float64(time.Millisecond),
		Allowed:    true,
	})
	return c.FileTransferResult{
		SHA256: shaHex,
		Size:   n,
		Dst:    ack.Path,
		State:  c.XferDelivered,
	}, nil
}

// PullFile streams a remote file directly from peer into dstPath over QUIC.
func (m *Manager) PullFile(ctx context.Context, pt *peerTunnel, srcPath, dstPath string) (c.FileTransferResult, error) {
	if pt == nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeUnavailable, "no direct tunnel")
	}
	if !pt.ticket.AllowFileTransfer {
		return c.FileTransferResult{}, c.Errorf(c.CodeDenied, "direct ticket forbids file transfer")
	}
	started := m.clock.Now()
	pt.touchBiz(started)
	stream, err := pt.conn.OpenStreamSync(ctx)
	if err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeUnavailable, "open quic pull stream: %v", err)
	}
	defer stream.Close()

	if err := writeStreamType(stream, StreamFilePull); err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeUnavailable, "write stream type: %v", err)
	}
	outB, err := writeJSONFrame(stream, FileHeader{Path: srcPath, Ticket: pt.ticket})
	if err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeUnavailable, "write pull header: %v", err)
	}
	var hdr FileHeader
	inHdrB, err := readJSONFrame(stream, &hdr)
	if err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeUnavailable, "read pull response: %v", err)
	}
	if hdr.Error != nil {
		return c.FileTransferResult{}, hdr.Error
	}
	if hdr.Size < 0 || hdr.Size > c.MaxTransferBytes {
		return c.FileTransferResult{}, c.Errorf(c.CodeInvalidArgument, "invalid pull file size %d", hdr.Size)
	}
	dstDir := filepath.Dir(dstPath)
	if dstDir != "" && dstDir != "." {
		if err := os.MkdirAll(dstDir, 0o700); err != nil {
			return c.FileTransferResult{}, c.Errorf(c.CodeInternal, "create dst dir: %v", err)
		}
	}
	tmp, err := os.CreateTemp(dstDir, ".mesh-pull-*")
	if err != nil {
		return c.FileTransferResult{}, c.Errorf(c.CodeInternal, "create dst file: %v", err)
	}
	tmpPath := tmp.Name()
	n, shaHex, copyErr := copyWithSHA256(tmp, io.LimitReader(stream, hdr.Size))
	closeErr := tmp.Close()
	if copyErr != nil || closeErr != nil {
		_ = os.Remove(tmpPath)
		return c.FileTransferResult{}, c.Errorf(c.CodeInternal, "write pulled file: %v / %v", copyErr, closeErr)
	}
	if n != hdr.Size {
		_ = os.Remove(tmpPath)
		return c.FileTransferResult{}, c.Errorf(c.CodeUnavailable, "truncated direct pull: got %d want %d", n, hdr.Size)
	}
	if hdr.SHA256 != "" && hdr.SHA256 != shaHex {
		_ = os.Remove(tmpPath)
		return c.FileTransferResult{}, c.Errorf(c.CodeInternal, "direct pull sha256 mismatch")
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return c.FileTransferResult{}, c.Errorf(c.CodeInternal, "rename pulled file: %v", err)
	}
	pt.bytesSent.Add(outB)
	pt.bytesRecv.Add(inHdrB + n)
	lat := m.clock.Now().Sub(started)
	if m.cfg.Metrics != nil {
		m.cfg.Metrics.ObserveLatency(c.MetricP2PXfer, lat)
		m.cfg.Metrics.ObserveThroughput("p2p", inHdrB+n, outB, 1, 1)
	}
	m.emitAudit(c.TunnelAuditReport{
		TunnelID:   pt.id,
		Peer:       pt.peer,
		OnBehalfOf: pt.ticket.OnBehalfOf,
		Kind:       c.AuditTunnelXfer,
		Tool:       c.ToolFilePull,
		Bytes:      n,
		LatencyMs:  float64(lat) / float64(time.Millisecond),
		Allowed:    true,
	})
	return c.FileTransferResult{
		SHA256: shaHex,
		Size:   n,
		Dst:    dstPath,
		State:  c.XferDelivered,
	}, nil
}

// OpenConsoleStream opens a direct bidirectional interactive console stream on pt.
func (m *Manager) OpenConsoleStream(ctx context.Context, pt *peerTunnel, hdr ConsoleHeader) (*quic.Stream, ConsoleHeader, error) {
	if pt == nil {
		return nil, ConsoleHeader{}, c.Errorf(c.CodeUnavailable, "no direct tunnel")
	}
	if !pt.ticket.AllowConsole {
		return nil, ConsoleHeader{}, c.Errorf(c.CodeDenied, "direct ticket forbids console")
	}
	pt.touchBiz(m.clock.Now())
	stream, err := pt.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, ConsoleHeader{}, c.Errorf(c.CodeUnavailable, "open quic console stream: %v", err)
	}
	if err := writeStreamType(stream, StreamConsole); err != nil {
		_ = stream.Close()
		return nil, ConsoleHeader{}, c.Errorf(c.CodeUnavailable, "write console stream type: %v", err)
	}
	hdr.Ticket = pt.ticket
	if _, err := writeJSONFrame(stream, hdr); err != nil {
		_ = stream.Close()
		return nil, ConsoleHeader{}, c.Errorf(c.CodeUnavailable, "write console header: %v", err)
	}
	var ack ConsoleHeader
	if _, err := readJSONFrame(stream, &ack); err != nil {
		_ = stream.Close()
		return nil, ConsoleHeader{}, c.Errorf(c.CodeUnavailable, "read console ack: %v", err)
	}
	if ack.Error != nil {
		_ = stream.Close()
		return nil, ack, ack.Error
	}
	return stream, ack, nil
}

func WriteFileHeader(stream *quic.Stream, hdr FileHeader) error {
	_, err := writeJSONFrame(stream, hdr)
	return err
}

func WriteConsoleHeader(stream *quic.Stream, hdr ConsoleHeader) error {
	_, err := writeJSONFrame(stream, hdr)
	return err
}

func CopyLimitWithSHA256(dst *os.File, stream *quic.Stream, size int64) (int64, string, error) {
	if size < 0 || size > c.MaxTransferBytes {
		return 0, "", c.Errorf(c.CodeInvalidArgument, "invalid direct transfer size %d", size)
	}
	return copyWithSHA256(dst, io.LimitReader(stream, size))
}

func fileSHA256Hex(f *os.File) (string, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (pt *peerTunnel) Meta() (c.TunnelID, string) {
	if pt == nil {
		return "", ""
	}
	return pt.id, pt.mode
}

func (pt *peerTunnel) TouchBusiness(now time.Time) {
	if pt != nil {
		pt.touchBiz(now)
	}
}

func (m *Manager) emitAudit(rep c.TunnelAuditReport) {
	if m.cfg.Handlers.SendSignal == nil {
		return
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.wg.Add(1)
	m.mu.Unlock()
	go func() {
		defer m.wg.Done()
		aCtx, cancel := context.WithTimeout(m.ctx, 2*time.Second)
		defer cancel()
		_ = m.cfg.Handlers.SendSignal(aCtx, c.MsgTunnelAudit, rep)
	}()
}

func firstAddr(addrs []string) string {
	if len(addrs) == 0 {
		return ""
	}
	return addrs[0]
}

func asContractErr(err error) *c.Error {
	if err == nil {
		return nil
	}
	if ce, ok := err.(*c.Error); ok {
		return ce
	}
	return c.Errorf(c.CodeInternal, "%s", err.Error())
}
