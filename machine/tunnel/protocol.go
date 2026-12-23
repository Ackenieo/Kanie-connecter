package tunnel

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"

	c "github.com/machine-mesh/mesh/contracts"
)

// Stream kinds multiplexed over a single mTLS QUIC peer connection.
const (
	StreamRPC        byte = 1
	StreamFilePush   byte = 2
	StreamFilePull   byte = 3
	StreamConsole    byte = 4
	StreamKeepalive  byte = 5
	StreamPolicySync byte = 6
)

// PolicySyncPacket delivers a target-signed PeerPolicyManifest directly over P2P.
type PolicySyncPacket struct {
	Manifest c.PeerPolicyManifest `json:"manifest"`
}

const (
	maxHeaderBytes = 256 << 10
)

// RPCPacket frames a single peer-to-peer tool call request or response.
type RPCPacket struct {
	Call      c.ToolCallID    `json:"call"`
	Tool      string          `json:"tool,omitempty"`
	Arguments json.RawMessage `json:"arguments,omitempty"`
	Ticket    c.PeerTicket    `json:"ticket,omitempty"`
	Result    *c.ToolResult   `json:"result,omitempty"`
	Error     *c.Error        `json:"error,omitempty"`
}

// FileHeader describes a direct peer-to-peer streaming file push or pull.
type FileHeader struct {
	Path   string       `json:"path"`
	Size   int64        `json:"size,omitempty"`
	SHA256 string       `json:"sha256,omitempty"`
	Ticket c.PeerTicket `json:"ticket,omitempty"`
	Error  *c.Error     `json:"error,omitempty"`
}

// ConsoleHeader opens a direct interactive console stream on the peer.
type ConsoleHeader struct {
	Session c.ConsoleID       `json:"session"`
	Shell   string            `json:"shell,omitempty"`
	Cwd     string            `json:"cwd,omitempty"`
	Cols    int               `json:"cols,omitempty"`
	Rows    int               `json:"rows,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
	Ticket  c.PeerTicket      `json:"ticket,omitempty"`
	Error   *c.Error          `json:"error,omitempty"`
}

func writeStreamType(w io.Writer, kind byte) error {
	_, err := w.Write([]byte{kind})
	return err
}

func readStreamType(r io.Reader) (byte, error) {
	var b [1]byte
	if _, err := io.ReadFull(r, b[:]); err != nil {
		return 0, err
	}
	return b[0], nil
}

func writeJSONFrame(w io.Writer, v any) (int64, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return 0, err
	}
	if len(raw) > maxHeaderBytes {
		return 0, fmt.Errorf("frame exceeds %d bytes", maxHeaderBytes)
	}
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(raw)))
	if _, err := w.Write(hdr[:]); err != nil {
		return 0, err
	}
	n, err := w.Write(raw)
	return int64(4 + n), err
}

func readJSONFrame(r io.Reader, dst any) (int64, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, err
	}
	size := binary.BigEndian.Uint32(hdr[:])
	if size > maxHeaderBytes {
		return 0, fmt.Errorf("frame size %d exceeds limit", size)
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(r, buf); err != nil {
		return 0, err
	}
	if err := json.Unmarshal(buf, dst); err != nil {
		return int64(4 + size), err
	}
	return int64(4 + size), nil
}

func copyWithSHA256(dst io.Writer, src io.Reader) (int64, string, error) {
	h := sha256.New()
	tr := io.TeeReader(src, h)
	n, err := io.Copy(dst, tr)
	if err != nil {
		return n, "", err
	}
	return n, hex.EncodeToString(h.Sum(nil)), nil
}
