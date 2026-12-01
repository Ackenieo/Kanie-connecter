package vcs

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
)

const (
	maxPktHeaderBytes = 1 << 20 // 1 MiB cap on receive-pack command header
	maxRefUpdates     = 1024
)

type refUpdate struct {
	oldOID  string
	newOID  string
	refName string
}

// guardReceivePack inspects the pkt-line ref-update header lines of a
// git-receive-pack POST before delegating to git-http-backend, replaying the
// buffered header bytes back onto r.Body via io.MultiReader.
// Returns (0, "") when allowed, or (httpStatus, reason) when rejected.
func guardReceivePack(ctx context.Context, repoDir string, r *http.Request) (int, string) {
	updates, rawHeader, err := readPktRefUpdates(r.Body)
	if err != nil {
		return http.StatusBadRequest, err.Error()
	}
	r.Body = struct {
		io.Reader
		io.Closer
	}{
		Reader: io.MultiReader(bytes.NewReader(rawHeader), r.Body),
		Closer: r.Body,
	}

	for _, u := range updates {
		if status, msg := validateRefUpdate(ctx, repoDir, u); status != 0 {
			return status, msg
		}
	}
	return 0, ""
}

func validateRefUpdate(ctx context.Context, repoDir string, u refUpdate) (int, string) {
	zeroOID := strings.Repeat("0", len(u.newOID))
	if u.newOID == zeroOID {
		return http.StatusForbidden, "ref deletion rejected: " + u.refName
	}
	if u.refName == "refs/heads/main" {
		return http.StatusForbidden, "direct push to refs/heads/main rejected; use Promote"
	}
	if strings.HasPrefix(u.refName, "refs/tags/milestones/") {
		if u.oldOID != zeroOID || refExists(ctx, repoDir, u.refName) {
			return http.StatusConflict, "milestone tag already exists: " + u.refName
		}
	}
	if u.oldOID != zeroOID && commitExists(ctx, repoDir, u.newOID) {
		if !isAncestor(ctx, repoDir, u.oldOID, u.newOID) {
			return http.StatusForbidden, "non-fast-forward update rejected: " + u.refName
		}
	}
	return 0, ""
}

func readPktRefUpdates(body io.Reader) ([]refUpdate, []byte, error) {
	var raw bytes.Buffer
	var updates []refUpdate
	var lenHex [4]byte

	for {
		if _, err := io.ReadFull(body, lenHex[:]); err != nil {
			return nil, nil, fmt.Errorf("read pkt-line length: %w", err)
		}
		raw.Write(lenHex[:])
		if raw.Len() > maxPktHeaderBytes {
			return nil, nil, fmt.Errorf("receive-pack header exceeds limit")
		}
		if string(lenHex[:]) == "0000" {
			break
		}
		pktLen, err := strconv.ParseInt(string(lenHex[:]), 16, 32)
		if err != nil || pktLen < 4 || pktLen > 65520 {
			return nil, nil, fmt.Errorf("invalid pkt-line length %q", string(lenHex[:]))
		}
		payload := make([]byte, pktLen-4)
		if _, err := io.ReadFull(body, payload); err != nil {
			return nil, nil, fmt.Errorf("read pkt-line payload: %w", err)
		}
		raw.Write(payload)
		if raw.Len() > maxPktHeaderBytes {
			return nil, nil, fmt.Errorf("receive-pack header exceeds limit")
		}

		u, err := parseRefUpdateLine(payload)
		if err != nil {
			return nil, nil, err
		}
		updates = append(updates, u)
		if len(updates) > maxRefUpdates {
			return nil, nil, fmt.Errorf("too many ref updates")
		}
	}
	return updates, raw.Bytes(), nil
}

func parseRefUpdateLine(payload []byte) (refUpdate, error) {
	if nul := bytes.IndexByte(payload, 0); nul >= 0 {
		payload = payload[:nul]
	}
	line := strings.TrimSpace(string(payload))
	fields := strings.Fields(line)
	if len(fields) != 3 {
		return refUpdate{}, fmt.Errorf("invalid ref-update line %q", line)
	}
	oldOID, newOID, refName := fields[0], fields[1], fields[2]
	if !isHexOID(oldOID) || !isHexOID(newOID) || len(oldOID) != len(newOID) {
		return refUpdate{}, fmt.Errorf("invalid OID in ref-update")
	}
	return refUpdate{oldOID: strings.ToLower(oldOID), newOID: strings.ToLower(newOID), refName: refName}, nil
}

func isHexOID(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for _, r := range s {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f' || r >= 'A' && r <= 'F') {
			return false
		}
	}
	return true
}

func refExists(ctx context.Context, repoDir, refName string) bool {
	_, err := runGit(ctx, repoDir, "show-ref", "--verify", "--quiet", refName)
	return err == nil
}

func commitExists(ctx context.Context, repoDir, oid string) bool {
	_, err := runGit(ctx, repoDir, "cat-file", "-e", oid+"^{commit}")
	return err == nil
}

func isAncestor(ctx context.Context, repoDir, oldOID, newOID string) bool {
	_, err := runGit(ctx, repoDir, "merge-base", "--is-ancestor", oldOID, newOID)
	return err == nil
}
