package wsclient

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

type pendingEntry struct {
	Project c.ProjectID `json:"project"`
	OID     string      `json:"oid"`
	Ref     string      `json:"ref"`
}

type offlineQueue struct {
	path string
	gate *opGate
}

func newOfflineQueue(path string) *offlineQueue {
	return &offlineQueue{
		path: path,
		gate: newOpGate(),
	}
}

func (q *offlineQueue) enqueue(e pendingEntry) error {
	q.gate.lock()
	defer q.gate.unlock()

	entries, err := q.readAllLocked()
	if err != nil {
		return err
	}
	for _, existing := range entries {
		if existing.Project == e.Project && existing.OID == e.OID && existing.Ref == e.Ref {
			return nil
		}
	}
	entries = append(entries, e)
	return q.writeAllLocked(entries)
}

func (q *offlineQueue) flush(ctx context.Context, pushFn func(ctx context.Context, e pendingEntry) error) int {
	q.gate.lock()
	defer q.gate.unlock()

	entries, err := q.readAllLocked()
	if err != nil || len(entries) == 0 {
		return 0
	}

	flushed := 0
	var remaining []pendingEntry
	for i, e := range entries {
		if ctx.Err() != nil {
			remaining = append(remaining, entries[i:]...)
			break
		}
		if err := pushFn(ctx, e); err != nil {
			if isPolicyError(err) {
				slog.Warn("wsclient: dropping rejected pending snapshot", "project_id", e.Project, "changeset_id", c.ChangesetFromHash(e.OID), "err", err)
				continue
			}
			remaining = append(remaining, entries[i:]...)
			break
		}
		flushed++
	}

	if writeErr := q.writeAllLocked(remaining); writeErr != nil {
		slog.Warn("wsclient: rewrite pending queue failed", "err", writeErr)
	}
	return flushed
}

func (q *offlineQueue) count() (int, error) {
	q.gate.lock()
	defer q.gate.unlock()
	entries, err := q.readAllLocked()
	if err != nil {
		return 0, err
	}
	return len(entries), nil
}

func (q *offlineQueue) readAllLocked() ([]pendingEntry, error) {
	data, err := os.ReadFile(q.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var out []pendingEntry
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var e pendingEntry
		if err := json.Unmarshal([]byte(line), &e); err != nil {
			continue
		}
		out = append(out, e)
	}
	return out, sc.Err()
}

func (q *offlineQueue) writeAllLocked(entries []pendingEntry) error {
	if len(entries) == 0 {
		if err := os.Remove(q.path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return nil
	}
	if err := os.MkdirAll(filepath.Dir(q.path), 0o755); err != nil {
		return err
	}
	var buf bytes.Buffer
	for _, e := range entries {
		b, err := json.Marshal(e)
		if err != nil {
			return err
		}
		buf.Write(b)
		buf.WriteByte('\n')
	}
	tmp := q.path + ".tmp"
	if err := os.WriteFile(tmp, buf.Bytes(), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, q.path)
}

func classifyPushError(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	low := strings.ToLower(msg)
	switch {
	case strings.Contains(low, "returned error: 401") || strings.Contains(low, "http 401") || strings.Contains(low, "authentication failed"):
		return c.Errorf(c.CodeUnauthenticated, "remote authentication failed")
	case strings.Contains(low, "returned error: 409") || strings.Contains(low, "http 409") || strings.Contains(low, "already exists"):
		return c.Errorf(c.CodeConflict, "remote ref already exists")
	case strings.Contains(low, "returned error: 403") || strings.Contains(low, "http 403") ||
		strings.Contains(low, "remote rejected") || strings.Contains(low, "hook declined") ||
		strings.Contains(low, "non-fast-forward"):
		return c.Errorf(c.CodeDenied, "remote policy rejected push")
	default:
		return c.Errorf(c.CodeUnavailable, "remote push failed: %v", err)
	}
}

func isPolicyError(err error) bool {
	code := c.CodeOf(err)
	return code == c.CodeDenied || code == c.CodeConflict || code == c.CodeUnauthenticated
}
