package wsclient

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func formatCommitMessage(meta c.SnapshotMeta) string {
	reason := strings.TrimSpace(strings.ReplaceAll(meta.Reason, "\r\n", " "))
	reason = strings.ReplaceAll(reason, "\n", " ")
	if reason == "" {
		reason = "snapshot"
	}

	var trailers []string
	if meta.Task != "" {
		trailers = append(trailers, "Mesh-Task: "+string(meta.Task))
	}
	if meta.Machine != "" {
		trailers = append(trailers, "Mesh-Machine: "+string(meta.Machine))
	}
	if meta.User != "" {
		trailers = append(trailers, "Mesh-User: "+string(meta.User))
	}
	if meta.Agent != "" {
		trailers = append(trailers, "Mesh-Agent: "+string(meta.Agent))
	}
	if meta.ToolCall != "" {
		trailers = append(trailers, "Mesh-Tool-Call: "+string(meta.ToolCall))
	}
	if len(trailers) == 0 {
		return reason + "\n"
	}
	return reason + "\n\n" + strings.Join(trailers, "\n") + "\n"
}

func parseCommitShow(raw string) (parent c.ChangesetID, createdAt time.Time, meta c.SnapshotMeta, err error) {
	parts := strings.SplitN(raw, "\x00", 4)
	if len(parts) < 4 {
		return "", time.Time{}, c.SnapshotMeta{}, fmt.Errorf("unexpected git show format")
	}

	parents := strings.Fields(parts[0])
	if len(parents) > 0 {
		parent = c.ChangesetFromHash(parents[0])
	}

	sec, parseErr := strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
	if parseErr == nil {
		createdAt = time.Unix(sec, 0).UTC()
	}

	meta.Reason = strings.TrimSpace(parts[2])
	for _, line := range strings.Split(parts[3], "\n") {
		line = strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "Mesh-Task:"):
			meta.Task = c.TaskID(strings.TrimSpace(strings.TrimPrefix(line, "Mesh-Task:")))
		case strings.HasPrefix(line, "Mesh-Machine:"):
			meta.Machine = c.MachineID(strings.TrimSpace(strings.TrimPrefix(line, "Mesh-Machine:")))
		case strings.HasPrefix(line, "Mesh-User:"):
			meta.User = c.UserID(strings.TrimSpace(strings.TrimPrefix(line, "Mesh-User:")))
		case strings.HasPrefix(line, "Mesh-Agent:"):
			meta.Agent = c.AgentID(strings.TrimSpace(strings.TrimPrefix(line, "Mesh-Agent:")))
		case strings.HasPrefix(line, "Mesh-Tool-Call:"):
			meta.ToolCall = c.ToolCallID(strings.TrimSpace(strings.TrimPrefix(line, "Mesh-Tool-Call:")))
		}
	}
	return parent, createdAt, meta, nil
}
