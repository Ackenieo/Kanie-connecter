package workflow

import (
	"encoding/json"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

type reviewVerdictPayload struct {
	Verdict  string `json:"verdict"`
	Feedback string `json:"feedback"`
}

// ParseReviewVerdict extracts the final MESH_VERDICT JSON verdict from a review task summary.
func ParseReviewVerdict(summary string) (verdict, feedback string, ok bool) {
	idx := strings.LastIndex(summary, c.WorkflowVerdictPrefix)
	if idx < 0 {
		return "", "", false
	}
	tail := strings.TrimSpace(summary[idx+len(c.WorkflowVerdictPrefix):])
	// Stop at first newline if summary appended extra trailing lines.
	if nl := strings.IndexByte(tail, '\n'); nl >= 0 {
		tail = strings.TrimSpace(tail[:nl])
	}
	tail = strings.Trim(tail, "` ")
	start := strings.IndexByte(tail, '{')
	end := strings.LastIndexByte(tail, '}')
	if start < 0 || end <= start {
		return "", "", false
	}
	var payload reviewVerdictPayload
	if err := json.Unmarshal([]byte(tail[start:end+1]), &payload); err != nil {
		return "", "", false
	}
	v := strings.ToLower(strings.TrimSpace(payload.Verdict))
	if v != "approve" && v != "revise" {
		return "", "", false
	}
	return v, strings.TrimSpace(payload.Feedback), true
}
