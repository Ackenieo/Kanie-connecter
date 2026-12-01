package contracts

import (
	"encoding/json"
	"net/http"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestIDs(t *testing.T) {
	seen := map[TaskID]bool{}
	for i := 0; i < 1000; i++ {
		id := NewTaskID()
		if !id.Valid() {
			t.Fatalf("invalid id %q", id)
		}
		if seen[id] {
			t.Fatalf("duplicate id %q", id)
		}
		seen[id] = true
	}
	if TaskID("usr_" + strings.Repeat("0", 26)).Valid() {
		t.Fatal("wrong prefix accepted")
	}
	c := ChangesetFromHash("ABCdef0123")
	if !c.Valid() || c.Hash() != "abcdef0123" {
		t.Fatalf("changeset %q", c)
	}
	if ChangesetID("chg_").Valid() || ChangesetID("chg_x/y").Valid() {
		t.Fatal("bad changeset accepted")
	}
}

func TestTransitionTable(t *testing.T) {
	all := []TaskState{TaskQueued, TaskLeased, TaskRunning, TaskDelegated, TaskAwaitingConfirm,
		TaskSucceeded, TaskFailed, TaskCancelled, TaskOutcomeUnknown}
	for _, s := range []TaskState{TaskSucceeded, TaskFailed, TaskCancelled, TaskOutcomeUnknown} {
		if !s.Terminal() {
			t.Errorf("%s should be terminal", s)
		}
	}
	// Every non-terminal state can be cancelled.
	for _, s := range all {
		if !s.Terminal() && !CanTransition(s, TaskCancelled) {
			t.Errorf("%s cannot be cancelled", s)
		}
	}
	// outcome_unknown is never re-queued, and nothing that may have side
	// effects goes back to queued.
	for _, s := range []TaskState{TaskRunning, TaskDelegated, TaskAwaitingConfirm, TaskOutcomeUnknown} {
		if CanTransition(s, TaskQueued) {
			t.Errorf("%s -> queued must be illegal", s)
		}
	}
	// Every target is a known state; queued reachable only from leased.
	for from, tos := range TaskTransitions {
		for _, to := range tos {
			if !slices.Contains(all, to) {
				t.Errorf("unknown state %s", to)
			}
			if to == TaskQueued && from != TaskLeased {
				t.Errorf("%s -> queued", from)
			}
		}
	}
}

func TestLeaseExpiry(t *testing.T) {
	cases := map[TaskState]TaskState{
		TaskLeased:          TaskQueued,
		TaskRunning:         TaskOutcomeUnknown,
		TaskDelegated:       TaskOutcomeUnknown,
		TaskAwaitingConfirm: TaskOutcomeUnknown,
	}
	for from, want := range cases {
		got, ok := OnLeaseExpiry(from)
		if !ok || got != want {
			t.Errorf("OnLeaseExpiry(%s) = %s,%v want %s", from, got, ok, want)
		}
		if !CanTransition(from, got) {
			t.Errorf("expiry transition %s -> %s not in table", from, got)
		}
	}
	if _, ok := OnLeaseExpiry(TaskQueued); ok {
		t.Error("queued holds no lease")
	}
}

func TestRetryable(t *testing.T) {
	if CodeOutcomeUnknown.Retryable() {
		t.Fatal("outcome_unknown must never be retryable")
	}
	if !CodeUnavailable.Retryable() || !CodeMachineOffline.Retryable() {
		t.Fatal("non-delivery codes must be retryable")
	}
}

var toolName = regexp.MustCompile(`^[a-z0-9_]{1,64}$`)

func TestToolSpecs(t *testing.T) {
	names := map[string]bool{}
	for _, s := range ToolSpecs {
		if !toolName.MatchString(s.Name) {
			t.Errorf("bad tool name %q", s.Name)
		}
		if names[s.Name] {
			t.Errorf("duplicate tool %q", s.Name)
		}
		names[s.Name] = true
		if _, ok := ToolTiers[s.Name]; !ok {
			t.Errorf("tool %q has no tier", s.Name)
		}
		var schema struct {
			Type       string                     `json:"type"`
			Required   []string                   `json:"required"`
			Properties map[string]json.RawMessage `json:"properties"`
		}
		if err := json.Unmarshal(s.InputSchema, &schema); err != nil {
			t.Errorf("%s: schema not JSON: %v", s.Name, err)
			continue
		}
		if schema.Type != "object" {
			t.Errorf("%s: schema type %q", s.Name, schema.Type)
		}
		tags := jsonTags(reflect.TypeOf(s.Args))
		for p := range schema.Properties {
			if !tags[p] {
				t.Errorf("%s: schema property %q missing from %T", s.Name, p, s.Args)
			}
		}
		for tag := range tags {
			if _, ok := schema.Properties[tag]; !ok {
				t.Errorf("%s: struct field %q missing from schema", s.Name, tag)
			}
		}
		for _, r := range schema.Required {
			if _, ok := schema.Properties[r]; !ok {
				t.Errorf("%s: required %q not a property", s.Name, r)
			}
		}
	}
	for name := range ToolTiers {
		if !names[name] {
			t.Errorf("tier for unknown tool %q", name)
		}
	}
	for _, l := range LocalTools {
		if !names[l] || strings.HasPrefix(l, "mesh_") {
			t.Errorf("bad local tool %q", l)
		}
	}
	if ToolTiers[ToolPromote] != Tier2External {
		t.Error("promote must be tier 2")
	}
}

func jsonTags(t reflect.Type) map[string]bool {
	out := map[string]bool{}
	for i := 0; i < t.NumField(); i++ {
		tag := strings.Split(t.Field(i).Tag.Get("json"), ",")[0]
		if tag != "" && tag != "-" {
			out[tag] = true
		}
	}
	return out
}

func TestEnvelopeRoundTrip(t *testing.T) {
	env, err := NewEnvelope(MsgTaskClaim, TaskClaim{Task: NewTaskID()})
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(env)
	var back Envelope
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	var c TaskClaim
	if err := back.Decode(&c); err != nil || !c.Task.Valid() || back.V != ProtocolVersion {
		t.Fatalf("round trip failed: %+v %v", back, err)
	}
}

func TestHTTPStatusRoundTrip(t *testing.T) {
	codes := []Code{
		CodeInvalidArgument,
		CodeUnauthenticated,
		CodeDenied,
		CodeNotFound,
		CodeQuotaExceeded,
		CodeUnavailable,
		CodeOutcomeUnknown,
	}
	for _, code := range codes {
		st := HTTPStatus(code)
		if st < http.StatusBadRequest {
			t.Fatalf("unexpected status %d for %s", st, code)
		}
		if got := CodeFromHTTP(st); got == "" {
			t.Fatalf("empty code from status %d", st)
		}
	}
	if HTTPStatus(CodeMachineOffline) != http.StatusServiceUnavailable {
		t.Fatalf("machine_offline should be 503")
	}
}
