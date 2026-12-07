package provider

import "testing"

func TestHeadlessCLIEvents(t *testing.T) {
	tests := []struct {
		name string
		line string
		want Event
	}{
		{"dsh", `{"type":"text","text":"dsh reply"}`, Event{Kind: "text", Text: "dsh reply"}},
		{"dsh", `{"type":"tool_call","tool":"read_file"}`, Event{Kind: "tool_call", Text: "read_file"}},
		{"opencode", `{"type":"text","part":{"text":"opencode reply"}}`, Event{Kind: "text", Text: "opencode reply"}},
		{"opencode", `{"type":"tool_use","part":{"tool":"edit","state":{"status":"completed"}}}`, Event{Kind: "tool_write", Text: "edit", WroteFile: true}},
	}
	for _, tt := range tests {
		parser := headlessStreamParser{name: tt.name, writes: make(map[string]string)}
		got := parser.parseLine(tt.line)
		if len(got) != 1 || got[0] != tt.want {
			t.Errorf("%s: parseHeadlessLine(%s) = %+v, want %+v", tt.name, tt.line, got, tt.want)
		}
	}
}

func TestHeadlessWriteNeedsSuccessfulResult(t *testing.T) {
	parser := headlessStreamParser{name: "dsh", writes: make(map[string]string)}
	parser.parseLine(`{"type":"tool_call","callId":"1","tool":"apply_patch"}`)
	if got := parser.parseLine(`{"type":"tool_result","callId":"1","status":"error"}`); len(got) != 0 {
		t.Fatalf("failed write emitted %+v", got)
	}
	parser.parseLine(`{"type":"tool_call","callId":"2","tool":"apply_patch"}`)
	got := parser.parseLine(`{"type":"tool_result","callId":"2","status":"completed"}`)
	if len(got) != 1 || !got[0].WroteFile {
		t.Fatalf("successful write emitted %+v", got)
	}
}
