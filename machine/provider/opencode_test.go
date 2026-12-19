package provider

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
)

func TestOpenCodeFlagDetectionAndArgs(t *testing.T) {
	tests := []struct {
		name   string
		help   string
		hasMCP bool
		want   []string
	}{
		{
			name:   "legacy without optional flags",
			help:   "USAGE: opencode run [flags]\n  --format choice  Output format",
			hasMCP: true,
			want:   []string{"run", "--format", "json"},
		},
		{
			name:   "modern v2.4+ with MCP",
			help:   "FLAGS:\n  --format choice\n  --archived\n  --auto\nGLOBAL FLAGS:\n  --standalone",
			hasMCP: true,
			want:   []string{"run", "--format", "json", "--auto", "--archived", "--standalone"},
		},
		{
			name:   "modern v2.4+ without MCP skips standalone",
			help:   "FLAGS:\n  --format choice\n  --archived\n  --auto\nGLOBAL FLAGS:\n  --standalone",
			hasMCP: false,
			want:   []string{"run", "--format", "json", "--auto", "--archived"},
		},
		{
			name:   "empty or failed probe falls back safely",
			help:   "",
			hasMCP: true,
			want:   []string{"run", "--format", "json"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			flags := parseOpenCodeSupportedFlags(tc.help)
			got := buildOpenCodeArgs(flags, tc.hasMCP, "", "")
			if !slices.Equal(got, tc.want) {
				t.Fatalf("buildOpenCodeArgs = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestOpenCodeProviderDetectFlagsCachedOnce(t *testing.T) {
	var calls atomic.Int32
	p := &OpenCodeProvider{
		binary: "opencode",
		probeFn: func(_ context.Context, _ string) string {
			calls.Add(1)
			return "FLAGS: --auto --standalone"
		},
	}

	f1 := p.detectFlags(context.Background())
	f2 := p.detectFlags(context.Background())
	if calls.Load() != 1 {
		t.Fatalf("probe called %d times, want 1", calls.Load())
	}
	if !f1.auto || f1.archived || !f1.standalone || f1 != f2 {
		t.Fatalf("unexpected cached flags: f1=%+v f2=%+v", f1, f2)
	}
}
