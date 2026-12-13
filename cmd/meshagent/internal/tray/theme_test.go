package tray

import (
	"strings"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/machine/daemon"
)

func TestThemeCoversEachState(t *testing.T) {
	theme, err := parseTheme(defaultTheme)
	if err != nil {
		t.Fatal(err)
	}
	colors := map[uint32]bool{}
	for state, label := range map[daemon.ConnectionState]string{
		daemon.Connecting: "连接中", daemon.Online: "已连接", daemon.Stale: "心跳超时", daemon.Reconnecting: "重连中",
	} {
		v := theme[state]
		if !strings.Contains(v.Label, label) || colors[v.RGB] {
			t.Fatalf("%s: %+v", state, v)
		}
		colors[v.RGB] = true
	}
}
func TestCustomThemeAndReplyTime(t *testing.T) {
	if _, err := parseTheme([]byte("null")); err == nil {
		t.Fatal("null erased the default theme")
	}
	theme, err := parseTheme([]byte(`{"online":{"label":"Ready","color":"#123456"}}`))
	if err != nil {
		t.Fatal(err)
	}
	v := theme[daemon.Online]
	if v.RGB != 0x123456 || theme[daemon.Stale].Label == "" {
		t.Fatal(theme)
	}
	if got := v.tooltip(time.Date(2026, 1, 1, 12, 34, 56, 0, time.Local)); !strings.Contains(got, "Ready") || !strings.Contains(got, "12:34:56") {
		t.Fatal(got)
	}
	if _, err := parseTheme([]byte(`{"online":{"label":"Bad","color":"#xyzxyz"}}`)); err == nil {
		t.Fatal("invalid color accepted")
	}
}
