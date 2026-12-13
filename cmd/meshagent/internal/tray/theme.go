// Package tray renders read-only cloud status independently of the agent loop.
package tray

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/machine-mesh/mesh/machine/daemon"
)

//go:embed theme.json
var defaultTheme []byte

type style struct {
	Label string
	RGB   uint32
}

func (v style) tooltip(last time.Time) string {
	tip := "Machine Mesh · " + v.Label
	if !last.IsZero() {
		tip += "\n最近响应 " + last.Local().Format("01-02 15:04:05")
	}
	return tip
}

func parseTheme(data []byte) (map[daemon.ConnectionState]style, error) {
	var config map[daemon.ConnectionState]struct{ Label, Color string }
	if err := json.Unmarshal(defaultTheme, &config); err != nil {
		return nil, err
	}
	if len(data) > 0 {
		if err := json.Unmarshal(data, &config); err != nil {
			return nil, err
		}
	}
	if config == nil {
		return nil, fmt.Errorf("tray theme must be a JSON object")
	}
	result := make(map[daemon.ConnectionState]style)
	for state, item := range config {
		switch state {
		case daemon.Online, daemon.Stale, daemon.Connecting, daemon.Reconnecting:
		default:
			return nil, fmt.Errorf("unknown tray state %q", state)
		}
		rgb, err := strconv.ParseUint(strings.TrimPrefix(item.Color, "#"), 16, 24)
		if err != nil || len(item.Color) != 7 || item.Color[0] != '#' {
			return nil, fmt.Errorf("invalid #RRGGBB for %s", state)
		}
		if strings.TrimSpace(item.Label) == "" || strings.ContainsRune(item.Label, 0) || len(utf16.Encode([]rune(item.Label))) > 80 {
			return nil, fmt.Errorf("invalid tray label for %s", state)
		}
		result[state] = style{item.Label, uint32(rgb)}
	}
	return result, nil
}
