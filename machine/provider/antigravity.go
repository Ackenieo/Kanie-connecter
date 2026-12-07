package provider

import (
	"context"
	"encoding/json"
)

// AntigravityProvider runs Google Antigravity CLI in headless mode.
type AntigravityProvider struct {
	binary string
}

// NewAntigravity returns a Provider backed by the Antigravity CLI.
func NewAntigravity(binary string) Provider {
	if binary == "" {
		binary = "agy"
	}
	return &AntigravityProvider{binary: binary}
}

func (p *AntigravityProvider) Name() string { return "antigravity" }

func (p *AntigravityProvider) Spawn(ctx context.Context, spec SpawnSpec) (Session, error) {
	args := []string{"--output-format", "stream-json", "--print=" + buildFullPrompt(spec)}
	var parser antigravityStreamParser
	// agy discovers MCP configuration from the workspace or user profile.
	return startCLISession(ctx, p.binary, args, spec, parser.parseLine)
}

type antigravityStreamParser struct {
	streamedText bool
}

func (p *antigravityStreamParser) parseLine(line string) []Event {
	var msg struct {
		Event      string `json:"event"`
		StepUpdate struct {
			StepType  string `json:"step_type"`
			TextDelta string `json:"text_delta"`
		} `json:"step_update"`
		Result struct {
			Response string `json:"response"`
			Error    string `json:"error"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(line), &msg); err != nil {
		return []Event{{Kind: "text", Text: line}}
	}

	switch msg.Event {
	case "step_update":
		if msg.StepUpdate.StepType == "agent_response" && msg.StepUpdate.TextDelta != "" {
			p.streamedText = true
			return []Event{{Kind: "text", Text: msg.StepUpdate.TextDelta}}
		}
	case "result":
		var events []Event
		if !p.streamedText && msg.Result.Response != "" {
			events = append(events, Event{Kind: "text", Text: msg.Result.Response})
		}
		if msg.Result.Error != "" {
			events = append(events, Event{Kind: "text", Text: msg.Result.Error})
		}
		p.streamedText = false
		return events
	}
	return nil
}
