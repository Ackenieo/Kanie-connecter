package provider

import (
	"context"
	"encoding/json"
)

type headlessProvider struct {
	name   string
	binary string
	args   []string
}

func (p *headlessProvider) Name() string { return p.name }

func (p *headlessProvider) Spawn(ctx context.Context, spec SpawnSpec) (Session, error) {
	args := append(append([]string(nil), p.args...), buildFullPrompt(spec))
	parser := headlessStreamParser{name: p.name, writes: make(map[string]string)}
	return startCLISession(ctx, p.binary, args, spec, parser.parseLine)
}

type headlessStreamParser struct {
	name   string
	writes map[string]string
}

func (p *headlessStreamParser) parseLine(line string) []Event {
	var msg struct {
		Type    string `json:"type"`
		Text    string `json:"text"`
		Message string `json:"message"`
		Tool    string `json:"tool"`
		CallID  string `json:"callId"`
		Status  string `json:"status"`
		Part    struct {
			Text  string `json:"text"`
			Tool  string `json:"tool"`
			State struct {
				Status string `json:"status"`
			} `json:"state"`
		} `json:"part"`
	}
	if err := json.Unmarshal([]byte(line), &msg); err != nil {
		return []Event{{Kind: "text", Text: line}}
	}

	switch msg.Type {
	case "text":
		if p.name == "opencode" {
			msg.Text = msg.Part.Text
		}
		if msg.Text != "" {
			return []Event{{Kind: "text", Text: msg.Text}}
		}
	case "tool_call":
		return p.toolCall(msg.CallID, msg.Tool)
	case "tool_use":
		if msg.Part.State.Status == "completed" && isHeadlessWrite(msg.Part.Tool) {
			return []Event{{Kind: "tool_write", Text: msg.Part.Tool, WroteFile: true}}
		}
		return p.toolCall("", msg.Part.Tool)
	case "tool_result":
		tool := p.writes[msg.CallID]
		delete(p.writes, msg.CallID)
		if tool != "" && msg.Status == "completed" {
			return []Event{{Kind: "tool_write", Text: tool, WroteFile: true}}
		}
	case "error":
		if msg.Message != "" {
			return []Event{{Kind: "text", Text: msg.Message}}
		}
	}
	return nil
}

func (p *headlessStreamParser) toolCall(id, tool string) []Event {
	if id != "" && isHeadlessWrite(tool) {
		p.writes[id] = tool
	}
	if tool == "" {
		return nil
	}
	return []Event{{Kind: "tool_call", Text: tool}}
}

func isHeadlessWrite(tool string) bool {
	switch tool {
	case "write", "edit", "apply_patch", "write_file":
		return true
	default:
		return false
	}
}
