package provider

type providerDefinition struct {
	defaultBin string
	new        func(string) Provider
}

var providerDefinitions = map[string]providerDefinition{
	"claude":      {defaultBin: "claude", new: NewClaude},
	"codex":       {defaultBin: "codex", new: NewCodex},
	"antigravity": {defaultBin: "agy", new: NewAntigravity},
	"dsh": {defaultBin: "dsh", new: func(bin string) Provider {
		return &headlessProvider{name: "dsh", binary: bin, args: []string{"--profile", "headless", "--json", "--"}}
	}},
	"opencode": {defaultBin: "opencode", new: func(bin string) Provider {
		return &headlessProvider{name: "opencode", binary: bin, args: []string{"run", "--format", "json", "--"}}
	}},
	"script": {new: func(string) Provider { return NewScript() }},
}

func lookupProvider(name string) (providerDefinition, bool) {
	if name == "" {
		name = "claude"
	}
	definition, ok := providerDefinitions[name]
	return definition, ok
}
