package contracts

// StickerAlias is a machine-chosen sentiment token. Machines send aliases
// because they cannot know which sticker packs a chat has installed; the
// IM gateway resolves an alias to a configured platform sticker (or falls
// back to the alias emoji when no sticker is configured).
type StickerAlias string

const (
	StickerWorking  StickerAlias = "working"
	StickerThinking StickerAlias = "thinking"
	StickerSuccess  StickerAlias = "success"
	StickerFailure  StickerAlias = "failure"
	StickerWarning  StickerAlias = "warning"
	StickerBlocked  StickerAlias = "blocked"
	StickerRocket   StickerAlias = "rocket"
	StickerQuestion StickerAlias = "question"
)

// stickerEmoji is the universal fallback so a machine sticker still reads
// correctly on platforms (or installs) without the pack.
var stickerEmoji = map[StickerAlias]string{
	StickerWorking:  "🔧",
	StickerThinking: "🤔",
	StickerSuccess:  "✅",
	StickerFailure:  "❌",
	StickerWarning:  "⚠️",
	StickerBlocked:  "⛔",
	StickerRocket:   "🚀",
	StickerQuestion: "❓",
}

// Valid reports whether the alias is one of the normative tokens.
func (s StickerAlias) Valid() bool {
	_, ok := stickerEmoji[s]
	return ok
}

// Emoji returns the fallback glyph, or "" for an unknown alias.
func (s StickerAlias) Emoji() string {
	return stickerEmoji[s]
}

// StickerAliases lists every alias so configs and tests can iterate them.
func StickerAliases() []StickerAlias {
	out := make([]StickerAlias, 0, len(stickerEmoji))
	for _, alias := range []StickerAlias{
		StickerWorking, StickerThinking, StickerSuccess, StickerFailure,
		StickerWarning, StickerBlocked, StickerRocket, StickerQuestion,
	} {
		out = append(out, alias)
	}
	return out
}
