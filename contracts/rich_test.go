package contracts

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRichMessageValid(t *testing.T) {
	for _, tc := range []struct {
		name string
		msg  *RichMessage
		want bool
	}{
		{
			name: "title and text block",
			msg: &RichMessage{
				Title: "构建完成",
				Text:  "构建完成",
				Blocks: []RichBlock{
					{Kind: RichBlockText, Text: "3 个文件已更新"},
				},
			},
			want: true,
		},
		{
			name: "empty message",
			msg:  &RichMessage{},
			want: false,
		},
		{
			name: "blank title and text",
			msg:  &RichMessage{Title: "  ", Text: "\n"},
			want: false,
		},
		{
			name: "unknown block kind",
			msg:  &RichMessage{Title: "t", Blocks: []RichBlock{{Kind: "video", Text: "x"}}},
			want: false,
		},
		{
			name: "empty block",
			msg:  &RichMessage{Title: "t", Blocks: []RichBlock{{Kind: RichBlockText}}},
			want: false,
		},
		{
			name: "too many blocks",
			msg:  &RichMessage{Title: "t", Blocks: make([]RichBlock, MaxRichBlocks+1)},
			want: false,
		},
		{
			name: "oversized payload",
			msg:  &RichMessage{Title: "t", Text: strings.Repeat("界", MaxRichBytes)},
			want: false,
		},
		{
			name: "unknown sticker alias",
			msg:  &RichMessage{Title: "t", Sticker: "doge"},
			want: false,
		},
		{
			name: "known sticker alias",
			msg:  &RichMessage{Title: "t", Sticker: StickerSuccess},
			want: true,
		},
		{
			name: "unknown tone",
			msg:  &RichMessage{Title: "t", Tone: "purple"},
			want: false,
		},
		{
			name: "progress out of range",
			msg:  &RichMessage{Title: "t", Blocks: []RichBlock{{Kind: RichBlockProgress, Value: 101}}},
			want: false,
		},
		{
			name: "checklist item without text",
			msg:  &RichMessage{Title: "t", Blocks: []RichBlock{{Kind: RichBlockChecklist, Items: []RichListItem{{Label: "x"}}}}},
			want: false,
		},
		{
			name: "field without label",
			msg:  &RichMessage{Title: "t", Blocks: []RichBlock{{Kind: RichBlockFields, Items: []RichListItem{{Value: "x"}}}}},
			want: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.msg.Valid(); got != tc.want {
				t.Fatalf("Valid() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestRichMessageNormalizeTruncates(t *testing.T) {
	msg := RichMessage{Title: strings.Repeat("t", 500), Text: strings.Repeat("文", MaxRichBytes)}
	msg.Normalize()
	if !msg.Valid() {
		t.Fatalf("normalized message still invalid: %d blocks", len(msg.Blocks))
	}
	if len(msg.Title) > MaxRichTitleBytes {
		t.Fatalf("title not clamped: %d bytes", len(msg.Title))
	}
	if len(msg.Text) > MaxEventTextBytes {
		t.Fatalf("text not clamped: %d bytes", len(msg.Text))
	}

	spare := RichMessage{Title: "t", Blocks: make([]RichBlock, MaxRichBlocks+5)}
	for i := range spare.Blocks {
		spare.Blocks[i] = RichBlock{Kind: RichBlockText, Text: "line"}
	}
	spare.Normalize()
	if len(spare.Blocks) != MaxRichBlocks {
		t.Fatalf("blocks not clamped: %d", len(spare.Blocks))
	}

	junk := RichMessage{Title: "t", Blocks: []RichBlock{
		{Kind: "video", Text: "x"},
		{Kind: RichBlockText, Text: "kept"},
	}}
	junk.Normalize()
	if len(junk.Blocks) != 1 || junk.Blocks[0].Text != "kept" {
		t.Fatalf("invalid block not dropped: %+v", junk.Blocks)
	}
}

func TestStickerAliasEmoji(t *testing.T) {
	for _, alias := range []StickerAlias{
		StickerWorking, StickerThinking, StickerSuccess, StickerFailure,
		StickerWarning, StickerBlocked, StickerRocket, StickerQuestion,
	} {
		if !alias.Valid() {
			t.Errorf("%q should be valid", alias)
		}
		if alias.Emoji() == "" {
			t.Errorf("%q has no emoji fallback", alias)
		}
	}
	if StickerAlias("doge").Valid() || StickerAlias("").Valid() {
		t.Fatal("unknown alias accepted")
	}
	if got := StickerAlias("doge").Emoji(); got != "" {
		t.Fatalf("unknown alias emoji = %q", got)
	}
}

func TestRichMessageRidesTaskEvent(t *testing.T) {
	msg := RichMessage{Title: "构建完成", Text: "构建完成", Sticker: StickerSuccess}
	data, err := json.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	ev := TaskEvent{Task: NewTaskID(), Epoch: 1, Seq: 1, Kind: EventRich, Data: data}
	env, err := NewEnvelope(MsgTaskEvent, ev)
	if err != nil {
		t.Fatal(err)
	}
	var back TaskEvent
	if err := env.Decode(&back); err != nil {
		t.Fatal(err)
	}
	if back.Kind != EventRich {
		t.Fatalf("kind = %q", back.Kind)
	}
	var decoded RichMessage
	if err := json.Unmarshal(back.Data, &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.Valid() || decoded.Sticker != StickerSuccess {
		t.Fatalf("decoded = %+v", decoded)
	}
}
