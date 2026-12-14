package contracts

import (
	"strings"
	"testing"
)

func TestTelegramCardValid(t *testing.T) {
	for _, tc := range []struct {
		name string
		card *TelegramCard
		want bool
	}{
		{"valid", &TelegramCard{Title: "完成 ✅", Fields: []TelegramField{{Label: "状态", Value: "完成"}}}, true},
		{"absent", nil, false},
		{"blank", &TelegramCard{Title: "  "}, false},
		{"oversized", &TelegramCard{Title: "完成", Details: strings.Repeat("界", MaxTelegramCardBytes)}, false},
		{"oversized after escaping", &TelegramCard{Title: "完成", Details: strings.Repeat("<", MaxTelegramCardBytes/2)}, false},
		{"too many fields", &TelegramCard{Title: "完成", Fields: make([]TelegramField, 13)}, false},
		{"blank label", &TelegramCard{Title: "完成", Fields: []TelegramField{{Value: "完成"}}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.card.Valid(); got != tc.want {
				t.Fatalf("Valid() = %v, want %v", got, tc.want)
			}
		})
	}
}
