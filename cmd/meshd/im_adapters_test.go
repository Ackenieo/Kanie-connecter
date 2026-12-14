package main

import "testing"

func TestIMAdaptersFromConfig(t *testing.T) {
	if got := imAdapters(appConfig{}); len(got) != 0 {
		t.Fatalf("expected no adapters without credentials, got %d", len(got))
	}

	adapters := imAdapters(appConfig{
		TelegramBotToken:  "telegram-token",
		MatrixHomeserver:  "https://matrix.example",
		MatrixAccessToken: "matrix-token",
		FeishuAppID:       "app-id",
		FeishuAppSecret:   "app-secret",
		OneBotAPIURL:      "http://127.0.0.1:3000",
	})
	if len(adapters) != 4 {
		t.Fatalf("expected 4 adapters, got %d", len(adapters))
	}
	want := []string{"telegram", "matrix", "feishu", "onebot"}
	for i, platform := range want {
		if got := adapters[i].Platform(); got != platform {
			t.Fatalf("adapter %d: expected %s, got %s", i, platform, got)
		}
	}

	// Partial credentials never register a half-configured platform.
	partial := imAdapters(appConfig{MatrixHomeserver: "https://matrix.example", FeishuAppID: "app"})
	if len(partial) != 0 {
		t.Fatalf("expected incomplete credentials skipped, got %d", len(partial))
	}
}
