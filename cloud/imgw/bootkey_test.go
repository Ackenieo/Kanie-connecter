package imgw

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

type stubBootKeyService struct {
	pair *c.BootKeyPair
}

func (s *stubBootKeyService) KeyID() string         { return s.pair.KeyID }
func (s *stubBootKeyService) PrivateKeyPEM() string { return s.pair.PrivatePEM }
func (s *stubBootKeyService) IssueChallenge() (c.BootKeyChallenge, error) {
	return c.BootKeyChallenge{}, nil
}
func (s *stubBootKeyService) VerifyChallenge(string, string) error { return nil }
func (s *stubBootKeyService) ShouldPushKey(context.Context, c.MachineID, string) (bool, error) {
	return false, nil
}
func (s *stubBootKeyService) MarkConnected(context.Context, c.MachineID) error { return nil }

func TestGatewayBroadcastBootKeyAndSlashKey(t *testing.T) {
	ctx := context.Background()
	clk := fakes.NewClock()
	dir := fakes.NewDirectory()
	im := fakes.NewIM()

	pair, err := c.GenerateBootKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	gw := NewGateway(Config{}, Deps{
		IM:      im,
		Dir:     dir,
		Clock:   clk,
		BootKey: &stubBootKeyService{pair: pair},
	})
	im.Attach(gw.handleInbound)

	u, err := dir.CreateUser(ctx, "alice", c.RoleAdmin)
	if err != nil {
		t.Fatal(err)
	}
	code, err := dir.CreateBindCode(ctx, u.ID)
	if err != nil {
		t.Fatal(err)
	}

	who := c.IMIdentity{Platform: "telegram", UserID: "tg_100"}
	chat := c.IMChat{Platform: "telegram", ChatID: "chat_100"}
	im.SimulateInbound(ctx, c.IMInbound{From: who, Chat: chat, Command: "bind", Args: code})

	msgs := im.Messages()
	if len(msgs) != 2 || msgs[1].Filename != "mesh-"+pair.KeyID+".key" || string(msgs[1].Data) != pair.PrivatePEM {
		t.Fatalf("expected bind to deliver boot key file, got %+v", msgs)
	}

	// Simulate fresh gateway after restart (empty in-memory userChats) relying on persisted IMChatStore.
	pair2, err := c.GenerateBootKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	im2 := fakes.NewIM()
	gw2 := NewGateway(Config{}, Deps{
		IM:      im2,
		Dir:     dir,
		Clock:   clk,
		BootKey: &stubBootKeyService{pair: pair2},
	})
	im2.Attach(gw2.handleInbound)

	if sent := gw2.BroadcastBootKey(ctx); sent != 1 {
		t.Fatalf("BroadcastBootKey sent = %d, want 1", sent)
	}
	msgs2 := im2.Messages()
	if len(msgs2) != 1 || msgs2[0].Ref.Chat != chat || msgs2[0].Filename != "mesh-"+pair2.KeyID+".key" || string(msgs2[0].Data) != pair2.PrivatePEM {
		t.Fatalf("unexpected broadcast messages: %+v", msgs2)
	}

	// /key command re-sends current startup key.
	im2.SimulateInbound(ctx, c.IMInbound{From: who, Chat: chat, Command: "key"})
	msgs2 = im2.Messages()
	if len(msgs2) != 2 || msgs2[1].Filename != "mesh-"+pair2.KeyID+".key" {
		t.Fatalf("expected /key to resend key file, got %+v", msgs2)
	}
}

func TestTelegramSendDocumentMultipart(t *testing.T) {
	var gotChat, gotCaption, gotFilename, gotContent string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/sendDocument") {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			t.Errorf("ParseMultipartForm: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		gotChat = r.FormValue("chat_id")
		gotCaption = r.FormValue("caption")
		f, fh, err := r.FormFile("document")
		if err != nil {
			t.Errorf("FormFile: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		defer f.Close()
		gotFilename = fh.Filename
		b, _ := io.ReadAll(f)
		gotContent = string(b)

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true,"result":{"message_id":77,"chat":{"id":123}}}`))
	}))
	defer srv.Close()

	tg := NewTelegram("tok_test", srv.URL, srv.Client()).(c.IMDocumentSender)
	ref, err := tg.SendDocument(context.Background(), c.IMChat{Platform: "telegram", ChatID: "123"}, "mesh-key_1.key", []byte("PEM-DATA"), "hello key")
	if err != nil {
		t.Fatalf("SendDocument: %v", err)
	}
	if ref.MessageID != "77" || gotChat != "123" || gotCaption != "hello key" || gotFilename != "mesh-key_1.key" || gotContent != "PEM-DATA" {
		t.Fatalf("unexpected multipart upload: ref=%+v chat=%q caption=%q file=%q content=%q", ref, gotChat, gotCaption, gotFilename, gotContent)
	}
}
