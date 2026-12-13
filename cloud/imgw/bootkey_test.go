package imgw

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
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

func TestGatewayBootKeyEligibilityAndAdminPolicy(t *testing.T) {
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

	alice, err := dir.CreateUser(ctx, "alice", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	bob, err := dir.CreateUser(ctx, "bob", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	codeAlice, _ := dir.CreateBindCode(ctx, alice.ID)
	codeBob, _ := dir.CreateBindCode(ctx, bob.ID)

	aliceWho := c.IMIdentity{Platform: "telegram", UserID: "tg_alice"}
	aliceChat := c.IMChat{Platform: "telegram", ChatID: "chat_alice"}
	bobWho := c.IMIdentity{Platform: "telegram", UserID: "tg_bob"}
	bobChat := c.IMChat{Platform: "telegram", ChatID: "chat_bob"}

	// 1. /bind alone MUST NOT deliver the boot key file.
	im.SimulateInbound(ctx, c.IMInbound{From: aliceWho, Chat: aliceChat, Command: "bind", Args: codeAlice})
	im.SimulateInbound(ctx, c.IMInbound{From: bobWho, Chat: bobChat, Command: "bind", Args: codeBob})
	for _, msg := range im.Messages() {
		if msg.Filename != "" || strings.Contains(msg.Text, "BEGIN PRIVATE KEY") {
			t.Fatalf("/bind must not deliver boot key file, got %+v", msg)
		}
	}

	// 2. Newly bound users without a key-connected machine receive 0 broadcasts and /key is denied.
	if sent := gw.BroadcastBootKey(ctx); sent != 0 {
		t.Fatalf("expected 0 eligible broadcasts after bind-only, got %d", sent)
	}
	im.SimulateInbound(ctx, c.IMInbound{From: aliceWho, Chat: aliceChat, Command: "key"})
	msgs := im.Messages()
	last := msgs[len(msgs)-1]
	if last.Filename != "" || !strings.Contains(last.Text, "denied") {
		t.Fatalf("expected /key denied before connecting a machine, got %+v", last)
	}

	// 3. Alice registers a machine that connects with a key file -> becomes eligible under 'auto'.
	mAlice, _, err := dir.RegisterMachine(ctx, "alice-pc", alice.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := dir.MarkMachineConnected(ctx, mAlice.ID, clk.Now()); err != nil {
		t.Fatal(err)
	}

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
		t.Fatalf("expected 1 eligible broadcast (alice only), got %d", sent)
	}
	msgs2 := im2.Messages()
	if len(msgs2) != 1 || msgs2[0].Ref.Chat != aliceChat || msgs2[0].Filename != "mesh-"+pair2.KeyID+".key" || string(msgs2[0].Data) != pair2.PrivatePEM {
		t.Fatalf("unexpected broadcast messages: %+v", msgs2)
	}

	// Alice can use /key; Bob is still denied.
	im2.SimulateInbound(ctx, c.IMInbound{From: aliceWho, Chat: aliceChat, Command: "key"})
	im2.SimulateInbound(ctx, c.IMInbound{From: bobWho, Chat: bobChat, Command: "key"})
	msgs2 = im2.Messages()
	if msgs2[1].Filename != "mesh-"+pair2.KeyID+".key" {
		t.Fatalf("expected alice /key to succeed, got %+v", msgs2[1])
	}
	if msgs2[2].Filename != "" || !strings.Contains(msgs2[2].Text, "denied") {
		t.Fatalf("expected bob /key denied, got %+v", msgs2[2])
	}

	// 4. Server admin overrides: deny alice, explicitly allow bob.
	if err := dir.SetUserBootKeyPolicy(ctx, alice.ID, c.BootKeyPolicyDeny); err != nil {
		t.Fatal(err)
	}
	if err := dir.SetUserBootKeyPolicy(ctx, bob.ID, c.BootKeyPolicyAllow); err != nil {
		t.Fatal(err)
	}
	im3 := fakes.NewIM()
	gw3 := NewGateway(Config{}, Deps{
		IM:      im3,
		Dir:     dir,
		Clock:   clk,
		BootKey: &stubBootKeyService{pair: pair2},
	})
	im3.Attach(gw3.handleInbound)

	if sent := gw3.BroadcastBootKey(ctx); sent != 1 {
		t.Fatalf("expected 1 broadcast (bob allowed, alice denied), got %d", sent)
	}
	msgs3 := im3.Messages()
	if len(msgs3) != 1 || msgs3[0].Ref.Chat != bobChat {
		t.Fatalf("expected broadcast only to bob, got %+v", msgs3)
	}

	// 5. Reset alice to auto and revoke her only machine -> no longer eligible.
	if err := dir.SetUserBootKeyPolicy(ctx, alice.ID, c.BootKeyPolicyAuto); err != nil {
		t.Fatal(err)
	}
	if err := dir.RevokeMachine(ctx, mAlice.ID); err != nil {
		t.Fatal(err)
	}
	if ok, err := dir.CanReceiveBootKey(ctx, alice.ID); err != nil || ok {
		t.Fatalf("expected revoked machine owner not eligible under auto, ok=%v err=%v", ok, err)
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
