package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/machine-mesh/mesh/cloud/broker"
	"github.com/machine-mesh/mesh/cloud/imgw"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
	"github.com/machine-mesh/mesh/machine/daemon"
)

func TestBootKeyRestartDistributionAndAutoLatestKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	clk := fakes.NewClock()
	dir := fakes.NewDirectory()

	// Seed a bound IM user so startup key broadcast has a target chat.
	alice, err := dir.CreateUser(ctx, "alice", c.RoleAdmin)
	if err != nil {
		t.Fatal(err)
	}
	code, err := dir.CreateBindCode(ctx, alice.ID)
	if err != nil {
		t.Fatal(err)
	}
	aliceIM := c.IMIdentity{Platform: "telegram", UserID: "tg_alice"}
	aliceChat := c.IMChat{Platform: "telegram", ChatID: "chat_alice"}
	if _, err := dir.BindIM(ctx, code, aliceIM); err != nil {
		t.Fatal(err)
	}
	_ = dir.RecordIMChat(ctx, aliceIM, aliceChat)

	m1, tok1, err := dir.RegisterMachine(ctx, "previously-connected", alice.ID)
	if err != nil {
		t.Fatal(err)
	}
	mNew, tokNew, err := dir.RegisterMachine(ctx, "never-connected", alice.ID)
	if err != nil {
		t.Fatal(err)
	}

	// ---- Server Boot #1 ----
	bk1, err := newBootKeyManager(clk, dir)
	if err != nil {
		t.Fatal(err)
	}
	im1 := fakes.NewIM()
	gw1 := imgw.NewGateway(imgw.Config{}, imgw.Deps{IM: im1, Dir: dir, Clock: clk, BootKey: bk1})
	if sent := gw1.BroadcastBootKey(ctx); sent != 1 {
		t.Fatalf("boot 1 IM broadcast sent = %d, want 1", sent)
	}
	if msgs := im1.Messages(); len(msgs) != 1 || msgs[0].Filename != "mesh-"+bk1.KeyID()+".key" {
		t.Fatalf("boot 1 IM did not receive key file: %+v", msgs)
	}

	srv1 := broker.NewServer(broker.Deps{Dir: dir, Clock: clk, BootKey: bk1}, nil)
	mux1 := http.NewServeMux()
	srv1.RegisterRoutes(mux1)
	ts1 := httptest.NewServer(mux1)

	// Never-connected machine without key file must NOT come online.
	noKeyWork := filepath.Join(t.TempDir(), "nokey")
	dNoKey := daemon.New(daemon.Config{
		CloudURL:      "ws" + strings.TrimPrefix(ts1.URL, "http") + "/v1/machine/connect",
		Token:         tokNew,
		MachineID:     mNew.ID,
		WorkDir:       noKeyWork,
		Provider:      "script",
		ReconnectBase: 20 * time.Millisecond,
		ReconnectMax:  50 * time.Millisecond,
	}, fakes.NewWorkspace(clk))
	noKeyCtx, noKeyCancel := context.WithCancel(ctx)
	noKeyDone := make(chan error, 1)
	go func() { noKeyDone <- dNoKey.Run(noKeyCtx) }()
	time.Sleep(150 * time.Millisecond)
	if srv1.Broker().Online(mNew.ID) {
		t.Fatal("machine without startup key file must not connect")
	}
	noKeyCancel()
	<-noKeyDone

	// Machine 1 has boot 1 key file -> decrypts "Katieo" challenge -> comes online!
	key1File := filepath.Join(t.TempDir(), "boot1.key")
	if err := os.WriteFile(key1File, []byte(bk1.PrivateKeyPEM()), 0o600); err != nil {
		t.Fatal(err)
	}
	m1Work := filepath.Join(t.TempDir(), "m1")
	d1 := daemon.New(daemon.Config{
		CloudURL:      "ws" + strings.TrimPrefix(ts1.URL, "http") + "/v1/machine/connect",
		Token:         tok1,
		MachineID:     m1.ID,
		KeyFile:       key1File,
		WorkDir:       m1Work,
		Provider:      "script",
		ReconnectBase: 20 * time.Millisecond,
		ReconnectMax:  50 * time.Millisecond,
	}, fakes.NewWorkspace(clk))
	d1Ctx, d1Cancel := context.WithCancel(ctx)
	d1Done := make(chan error, 1)
	go func() { d1Done <- d1.Run(d1Ctx) }()
	waitBootOnline(t, srv1.Broker(), m1.ID, 5*time.Second)

	// Shut down Boot #1 and daemon 1 cleanly.
	d1Cancel()
	<-d1Done
	srv1.Close()
	ts1.Close()

	// ---- Server Boot #2 (fresh keypair!) ----
	bk2, err := newBootKeyManager(clk, dir)
	if err != nil {
		t.Fatal(err)
	}
	if bk2.KeyID() == bk1.KeyID() {
		t.Fatalf("boot 2 must generate a brand new keypair, got duplicate %s", bk2.KeyID())
	}
	im2 := fakes.NewIM()
	gw2 := imgw.NewGateway(imgw.Config{}, imgw.Deps{IM: im2, Dir: dir, Clock: clk, BootKey: bk2})
	if sent := gw2.BroadcastBootKey(ctx); sent != 1 {
		t.Fatalf("boot 2 IM broadcast sent = %d, want 1", sent)
	}
	if msgs := im2.Messages(); len(msgs) != 1 || msgs[0].Filename != "mesh-"+bk2.KeyID()+".key" {
		t.Fatalf("boot 2 IM did not receive new key file: %+v", msgs)
	}

	srv2 := broker.NewServer(broker.Deps{Dir: dir, Clock: clk, BootKey: bk2}, nil)
	defer srv2.Close()
	mux2 := http.NewServeMux()
	srv2.RegisterRoutes(mux2)
	ts2 := httptest.NewServer(mux2)
	defer ts2.Close()

	// Previously connected Machine 1 reconnects with NO -key flag (holding stale boot 1 mesh.key).
	// Server automatically pushes MsgBootKey(bk2) -> Machine 1 updates <workdir>/mesh.key -> decrypts Boot #2 "Katieo" -> comes online!
	d1Boot2 := daemon.New(daemon.Config{
		CloudURL:      "ws" + strings.TrimPrefix(ts2.URL, "http") + "/v1/machine/connect",
		Token:         tok1,
		MachineID:     m1.ID,
		WorkDir:       m1Work,
		Provider:      "script",
		ReconnectBase: 20 * time.Millisecond,
		ReconnectMax:  50 * time.Millisecond,
	}, fakes.NewWorkspace(clk))
	d1b2Ctx, d1b2Cancel := context.WithCancel(ctx)
	d1b2Done := make(chan error, 1)
	go func() { d1b2Done <- d1Boot2.Run(d1b2Ctx) }()
	waitBootOnline(t, srv2.Broker(), m1.ID, 5*time.Second)
	d1b2Cancel()
	<-d1b2Done

	// Verify <workdir>/mesh.key on Machine 1 was updated to Boot #2's key!
	rawLatest, err := os.ReadFile(filepath.Join(m1Work, daemon.DefaultKeyFileName))
	if err != nil {
		t.Fatalf("read updated mesh.key: %v", err)
	}
	_, latestID, err := c.ParseBootPrivateKeyPEM(rawLatest)
	if err != nil || latestID != bk2.KeyID() {
		t.Fatalf("expected mesh.key updated to %s, got %q err=%v", bk2.KeyID(), latestID, err)
	}

	// Machine 1 restarts again (even if an old -key boot1.key flag is still passed!) ->
	// automatically uses latest <workdir>/mesh.key (bk2) and connects!
	d1Boot2Again := daemon.New(daemon.Config{
		CloudURL:      "ws" + strings.TrimPrefix(ts2.URL, "http") + "/v1/machine/connect",
		Token:         tok1,
		MachineID:     m1.ID,
		KeyFile:       key1File, // stale explicit flag
		WorkDir:       m1Work,   // contains newer mesh.key (bk2)
		Provider:      "script",
		ReconnectBase: 20 * time.Millisecond,
		ReconnectMax:  50 * time.Millisecond,
	}, fakes.NewWorkspace(clk))
	d1b2AgainCtx, d1b2AgainCancel := context.WithCancel(ctx)
	d1b2AgainDone := make(chan error, 1)
	go func() { d1b2AgainDone <- d1Boot2Again.Run(d1b2AgainCtx) }()
	waitBootOnline(t, srv2.Broker(), m1.ID, 5*time.Second)
	d1b2AgainCancel()
	<-d1b2AgainDone
}

func waitBootOnline(t *testing.T, b c.Broker, mid c.MachineID, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if b.Online(mid) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for machine %s to come online", mid)
}
