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

	"github.com/Ackenieo/ssrconnecter/cli"
	"github.com/Ackenieo/ssrconnecter/cloud/broker"
	"github.com/Ackenieo/ssrconnecter/cloud/imgw"
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
	"github.com/Ackenieo/ssrconnecter/machine/daemon"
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
	// Alice only bound IM so far and has never connected a machine with a key file:
	// MUST NOT receive boot key on startup!
	if sent := gw1.BroadcastBootKey(ctx); sent != 0 {
		t.Fatalf("boot 1 IM broadcast sent = %d, want 0 before any machine connects", sent)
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

func TestMeshdAdminBootKeyRecipientManagement(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dsn := os.Getenv("TEST_DATABASE_URL")
	app, err := buildMeshApp(ctx, appConfig{
		ReposRoot:   t.TempDir(),
		MaxGitPacks: 2,
		DSN:         dsn,
		AdminToken:  "adm_bk_secret",
		InMemory:    dsn == "",
	})
	if err != nil {
		t.Fatalf("buildMeshApp: %v", err)
	}
	defer app.close()

	if app.pool != nil {
		if _, err := app.pool.Exec(ctx, `TRUNCATE TABLE audit_events, grants, task_events, tasks, peer_rules, machines, bind_codes, im_bindings, users, memories CASCADE`); err != nil {
			t.Fatalf("truncate postgres: %v", err)
		}
	}

	ts := httptest.NewServer(app.mux)
	defer ts.Close()

	admin := cli.NewClient(ts.URL, "adm_bk_secret", ts.Client())
	u, err := admin.CreateUser(ctx, c.CreateUserRequest{Name: "ops", Role: c.RoleMember})
	if err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	bc, err := admin.CreateBindCode(ctx, u.ID)
	if err != nil {
		t.Fatalf("CreateBindCode: %v", err)
	}
	if _, err := app.dir.BindIM(ctx, bc.Code, c.IMIdentity{Platform: "telegram", UserID: "tg_ops"}); err != nil {
		t.Fatalf("BindIM: %v", err)
	}

	// Initially auto + no connected machine -> eligible=false, broadcast=0.
	recips, err := admin.ListBootKeyRecipients(ctx)
	if err != nil || len(recips.Recipients) != 1 {
		t.Fatalf("ListBootKeyRecipients: err=%v list=%+v", err, recips)
	}
	if recips.Recipients[0].Policy != c.BootKeyPolicyAuto || recips.Recipients[0].Eligible {
		t.Fatalf("expected policy=auto eligible=false, got %+v", recips.Recipients[0])
	}
	b0, err := admin.BroadcastBootKey(ctx)
	if err != nil || b0.Sent != 0 {
		t.Fatalf("expected initial broadcast sent=0, got %+v err=%v", b0, err)
	}

	// Admin explicitly grants boot key delivery -> eligible=true, broadcast=1.
	if _, err := admin.SetUserBootKeyPolicy(ctx, u.ID, c.BootKeyPolicyAllow); err != nil {
		t.Fatalf("SetUserBootKeyPolicy allow: %v", err)
	}
	recips, err = admin.ListBootKeyRecipients(ctx)
	if err != nil || !recips.Recipients[0].Eligible || recips.Recipients[0].Policy != c.BootKeyPolicyAllow {
		t.Fatalf("expected policy=allow eligible=true, got %+v err=%v", recips, err)
	}
	b1, err := admin.BroadcastBootKey(ctx)
	if err != nil || b1.Sent != 1 || b1.KeyID != app.bootKey.KeyID() {
		t.Fatalf("expected broadcast sent=1, got %+v err=%v", b1, err)
	}

	// Admin explicitly denies -> eligible=false, broadcast=0.
	if _, err := admin.SetUserBootKeyPolicy(ctx, u.ID, c.BootKeyPolicyDeny); err != nil {
		t.Fatalf("SetUserBootKeyPolicy deny: %v", err)
	}
	b2, err := admin.BroadcastBootKey(ctx)
	if err != nil || b2.Sent != 0 {
		t.Fatalf("expected denied broadcast sent=0, got %+v err=%v", b2, err)
	}
}
