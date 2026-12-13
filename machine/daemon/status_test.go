package daemon

import (
	"context"
	"sync"
	"testing"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

func TestConnectionStatusTracksCloudReplies(t *testing.T) {
	clock := fakes.NewClock()
	d := New(Config{Clock: clock}, fakes.NewWorkspace(clock))
	check := func(want ConnectionState) {
		t.Helper()
		if got := d.ConnectionStatus(); got.State != want {
			t.Fatalf("status %+v, want %s", got, want)
		}
	}
	check(Connecting)
	s := newWSSession(nil)
	d.setConn(s)
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	var once sync.Once
	receive := func(typ c.MsgType, payload any) {
		t.Helper()
		env, err := c.NewEnvelope(typ, payload)
		if err != nil {
			t.Fatal(err)
		}
		if err = d.handleEnvelope(ctx, ctx, s, &wg, &once, env); err != nil {
			t.Fatal(err)
		}
	}
	receive(c.MsgHeartbeatAck, c.HeartbeatAck{})
	check(Connecting)
	receive(c.MsgWelcome, c.Welcome{Session: "one", HeartbeatSeconds: 10})
	check(Online)
	clock.Advance(29 * time.Second)
	check(Online)
	clock.Advance(time.Second)
	check(Stale)
	receive(c.MsgHeartbeatAck, c.HeartbeatAck{})
	check(Online)
	if !d.ConnectionStatus().LastReply.Equal(clock.Now()) {
		t.Fatal("missing last reply")
	}
	d.clearConn(s)
	check(Reconnecting)
	d.setConn(newWSSession(nil))
	check(Reconnecting)
}

func TestConnectionStatusOnDialFailure(t *testing.T) {
	d := New(Config{CloudURL: "invalid://cloud", Provider: "script"}, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for d.ConnectionStatus().State != Reconnecting {
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatal("dial failure left status connecting")
		}
	}
}
