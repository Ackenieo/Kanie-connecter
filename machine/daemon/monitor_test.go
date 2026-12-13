package daemon

import (
	"sync"
	"testing"

	c "github.com/machine-mesh/mesh/contracts"
)

func TestMonitorOnlyDoesNotAdvertiseOrClaimWork(t *testing.T) {
	d := New(Config{MonitorOnly: true}, nil)
	s := newWSSession(nil)
	d.setConn(s)
	ctx := t.Context()
	if err := d.sendHello(ctx, s); err != nil {
		t.Fatal(err)
	}
	var hello c.Hello
	if err := (<-s.writeCh).Decode(&hello); err != nil {
		t.Fatal(err)
	}
	if len(hello.Tools)+len(hello.Providers)+hello.MaxTasks != 0 {
		t.Fatalf("monitor exposed execution: %+v", hello)
	}
	var wg sync.WaitGroup
	var once sync.Once
	offer := c.TaskOffer{Task: c.NewTaskID()}
	env, err := c.NewEnvelope(c.MsgTaskOffer, offer)
	if err != nil {
		t.Fatal(err)
	}
	if err = d.handleEnvelope(ctx, ctx, s, &wg, &once, env); err != nil {
		t.Fatal(err)
	}
	if len(s.writeCh) != 0 {
		t.Fatal("monitor claimed a task")
	}
}
