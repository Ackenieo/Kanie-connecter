package provider

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestConsoleSessionInteractiveAndClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sess, err := OpenConsole(ctx, ConsoleSpec{Cwd: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenConsole: %v", err)
	}
	defer sess.Close()

	readUntil := func(needle string) string {
		t.Helper()
		var b strings.Builder
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			chunk, eof, rErr := sess.Read(ctx, 4096, 200*time.Millisecond)
			if rErr != nil {
				t.Fatalf("Read: %v", rErr)
			}
			b.Write(chunk)
			if strings.Contains(b.String(), needle) {
				return b.String()
			}
			if eof {
				break
			}
		}
		t.Fatalf("timed out waiting for %q in %q", needle, b.String())
		return ""
	}

	if _, err := sess.Write([]byte("echo step-one\n")); err != nil {
		t.Fatalf("Write step-one: %v", err)
	}
	readUntil("step-one")

	if _, err := sess.Write([]byte("echo step-two\n")); err != nil {
		t.Fatalf("Write step-two: %v", err)
	}
	readUntil("step-two")

	if err := sess.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := sess.Write([]byte("echo after-close\n")); err == nil {
		t.Fatal("expected Write after Close to fail")
	}
}

func TestConsoleSessionExitSetsEOF(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sess, err := OpenConsole(ctx, ConsoleSpec{Cwd: t.TempDir()})
	if err != nil {
		t.Fatalf("OpenConsole: %v", err)
	}
	defer sess.Close()

	if _, err := sess.Write([]byte("exit 0\n")); err != nil {
		t.Fatalf("Write exit: %v", err)
	}

	var eofSeen bool
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		_, eof, err := sess.Read(ctx, 4096, 100*time.Millisecond)
		if err != nil {
			t.Fatalf("Read: %v", err)
		}
		if eof {
			eofSeen = true
			break
		}
	}
	if !eofSeen {
		t.Fatal("expected EOF after exit 0")
	}
	exited, code := sess.Status()
	if !exited || code != 0 {
		t.Fatalf("unexpected status: exited=%v code=%d", exited, code)
	}
}
