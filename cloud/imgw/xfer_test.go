package imgw_test

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"

	"github.com/Ackenieo/ssrconnecter/cloud/imgw"
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

type xferTestIM struct {
	*testIM
	files map[string][]byte
}

func (x *xferTestIM) DownloadDocument(_ context.Context, fileID string) (io.ReadCloser, error) {
	data, ok := x.files[fileID]
	if !ok {
		return nil, c.Errorf(c.CodeNotFound, "file %s not found", fileID)
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func TestGatewayDocumentStageAndPush(t *testing.T) {
	clk := fakes.NewClock()
	dir := fakes.NewDirectory()
	tasks := fakes.NewTasks(clk, dir)
	audit := newTestAudit(clk)
	grants := fakes.NewGrantStore(clk)
	im := &xferTestIM{
		testIM: newTestIM(),
		files: map[string][]byte{
			"tg-file-1": []byte("hello from telegram"),
		},
	}

	var stagedBody []byte
	var delivered struct {
		userID     c.UserID
		xferID     c.TransferID
		machineRef string
		dstPath    string
		grant      string
	}
	wantXferID := c.TransferID("xfr_01test00000000000000000001")

	gw := imgw.NewGateway(imgw.Config{DefaultProject: "prj_01"}, imgw.Deps{
		IM:     im,
		Dir:    dir,
		Tasks:  tasks,
		Audit:  audit,
		Clock:  clk,
		Grants: grants,
		OnDocumentStaged: func(_ context.Context, _ c.User, doc c.IMDocument, r io.Reader) (c.CreateTransferResponse, error) {
			b, err := io.ReadAll(r)
			if err != nil {
				return c.CreateTransferResponse{}, err
			}
			stagedBody = b
			return c.CreateTransferResponse{
				Transfer: c.TransferRecord{
					ID:       wantXferID,
					FileName: doc.FileName,
					Size:     int64(len(b)),
				},
				DownloadGrant: "grant-secret",
			}, nil
		},
		OnXferDeliver: func(_ context.Context, user c.User, xferID c.TransferID, machineRef, dstPath, grant string) error {
			delivered.userID = user.ID
			delivered.xferID = xferID
			delivered.machineRef = machineRef
			delivered.dstPath = dstPath
			delivered.grant = grant
			return nil
		},
	})

	env := &testEnv{clk: clk, dir: dir, tasks: tasks, audit: audit, grants: grants, im: im.testIM, gw: gw}
	ctx := startGateway(t, gw)

	user, err := dir.CreateUser(ctx, "alice", c.RoleMember)
	if err != nil {
		t.Fatal(err)
	}
	who := c.IMIdentity{Platform: "telegram", UserID: "tg-alice"}
	chat := c.IMChat{Platform: "telegram", ChatID: "chat-alice"}
	bindThroughGateway(t, ctx, env, user, who, chat)

	// Unbound user cannot stage files.
	im.SimulateInbound(ctx, c.IMInbound{
		From: c.IMIdentity{Platform: "telegram", UserID: "tg-stranger"},
		Chat: c.IMChat{Platform: "telegram", ChatID: "chat-stranger"},
		Document: &c.IMDocument{
			FileID:   "tg-file-1",
			FileName: "hello.txt",
			Size:     19,
		},
	})
	if msg := awaitSent(t, im.sent); !strings.Contains(msg.Text, "auth required") {
		t.Fatalf("expected auth required for unbound user, got %q", msg.Text)
	}
	if len(stagedBody) != 0 {
		t.Fatalf("unbound user should not trigger OnDocumentStaged")
	}

	// Bound user uploads a document -> staged via callback.
	im.SimulateInbound(ctx, c.IMInbound{
		From: who,
		Chat: chat,
		Document: &c.IMDocument{
			FileID:   "tg-file-1",
			FileName: "hello.txt",
			Size:     19,
		},
	})
	stageReply := awaitSent(t, im.sent)
	if !strings.Contains(stageReply.Text, "Staged hello.txt") || !strings.Contains(stageReply.Text, string(wantXferID)) {
		t.Fatalf("unexpected stage reply: %q", stageReply.Text)
	}
	if string(stagedBody) != "hello from telegram" {
		t.Fatalf("staged body = %q, want %q", stagedBody, "hello from telegram")
	}

	// Bound user pushes staged transfer to target machine.
	im.SimulateInbound(ctx, c.IMInbound{
		From:    who,
		Chat:    chat,
		Command: "push",
		Args:    "pc-alpha out/hello.txt",
	})
	pushReply := awaitSent(t, im.sent)
	if !strings.Contains(pushReply.Text, "Delivered hello.txt") || !strings.Contains(pushReply.Text, "pc-alpha:out/hello.txt") {
		t.Fatalf("unexpected push reply: %q", pushReply.Text)
	}
	if delivered.userID != user.ID || delivered.xferID != wantXferID || delivered.machineRef != "pc-alpha" || delivered.dstPath != "out/hello.txt" || delivered.grant != "grant-secret" {
		t.Fatalf("unexpected OnXferDeliver payload: %+v", delivered)
	}
}
