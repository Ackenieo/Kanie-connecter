package contracts

import (
	"context"
	"io"
)

// IMIdentity is a platform-scoped user identity (e.g. Telegram user id).
type IMIdentity struct {
	Platform string `json:"platform"` // "telegram"
	UserID   string `json:"user_id"`
}

// IMChat is where a message goes.
type IMChat struct {
	Platform string `json:"platform"`
	ChatID   string `json:"chat_id"`
}

// IMMessageRef identifies a sent message so it can be edited (progress
// updates edit one message instead of spamming: Telegram allows ~20 msg/min
// per group).
type IMMessageRef struct {
	Chat      IMChat `json:"chat"`
	MessageID string `json:"message_id"`
}

// IMDocument describes an inbound file attachment received via IM.
type IMDocument struct {
	FileID   string `json:"file_id"`
	FileName string `json:"file_name,omitempty"`
	Size     int64  `json:"size,omitempty"`
}

// IMInbound is either a command, a document upload, or a button press.
type IMInbound struct {
	From IMIdentity `json:"from"`
	Chat IMChat     `json:"chat"`
	// Command: name without slash ("task", "status", "cancel", "bind", ...)
	Command  string      `json:"command,omitempty"`
	Args     string      `json:"args,omitempty"`
	Document *IMDocument `json:"document,omitempty"`
	// Button press on a confirmation prompt.
	Confirm  ConfirmID `json:"confirm,omitempty"`
	Approved bool      `json:"approved,omitempty"`
}

type ConfirmPrompt struct {
	Confirm ConfirmID `json:"confirm"`
	Chat    IMChat    `json:"chat"`
	Text    string    `json:"text"`
}

// IM is the platform adapter. Telegram is the v1 implementation; swapping
// platforms means writing another IM, nothing else.
type IM interface {
	// Run receives inbound events until ctx is done (Telegram: long polling).
	Run(ctx context.Context, handle func(context.Context, IMInbound)) error
	Send(ctx context.Context, chat IMChat, text string) (IMMessageRef, error)
	Edit(ctx context.Context, ref IMMessageRef, text string) error
	AskConfirm(ctx context.Context, p ConfirmPrompt) (IMMessageRef, error)
}

// IMDocumentSender is an optional IM extension for sending binary/text file
// attachments (such as the ephemeral server startup key file).
type IMDocumentSender interface {
	SendDocument(ctx context.Context, chat IMChat, filename string, data []byte, caption string) (IMMessageRef, error)
}

// IMDocumentDownloader is an optional IM extension for streaming inbound user
// file attachments from the IM platform.
type IMDocumentDownloader interface {
	DownloadDocument(ctx context.Context, fileID string) (io.ReadCloser, error)
}
