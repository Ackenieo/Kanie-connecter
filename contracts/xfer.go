package contracts

import (
	"context"
	"time"
)

const (
	MaxTransferBytes           int64 = 512 << 20
	DefaultXferQuotaBytes      int64 = 4 << 30
	DefaultXferTTL                   = 24 * time.Hour
	DefaultXferGrantTTL              = 15 * time.Minute
	DefaultXferMaxConcurrent         = 3
	DefaultXferRateBytesPerSec int64 = 8 << 20
	MaxTelegramDocumentBytes   int64 = 50 << 20

	HeaderXferOffset   = "X-Mesh-Offset"
	HeaderXferReceived = "X-Mesh-Received-Bytes"
	HeaderXferFinal    = "X-Mesh-Final"
	HeaderXferSHA256   = "X-Mesh-SHA256"
	HeaderXferState    = "X-Mesh-State"
	HeaderXferGrant    = "X-Mesh-Xfer-Grant"
)

// TransferState describes the lifecycle of a cloud-staged file transfer.
type TransferState string

const (
	XferPending   TransferState = "pending"
	XferUploading TransferState = "uploading"
	XferReady     TransferState = "ready"
	XferDelivered TransferState = "delivered"
	XferExpired   TransferState = "expired"
	XferFailed    TransferState = "failed"
)

// TransferRecord is the durable metadata for one staged file transfer.
// Grant secrets are never persisted; only SHA-256 hashes live in storage.
type TransferRecord struct {
	ID          TransferID    `json:"id"`
	SHA256      string        `json:"sha256,omitempty"`
	Size        int64         `json:"size"`
	Received    int64         `json:"received"`
	FileName    string        `json:"file_name"`
	FromMachine MachineID     `json:"from_machine,omitempty"`
	ToMachine   MachineID     `json:"to_machine,omitempty"`
	CreatedBy   UserID        `json:"created_by,omitempty"`
	DstPath     string        `json:"dst_path,omitempty"`
	State       TransferState `json:"state"`
	CreatedAt   time.Time     `json:"created_at"`
	ExpiresAt   time.Time     `json:"expires_at"`
}

// CreateTransferRequest registers a file transfer slot in cloud storage.
type CreateTransferRequest struct {
	FileName    string    `json:"file_name"`
	Size        int64     `json:"size,omitempty"`
	FromMachine MachineID `json:"from_machine,omitempty"`
	ToMachine   MachineID `json:"to_machine,omitempty"`
	CreatedBy   UserID    `json:"created_by,omitempty"`
	DstPath     string    `json:"dst_path,omitempty"`
}

// CreateTransferResponse returns transfer metadata and single-purpose grants.
type CreateTransferResponse struct {
	Transfer      TransferRecord `json:"transfer"`
	UploadGrant   string         `json:"upload_grant"`
	DownloadGrant string         `json:"download_grant"`
}

// ListTransfersResponse returns transfers visible to the caller.
type ListTransfersResponse struct {
	Transfers []TransferRecord `json:"transfers"`
}

// TransferDeliverRequest asks the cloud to instruct ToMachine to pull a ready transfer.
type TransferDeliverRequest struct {
	Machine MachineID `json:"machine,omitempty"`
	DstPath string    `json:"dst_path,omitempty"`
	Grant   string    `json:"grant,omitempty"`
}

// TransferFetchRequest asks the cloud to instruct FromMachine to upload a source file.
type TransferFetchRequest struct {
	Machine MachineID `json:"machine,omitempty"`
	SrcPath string    `json:"src_path"`
	Grant   string    `json:"grant,omitempty"`
}

// TransferService manages cloud-staged file transfer metadata and grants.
type TransferService interface {
	Create(ctx context.Context, req CreateTransferRequest) (CreateTransferResponse, error)
	Get(ctx context.Context, id TransferID) (TransferRecord, error)
	List(ctx context.Context, user UserID, machine MachineID) ([]TransferRecord, error)
	VerifyGrant(ctx context.Context, id TransferID, direction string, rawGrant string) (TransferRecord, error)
	MarkDelivered(ctx context.Context, id TransferID) error
	Sweep(ctx context.Context) (int, error)
}
