package xfer

import (
	"context"
	"crypto/subtle"
	"errors"
	"path/filepath"
	"sort"
	"sync"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type deletedTransfer struct {
	id     c.TransferID
	sha256 string
}

type metadataStore interface {
	create(ctx context.Context, req c.CreateTransferRequest, upHash, dlHash []byte, grantExp, exp time.Time) (c.TransferRecord, error)
	get(ctx context.Context, id c.TransferID) (c.TransferRecord, error)
	list(ctx context.Context, user c.UserID, machine c.MachineID) ([]c.TransferRecord, error)
	verifyGrant(ctx context.Context, id c.TransferID, direction string, grantHash []byte, now time.Time) (c.TransferRecord, error)
	setUploading(ctx context.Context, id c.TransferID, received int64) error
	markReady(ctx context.Context, id c.TransferID, sha256Hex string, size int64) (c.TransferRecord, error)
	markDelivered(ctx context.Context, id c.TransferID) error
	deleteExpired(ctx context.Context, now time.Time) ([]deletedTransfer, error)
	oldestReady(ctx context.Context) (deletedTransfer, bool, error)
	blobRefCount(ctx context.Context, sha256Hex string) (int, error)
}

type memEntry struct {
	rec         c.TransferRecord
	upHash      []byte
	dlHash      []byte
	grantExpiry time.Time
}

type memStore struct {
	clock   c.Clock
	mu      sync.Mutex
	entries map[c.TransferID]*memEntry
}

func newMemStore(clock c.Clock) *memStore {
	return &memStore{clock: clock, entries: make(map[c.TransferID]*memEntry)}
}

func (m *memStore) create(_ context.Context, req c.CreateTransferRequest, upHash, dlHash []byte, grantExp, exp time.Time) (c.TransferRecord, error) {
	now := m.clock.Now()
	id := c.NewTransferID()
	name := filepath.Base(req.FileName)
	if name == "" || name == "." || name == string(filepath.Separator) {
		name = string(id) + ".bin"
	}
	rec := c.TransferRecord{
		ID:          id,
		Size:        req.Size,
		FileName:    name,
		FromMachine: req.FromMachine,
		ToMachine:   req.ToMachine,
		CreatedBy:   req.CreatedBy,
		DstPath:     req.DstPath,
		State:       c.XferPending,
		CreatedAt:   now,
		ExpiresAt:   exp,
	}
	m.mu.Lock()
	m.entries[id] = &memEntry{
		rec:         rec,
		upHash:      append([]byte(nil), upHash...),
		dlHash:      append([]byte(nil), dlHash...),
		grantExpiry: grantExp,
	}
	m.mu.Unlock()
	return rec, nil
}

func (m *memStore) get(_ context.Context, id c.TransferID) (c.TransferRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return c.TransferRecord{}, c.Errorf(c.CodeNotFound, "transfer %s", id)
	}
	return e.rec, nil
}

func (m *memStore) list(_ context.Context, user c.UserID, machine c.MachineID) ([]c.TransferRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []c.TransferRecord
	for _, e := range m.entries {
		if user != "" && e.rec.CreatedBy != user {
			continue
		}
		if machine != "" && e.rec.FromMachine != machine && e.rec.ToMachine != machine {
			continue
		}
		out = append(out, e.rec)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.After(out[j].CreatedAt)
	})
	return out, nil
}

func (m *memStore) verifyGrant(_ context.Context, id c.TransferID, direction string, grantHash []byte, now time.Time) (c.TransferRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return c.TransferRecord{}, c.Errorf(c.CodeNotFound, "transfer %s", id)
	}
	if !e.rec.ExpiresAt.After(now) || !e.grantExpiry.After(now) {
		return c.TransferRecord{}, c.Errorf(c.CodeUnauthenticated, "transfer grant expired")
	}
	switch direction {
	case "upload":
		if subtle.ConstantTimeCompare(e.upHash, grantHash) != 1 {
			return c.TransferRecord{}, c.Errorf(c.CodeUnauthenticated, "invalid upload grant")
		}
		if e.rec.State != c.XferPending && e.rec.State != c.XferUploading {
			return c.TransferRecord{}, c.Errorf(c.CodeConflict, "transfer state %s does not accept upload", e.rec.State)
		}
	case "download":
		if subtle.ConstantTimeCompare(e.dlHash, grantHash) != 1 {
			return c.TransferRecord{}, c.Errorf(c.CodeUnauthenticated, "invalid download grant")
		}
		if e.rec.State != c.XferReady && e.rec.State != c.XferDelivered {
			return c.TransferRecord{}, c.Errorf(c.CodeConflict, "transfer state %s is not ready for download", e.rec.State)
		}
	default:
		return c.TransferRecord{}, c.Errorf(c.CodeInvalidArgument, "unknown direction %q", direction)
	}
	return e.rec, nil
}

func (m *memStore) setUploading(_ context.Context, id c.TransferID, received int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return c.Errorf(c.CodeNotFound, "transfer %s", id)
	}
	e.rec.State = c.XferUploading
	e.rec.Received = received
	return nil
}

func (m *memStore) markReady(_ context.Context, id c.TransferID, sha256Hex string, size int64) (c.TransferRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return c.TransferRecord{}, c.Errorf(c.CodeNotFound, "transfer %s", id)
	}
	e.rec.State = c.XferReady
	e.rec.SHA256 = sha256Hex
	e.rec.Size = size
	e.rec.Received = size
	return e.rec, nil
}

func (m *memStore) markDelivered(_ context.Context, id c.TransferID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[id]
	if !ok {
		return c.Errorf(c.CodeNotFound, "transfer %s", id)
	}
	e.rec.State = c.XferDelivered
	return nil
}

func (m *memStore) deleteExpired(_ context.Context, now time.Time) ([]deletedTransfer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []deletedTransfer
	for id, e := range m.entries {
		if !e.rec.ExpiresAt.After(now) {
			out = append(out, deletedTransfer{id: id, sha256: e.rec.SHA256})
			delete(m.entries, id)
		}
	}
	return out, nil
}

func (m *memStore) oldestReady(_ context.Context) (deletedTransfer, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var (
		bestID c.TransferID
		best   *memEntry
	)
	for id, e := range m.entries {
		if e.rec.SHA256 == "" {
			continue
		}
		if best == nil || e.rec.CreatedAt.Before(best.rec.CreatedAt) {
			best = e
			bestID = id
		}
	}
	if best == nil {
		return deletedTransfer{}, false, nil
	}
	out := deletedTransfer{id: bestID, sha256: best.rec.SHA256}
	delete(m.entries, bestID)
	return out, true, nil
}

func (m *memStore) blobRefCount(_ context.Context, sha256Hex string) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, e := range m.entries {
		if e.rec.SHA256 == sha256Hex {
			n++
		}
	}
	return n, nil
}

type pgStore struct {
	pool  *pgxpool.Pool
	clock c.Clock
}

func newPGStore(pool *pgxpool.Pool, clock c.Clock) *pgStore {
	return &pgStore{pool: pool, clock: clock}
}

const xferCols = `id, sha256, size, received, file_name, from_machine, to_machine, created_by, dst_path, state, created_at, expires_at`

func scanXfer(row pgx.Row) (c.TransferRecord, error) {
	var r c.TransferRecord
	err := row.Scan(
		&r.ID, &r.SHA256, &r.Size, &r.Received, &r.FileName,
		&r.FromMachine, &r.ToMachine, &r.CreatedBy, &r.DstPath,
		&r.State, &r.CreatedAt, &r.ExpiresAt,
	)
	return r, err
}

func (p *pgStore) create(ctx context.Context, req c.CreateTransferRequest, upHash, dlHash []byte, grantExp, exp time.Time) (c.TransferRecord, error) {
	now := p.clock.Now()
	id := c.NewTransferID()
	name := filepath.Base(req.FileName)
	if name == "" || name == "." || name == string(filepath.Separator) {
		name = string(id) + ".bin"
	}
	_, err := p.pool.Exec(ctx,
		`INSERT INTO transfers (id, sha256, size, received, file_name, from_machine, to_machine, created_by, dst_path, upload_grant_hash, download_grant_hash, grant_expires_at, state, created_at, expires_at)
		 VALUES ($1, '', $2, 0, $3, $4, $5, $6, $7, $8, $9, $10, 'pending', $11, $12)`,
		string(id), req.Size, name, string(req.FromMachine), string(req.ToMachine), string(req.CreatedBy), req.DstPath,
		upHash, dlHash, grantExp, now, exp,
	)
	if err != nil {
		return c.TransferRecord{}, c.Errorf(c.CodeInternal, "insert transfer failed")
	}
	return c.TransferRecord{
		ID:          id,
		Size:        req.Size,
		FileName:    name,
		FromMachine: req.FromMachine,
		ToMachine:   req.ToMachine,
		CreatedBy:   req.CreatedBy,
		DstPath:     req.DstPath,
		State:       c.XferPending,
		CreatedAt:   now,
		ExpiresAt:   exp,
	}, nil
}

func (p *pgStore) get(ctx context.Context, id c.TransferID) (c.TransferRecord, error) {
	rec, err := scanXfer(p.pool.QueryRow(ctx, `SELECT `+xferCols+` FROM transfers WHERE id = $1`, string(id)))
	if errors.Is(err, pgx.ErrNoRows) {
		return c.TransferRecord{}, c.Errorf(c.CodeNotFound, "transfer %s", id)
	}
	if err != nil {
		return c.TransferRecord{}, c.Errorf(c.CodeInternal, "get transfer failed")
	}
	return rec, nil
}

func (p *pgStore) list(ctx context.Context, user c.UserID, machine c.MachineID) ([]c.TransferRecord, error) {
	rows, err := p.pool.Query(ctx,
		`SELECT `+xferCols+` FROM transfers
		 WHERE ($1 = '' OR created_by = $1)
		   AND ($2 = '' OR from_machine = $2 OR to_machine = $2)
		 ORDER BY created_at DESC LIMIT 100`,
		string(user), string(machine),
	)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "list transfers failed")
	}
	defer rows.Close()

	var out []c.TransferRecord
	for rows.Next() {
		r, sErr := scanXfer(rows)
		if sErr != nil {
			return nil, c.Errorf(c.CodeInternal, "scan transfer failed")
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, c.Errorf(c.CodeInternal, "iterate transfers failed")
	}
	return out, nil
}

func (p *pgStore) verifyGrant(ctx context.Context, id c.TransferID, direction string, grantHash []byte, now time.Time) (c.TransferRecord, error) {
	var (
		rec      c.TransferRecord
		upHash   []byte
		dlHash   []byte
		grantExp time.Time
	)
	err := p.pool.QueryRow(ctx,
		`SELECT `+xferCols+`, upload_grant_hash, download_grant_hash, grant_expires_at
		 FROM transfers WHERE id = $1`,
		string(id),
	).Scan(
		&rec.ID, &rec.SHA256, &rec.Size, &rec.Received, &rec.FileName,
		&rec.FromMachine, &rec.ToMachine, &rec.CreatedBy, &rec.DstPath,
		&rec.State, &rec.CreatedAt, &rec.ExpiresAt,
		&upHash, &dlHash, &grantExp,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return c.TransferRecord{}, c.Errorf(c.CodeNotFound, "transfer %s", id)
	}
	if err != nil {
		return c.TransferRecord{}, c.Errorf(c.CodeInternal, "verify grant failed")
	}
	if !rec.ExpiresAt.After(now) || !grantExp.After(now) {
		return c.TransferRecord{}, c.Errorf(c.CodeUnauthenticated, "transfer grant expired")
	}
	switch direction {
	case "upload":
		if subtle.ConstantTimeCompare(upHash, grantHash) != 1 {
			return c.TransferRecord{}, c.Errorf(c.CodeUnauthenticated, "invalid upload grant")
		}
		if rec.State != c.XferPending && rec.State != c.XferUploading {
			return c.TransferRecord{}, c.Errorf(c.CodeConflict, "transfer state %s does not accept upload", rec.State)
		}
	case "download":
		if subtle.ConstantTimeCompare(dlHash, grantHash) != 1 {
			return c.TransferRecord{}, c.Errorf(c.CodeUnauthenticated, "invalid download grant")
		}
		if rec.State != c.XferReady && rec.State != c.XferDelivered {
			return c.TransferRecord{}, c.Errorf(c.CodeConflict, "transfer state %s is not ready for download", rec.State)
		}
	default:
		return c.TransferRecord{}, c.Errorf(c.CodeInvalidArgument, "unknown direction %q", direction)
	}
	return rec, nil
}

func (p *pgStore) setUploading(ctx context.Context, id c.TransferID, received int64) error {
	tag, err := p.pool.Exec(ctx,
		`UPDATE transfers SET state = 'uploading', received = $2 WHERE id = $1`,
		string(id), received,
	)
	if err != nil {
		return c.Errorf(c.CodeInternal, "update uploading state failed")
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "transfer %s", id)
	}
	return nil
}

func (p *pgStore) markReady(ctx context.Context, id c.TransferID, sha256Hex string, size int64) (c.TransferRecord, error) {
	rec, err := scanXfer(p.pool.QueryRow(ctx,
		`UPDATE transfers SET state = 'ready', sha256 = $2, size = $3, received = $3
		 WHERE id = $1 RETURNING `+xferCols,
		string(id), sha256Hex, size,
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return c.TransferRecord{}, c.Errorf(c.CodeNotFound, "transfer %s", id)
	}
	if err != nil {
		return c.TransferRecord{}, c.Errorf(c.CodeInternal, "mark transfer ready failed")
	}
	return rec, nil
}

func (p *pgStore) markDelivered(ctx context.Context, id c.TransferID) error {
	tag, err := p.pool.Exec(ctx, `UPDATE transfers SET state = 'delivered' WHERE id = $1`, string(id))
	if err != nil {
		return c.Errorf(c.CodeInternal, "mark transfer delivered failed")
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "transfer %s", id)
	}
	return nil
}

func (p *pgStore) deleteExpired(ctx context.Context, now time.Time) ([]deletedTransfer, error) {
	rows, err := p.pool.Query(ctx,
		`DELETE FROM transfers WHERE expires_at <= $1 RETURNING id, sha256`,
		now,
	)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "delete expired transfers failed")
	}
	defer rows.Close()
	var out []deletedTransfer
	for rows.Next() {
		var dt deletedTransfer
		if err := rows.Scan(&dt.id, &dt.sha256); err != nil {
			return nil, c.Errorf(c.CodeInternal, "scan expired transfer failed")
		}
		out = append(out, dt)
	}
	return out, rows.Err()
}

func (p *pgStore) oldestReady(ctx context.Context) (deletedTransfer, bool, error) {
	var dt deletedTransfer
	err := p.pool.QueryRow(ctx,
		`DELETE FROM transfers
		 WHERE id = (
		   SELECT id FROM transfers WHERE sha256 <> '' ORDER BY created_at ASC LIMIT 1
		 )
		 RETURNING id, sha256`,
	).Scan(&dt.id, &dt.sha256)
	if errors.Is(err, pgx.ErrNoRows) {
		return deletedTransfer{}, false, nil
	}
	if err != nil {
		return deletedTransfer{}, false, c.Errorf(c.CodeInternal, "evict oldest transfer failed")
	}
	return dt, true, nil
}

func (p *pgStore) blobRefCount(ctx context.Context, sha256Hex string) (int, error) {
	var n int
	if err := p.pool.QueryRow(ctx, `SELECT COUNT(*) FROM transfers WHERE sha256 = $1`, sha256Hex).Scan(&n); err != nil {
		return 0, c.Errorf(c.CodeInternal, "count blob refs failed")
	}
	return n, nil
}
