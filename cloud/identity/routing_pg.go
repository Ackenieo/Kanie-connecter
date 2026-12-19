package identity

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	c "github.com/machine-mesh/mesh/contracts"
)

var _ c.RoutingStore = (*postgresStore)(nil)

func marshalClientCatalog(in []c.ClientCapability) ([]byte, error) {
	bounded := c.BoundClientCatalog(in)
	if len(bounded) == 0 {
		return []byte("[]"), nil
	}
	b, err := json.Marshal(bounded)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "encode client catalog")
	}
	return b, nil
}

func unmarshalClientCatalog(raw []byte) []c.ClientCapability {
	if len(raw) == 0 {
		return nil
	}
	var out []c.ClientCapability
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil
	}
	return c.BoundClientCatalog(out)
}

func (s *postgresStore) GetUserRouting(ctx context.Context, user c.UserID) (c.UserRouting, error) {
	if user == "" {
		return c.UserRouting{}, c.Errorf(c.CodeInvalidArgument, "user id required")
	}
	var (
		r         c.UserRouting
		machineID *string
		updatedAt *time.Time
	)
	err := s.pool.QueryRow(ctx,
		`SELECT u.id, r.machine_id, COALESCE(r.client, ''), COALESCE(r.model, ''), COALESCE(r.effort, ''), COALESCE(r.default_workflow, ''), r.updated_at
		 FROM users u
		 LEFT JOIN user_im_routing r ON r.user_id = u.id
		 WHERE u.id = $1`,
		string(user),
	).Scan(&r.UserID, &machineID, &r.Client, &r.Model, &r.Effort, &r.DefaultWorkflow, &updatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return c.UserRouting{}, c.Errorf(c.CodeNotFound, "user %s", user)
	}
	if err != nil {
		return c.UserRouting{}, c.Errorf(c.CodeInternal, "query user routing failed")
	}
	if machineID != nil {
		r.MachineID = c.MachineID(*machineID)
	}
	if updatedAt != nil {
		r.UpdatedAt = updatedAt.UTC()
	}
	return r, nil
}

func (s *postgresStore) SetUserRouting(ctx context.Context, r c.UserRouting) error {
	if r.UserID == "" {
		return c.Errorf(c.CodeInvalidArgument, "user id required")
	}
	var machineID *string
	if r.MachineID != "" {
		ms := string(r.MachineID)
		machineID = &ms
	}
	now := r.UpdatedAt
	if now.IsZero() {
		now = s.clock.Now()
	}
	_, err := s.pool.Exec(ctx,
		`INSERT INTO user_im_routing (user_id, machine_id, client, model, effort, default_workflow, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7)
		 ON CONFLICT (user_id) DO UPDATE
		 SET machine_id       = EXCLUDED.machine_id,
		     client           = EXCLUDED.client,
		     model            = EXCLUDED.model,
		     effort           = EXCLUDED.effort,
		     default_workflow = EXCLUDED.default_workflow,
		     updated_at       = EXCLUDED.updated_at`,
		string(r.UserID), machineID, r.Client, r.Model, r.Effort, r.DefaultWorkflow, now.UTC(),
	)
	if err != nil {
		if isForeignKeyViolation(err) {
			return c.Errorf(c.CodeNotFound, "user or machine not found")
		}
		return c.Errorf(c.CodeInternal, "save user routing failed")
	}
	return nil
}
