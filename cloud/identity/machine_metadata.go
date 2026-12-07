package identity

import (
	"context"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func (s *postgresStore) RenameMachine(ctx context.Context, id c.MachineID, name string) error {
	name = strings.TrimSpace(name)
	if name == "" {
		return c.Errorf(c.CodeInvalidArgument, "machine name required")
	}
	tag, err := s.pool.Exec(ctx, "UPDATE machines SET name = $2 WHERE id = $1", string(id), name)
	if err != nil {
		return c.Errorf(c.CodeInternal, "rename machine failed")
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "machine %s", id)
	}
	return nil
}

func (s *postgresStore) UpdateMachineMetadata(ctx context.Context, id c.MachineID, capabilities, tools []string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE machines
		SET capabilities = COALESCE($2, capabilities), tools = COALESCE($3, tools)
		WHERE id = $1`, string(id), capabilities, tools)
	if err != nil {
		return c.Errorf(c.CodeInternal, "update machine metadata failed")
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "machine %s", id)
	}
	return nil
}
