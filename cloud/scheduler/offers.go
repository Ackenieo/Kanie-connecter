package scheduler

import (
	"context"
	"slices"

	c "github.com/machine-mesh/mesh/contracts"
)

// Offers lists queued tasks machine m is eligible for, pinned tasks first,
// then FIFO by created_at.
func (s *pgStore) Offers(ctx context.Context, m c.MachineID) ([]c.Task, error) {
	mach, err := s.dir.Machine(ctx, m)
	if err != nil {
		return nil, toContractErr(err)
	}
	if mach.Revoked {
		return nil, c.Errorf(c.CodeDenied, "machine %s is revoked", m)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT `+taskColumns+`
		FROM tasks
		WHERE state = 'queued'
		  AND (target_machine IS NULL OR target_machine = $1)
		ORDER BY (target_machine = $1) DESC NULLS LAST, created_at ASC, id ASC`,
		string(m),
	)
	if err != nil {
		return nil, toContractErr(err)
	}

	var candidates []c.Task
	for rows.Next() {
		t, err := scanTask(rows)
		if err != nil {
			rows.Close()
			return nil, toContractErr(err)
		}
		candidates = append(candidates, t)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, toContractErr(err)
	}
	rows.Close()

	// Resolve creators outside the DB cursor to avoid holding a connection open.
	users := make(map[c.UserID]c.User)
	var pinned, open []c.Task
	for _, t := range candidates {
		u, ok := users[t.CreatedBy]
		if !ok {
			var uErr error
			u, uErr = s.dir.User(ctx, t.CreatedBy)
			if uErr != nil {
				continue
			}
			users[t.CreatedBy] = u
		}
		if !isEligible(t, u, mach) {
			continue
		}
		if t.TargetMachine == m {
			pinned = append(pinned, t)
		} else {
			open = append(open, t)
		}
	}
	return append(pinned, open...), nil
}

func isEligible(t c.Task, creator c.User, m c.Machine) bool {
	if t.TargetMachine != "" && t.TargetMachine != m.ID {
		return false
	}
	for _, reqCap := range t.RequiredCaps {
		if !slices.Contains(m.Capabilities, reqCap) {
			return false
		}
	}
	if t.Client != "" && !c.MachineSupportsClient(m, t.Client) {
		return false
	}
	return c.CanDispatch(creator, m)
}
