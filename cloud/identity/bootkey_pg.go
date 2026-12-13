package identity

import (
	"context"
	"errors"
	"time"

	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/jackc/pgx/v5"
)

func (s *postgresStore) WasMachineConnected(ctx context.Context, id c.MachineID) (bool, error) {
	var seen bool
	err := s.pool.QueryRow(ctx,
		`SELECT last_connected_at IS NOT NULL
		 FROM machines
		 WHERE id = $1 AND revoked = FALSE`,
		string(id),
	).Scan(&seen)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, c.Errorf(c.CodeInternal, "query machine connection status failed")
	}
	return seen, nil
}

func (s *postgresStore) MarkMachineConnected(ctx context.Context, id c.MachineID, at time.Time) error {
	if at.IsZero() {
		at = s.clock.Now()
	}
	tag, err := s.pool.Exec(ctx,
		`UPDATE machines SET last_connected_at = $2 WHERE id = $1 AND revoked = FALSE`,
		string(id), at,
	)
	if err != nil {
		return c.Errorf(c.CodeInternal, "update machine last_connected_at failed")
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "machine %s", id)
	}
	return nil
}

func (s *postgresStore) RecordIMChat(ctx context.Context, who c.IMIdentity, chat c.IMChat) error {
	if who.Platform == "" || who.UserID == "" || chat.ChatID == "" {
		return nil
	}
	_, err := s.pool.Exec(ctx,
		`UPDATE im_bindings SET chat_id = $3 WHERE platform = $1 AND im_user_id = $2`,
		who.Platform, who.UserID, chat.ChatID,
	)
	if err != nil {
		return c.Errorf(c.CodeInternal, "record IM chat failed")
	}
	return nil
}

func (s *postgresStore) CanReceiveBootKey(ctx context.Context, uid c.UserID) (bool, error) {
	var allowed bool
	err := s.pool.QueryRow(ctx,
		`SELECT (
			u.disabled = FALSE
			AND (
				u.boot_key_policy = 'allow'
				OR (
					u.boot_key_policy = 'auto'
					AND EXISTS (
						SELECT 1 FROM machines m
						WHERE m.owner_id = u.id
						  AND m.revoked = FALSE
						  AND m.last_connected_at IS NOT NULL
					)
				)
			)
		)
		FROM users u
		WHERE u.id = $1`,
		string(uid),
	).Scan(&allowed)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, c.Errorf(c.CodeNotFound, "user %s", uid)
	}
	if err != nil {
		return false, c.Errorf(c.CodeInternal, "check boot key eligibility failed")
	}
	return allowed, nil
}

func (s *postgresStore) SetUserBootKeyPolicy(ctx context.Context, uid c.UserID, policy c.BootKeyPolicy) error {
	if !c.ValidBootKeyPolicy(policy) {
		return c.Errorf(c.CodeInvalidArgument, "invalid boot key policy %q", policy)
	}
	tag, err := s.pool.Exec(ctx,
		`UPDATE users SET boot_key_policy = $2 WHERE id = $1`,
		string(uid), string(policy),
	)
	if err != nil {
		return c.Errorf(c.CodeInternal, "update boot key policy failed")
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "user %s", uid)
	}
	return nil
}

func (s *postgresStore) ListBootKeyRecipients(ctx context.Context) ([]c.BootKeyRecipient, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT u.id, u.name, u.role, u.disabled, u.boot_key_policy,
		        EXISTS (SELECT 1 FROM im_bindings b WHERE b.user_id = u.id) AS im_bound,
		        EXISTS (
		            SELECT 1 FROM machines m
		            WHERE m.owner_id = u.id
		              AND m.revoked = FALSE
		              AND m.last_connected_at IS NOT NULL
		        ) AS has_connected
		 FROM users u
		 ORDER BY u.created_at ASC, u.id ASC`,
	)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "list boot key recipients failed")
	}
	defer rows.Close()

	var out []c.BootKeyRecipient
	for rows.Next() {
		var r c.BootKeyRecipient
		var policyStr string
		if err := rows.Scan(&r.UserID, &r.Name, &r.Role, &r.Disabled, &policyStr, &r.IMBound, &r.HasConnectedMachine); err != nil {
			return nil, c.Errorf(c.CodeInternal, "scan boot key recipient failed")
		}
		r.Policy = c.BootKeyPolicy(policyStr)
		if !c.ValidBootKeyPolicy(r.Policy) {
			r.Policy = c.BootKeyPolicyAuto
		}
		r.Eligible = !r.Disabled && r.IMBound &&
			(r.Policy == c.BootKeyPolicyAllow || (r.Policy == c.BootKeyPolicyAuto && r.HasConnectedMachine))
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, c.Errorf(c.CodeInternal, "iterate boot key recipients failed")
	}
	return out, nil
}

func (s *postgresStore) EligibleBootKeyIMChats(ctx context.Context) ([]c.IMChat, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT DISTINCT b.platform,
		        CASE WHEN b.chat_id <> '' THEN b.chat_id ELSE b.im_user_id END
		 FROM im_bindings b
		 JOIN users u ON u.id = b.user_id
		 WHERE u.disabled = FALSE
		   AND (
		       u.boot_key_policy = 'allow'
		       OR (
		           u.boot_key_policy = 'auto'
		           AND EXISTS (
		               SELECT 1 FROM machines m
		               WHERE m.owner_id = u.id
		                 AND m.revoked = FALSE
		                 AND m.last_connected_at IS NOT NULL
		           )
		       )
		   )`,
	)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "list eligible boot key IM chats failed")
	}
	defer rows.Close()

	var out []c.IMChat
	for rows.Next() {
		var chat c.IMChat
		if err := rows.Scan(&chat.Platform, &chat.ChatID); err != nil {
			return nil, c.Errorf(c.CodeInternal, "scan eligible boot key IM chat failed")
		}
		if chat.ChatID != "" {
			out = append(out, chat)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, c.Errorf(c.CodeInternal, "iterate eligible boot key IM chats failed")
	}
	return out, nil
}
