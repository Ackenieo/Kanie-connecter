package identity

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	c "github.com/machine-mesh/mesh/contracts"
)

type postgresStore struct {
	pool     *pgxpool.Pool
	clock    c.Clock
	onRevoke func(c.MachineID)
}

var (
	_ c.Directory                = (*postgresStore)(nil)
	_ c.DirectoryAdmin           = (*postgresStore)(nil)
	_ c.MachineConnectionTracker = (*postgresStore)(nil)
	_ c.IMChatStore              = (*postgresStore)(nil)
)

// NewPostgres returns a Postgres-backed Directory and DirectoryAdmin service.
// Bind codes and machine bearer tokens are stored solely as SHA-256 hashes.
func NewPostgres(pool *pgxpool.Pool, clock c.Clock, onRevoke func(c.MachineID)) Service {
	if clock == nil {
		clock = c.SystemClock{}
	}
	return &postgresStore{
		pool:     pool,
		clock:    clock,
		onRevoke: onRevoke,
	}
}

func sha256Sum(raw string) []byte {
	sum := sha256.Sum256([]byte(raw))
	return sum[:]
}

func randomHex(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", c.Errorf(c.CodeInternal, "generate random token")
	}
	return hex.EncodeToString(b), nil
}

func nonNilStrings(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	return slices.Clone(in)
}

func toStrings(in []c.UserID) []string {
	if len(in) == 0 {
		return []string{}
	}
	out := make([]string, len(in))
	for i, u := range in {
		out[i] = string(u)
	}
	return out
}

func toUserIDs(in []string) []c.UserID {
	if len(in) == 0 {
		return nil
	}
	out := make([]c.UserID, len(in))
	for i, s := range in {
		out[i] = c.UserID(s)
	}
	return out
}

func isForeignKeyViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23503"
}

func scanMachine(row pgx.Row) (c.Machine, error) {
	var (
		m           c.Machine
		dispatchers []string
		caps        []string
		tools       []string
	)
	err := row.Scan(
		&m.ID, &m.Name, &m.Owner, &m.Shared,
		&dispatchers, &caps, &tools, &m.Revoked,
	)
	if err != nil {
		return c.Machine{}, err
	}
	m.Dispatchers = toUserIDs(dispatchers)
	if len(caps) > 0 {
		m.Capabilities = caps
	}
	if len(tools) > 0 {
		m.Tools = tools
	}
	return m, nil
}

func (s *postgresStore) User(ctx context.Context, id c.UserID) (c.User, error) {
	var u c.User
	err := s.pool.QueryRow(ctx,
		`SELECT id, name, role, disabled FROM users WHERE id = $1`,
		string(id),
	).Scan(&u.ID, &u.Name, &u.Role, &u.Disabled)
	if errors.Is(err, pgx.ErrNoRows) {
		return c.User{}, c.Errorf(c.CodeNotFound, "user %s", id)
	}
	if err != nil {
		return c.User{}, c.Errorf(c.CodeInternal, "query user failed")
	}
	return u, nil
}

func (s *postgresStore) Machine(ctx context.Context, id c.MachineID) (c.Machine, error) {
	m, err := scanMachine(s.pool.QueryRow(ctx,
		`SELECT id, name, owner_id, shared, dispatchers, capabilities, tools, revoked
		 FROM machines WHERE id = $1`,
		string(id),
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return c.Machine{}, c.Errorf(c.CodeNotFound, "machine %s", id)
	}
	if err != nil {
		return c.Machine{}, c.Errorf(c.CodeInternal, "query machine failed")
	}
	return m, nil
}

func (s *postgresStore) Machines(ctx context.Context) ([]c.Machine, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT id, name, owner_id, shared, dispatchers, capabilities, tools, revoked
		 FROM machines ORDER BY created_at ASC, id ASC`,
	)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "list machines failed")
	}
	defer rows.Close()

	var out []c.Machine
	for rows.Next() {
		m, err := scanMachine(rows)
		if err != nil {
			return nil, c.Errorf(c.CodeInternal, "scan machine failed")
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, c.Errorf(c.CodeInternal, "iterate machines failed")
	}
	return out, nil
}

func (s *postgresStore) PeerRules(ctx context.Context) ([]c.PeerRule, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT from_machine, to_machine, tools
		 FROM peer_rules ORDER BY from_machine ASC, to_machine ASC`,
	)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "list peer rules failed")
	}
	defer rows.Close()

	var out []c.PeerRule
	for rows.Next() {
		var r c.PeerRule
		if err := rows.Scan(&r.From, &r.To, &r.Tools); err != nil {
			return nil, c.Errorf(c.CodeInternal, "scan peer rule failed")
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, c.Errorf(c.CodeInternal, "iterate peer rules failed")
	}
	return out, nil
}

func (s *postgresStore) ResolveIM(ctx context.Context, who c.IMIdentity) (c.User, error) {
	if who.Platform == "" || who.UserID == "" {
		return c.User{}, c.Errorf(c.CodeInvalidArgument, "platform and user_id required")
	}
	var u c.User
	err := s.pool.QueryRow(ctx,
		`SELECT u.id, u.name, u.role, u.disabled
		 FROM im_bindings b
		 JOIN users u ON u.id = b.user_id
		 WHERE b.platform = $1 AND b.im_user_id = $2`,
		who.Platform, who.UserID,
	).Scan(&u.ID, &u.Name, &u.Role, &u.Disabled)
	if errors.Is(err, pgx.ErrNoRows) {
		return c.User{}, c.Errorf(c.CodeUnauthenticated, "IM identity not bound; use /bind <code>")
	}
	if err != nil {
		return c.User{}, c.Errorf(c.CodeInternal, "resolve IM identity failed")
	}
	return u, nil
}

func (s *postgresStore) AuthenticateMachine(ctx context.Context, token string) (c.Machine, error) {
	if token == "" {
		return c.Machine{}, c.Errorf(c.CodeUnauthenticated, "invalid machine token")
	}
	m, err := scanMachine(s.pool.QueryRow(ctx,
		`SELECT id, name, owner_id, shared, dispatchers, capabilities, tools, revoked
		 FROM machines
		 WHERE token_hash = $1 AND revoked = FALSE`,
		sha256Sum(token),
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return c.Machine{}, c.Errorf(c.CodeUnauthenticated, "invalid machine token")
	}
	if err != nil {
		return c.Machine{}, c.Errorf(c.CodeInternal, "authenticate machine failed")
	}
	return m, nil
}

func (s *postgresStore) CreateUser(ctx context.Context, name string, role c.Role) (c.User, error) {
	if name == "" {
		return c.User{}, c.Errorf(c.CodeInvalidArgument, "name required")
	}
	switch role {
	case c.RoleAdmin, c.RoleMember, c.RoleViewer:
	default:
		return c.User{}, c.Errorf(c.CodeInvalidArgument, "bad role %q", role)
	}
	u := c.User{ID: c.NewUserID(), Name: name, Role: role}
	_, err := s.pool.Exec(ctx,
		`INSERT INTO users (id, name, role, disabled, created_at)
		 VALUES ($1, $2, $3, FALSE, $4)`,
		string(u.ID), u.Name, string(u.Role), s.clock.Now(),
	)
	if err != nil {
		return c.User{}, c.Errorf(c.CodeInternal, "create user failed")
	}
	return u, nil
}

func (s *postgresStore) CreateBindCode(ctx context.Context, user c.UserID) (string, error) {
	code, err := randomHex(6)
	if err != nil {
		return "", err
	}
	now := s.clock.Now()
	tag, err := s.pool.Exec(ctx,
		`INSERT INTO bind_codes (code_hash, user_id, expires_at)
		 SELECT $1, id, $2 FROM users WHERE id = $3`,
		sha256Sum(code), now.Add(BindCodeTTL), string(user),
	)
	if err != nil {
		return "", c.Errorf(c.CodeInternal, "create bind code failed")
	}
	if tag.RowsAffected() == 0 {
		return "", c.Errorf(c.CodeNotFound, "user %s", user)
	}
	return code, nil
}

func (s *postgresStore) BindIM(ctx context.Context, code string, who c.IMIdentity) (c.User, error) {
	if code == "" || who.Platform == "" || who.UserID == "" {
		return c.User{}, c.Errorf(c.CodeInvalidArgument, "code and IM identity required")
	}
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return c.User{}, c.Errorf(c.CodeInternal, "begin bind transaction failed")
	}
	defer func() {
		// Best-effort rollback on early return; no-op after Commit.
		_ = tx.Rollback(ctx)
	}()

	now := s.clock.Now()
	var userID c.UserID
	err = tx.QueryRow(ctx,
		`DELETE FROM bind_codes
		 WHERE code_hash = $1 AND expires_at > $2
		 RETURNING user_id`,
		sha256Sum(code), now,
	).Scan(&userID)
	if errors.Is(err, pgx.ErrNoRows) {
		return c.User{}, c.Errorf(c.CodeNotFound, "invalid or expired bind code")
	}
	if err != nil {
		return c.User{}, c.Errorf(c.CodeInternal, "consume bind code failed")
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO im_bindings (platform, im_user_id, user_id, bound_at)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (platform, im_user_id) DO UPDATE
		 SET user_id = EXCLUDED.user_id, bound_at = EXCLUDED.bound_at`,
		who.Platform, who.UserID, string(userID), now,
	)
	if err != nil {
		return c.User{}, c.Errorf(c.CodeInternal, "upsert IM binding failed")
	}

	var u c.User
	err = tx.QueryRow(ctx,
		`SELECT id, name, role, disabled FROM users WHERE id = $1`,
		string(userID),
	).Scan(&u.ID, &u.Name, &u.Role, &u.Disabled)
	if err != nil {
		return c.User{}, c.Errorf(c.CodeInternal, "load bound user failed")
	}

	if err := tx.Commit(ctx); err != nil {
		return c.User{}, c.Errorf(c.CodeInternal, "commit bind transaction failed")
	}
	return u, nil
}

func (s *postgresStore) RegisterMachine(ctx context.Context, name string, owner c.UserID) (c.Machine, string, error) {
	if name == "" {
		return c.Machine{}, "", c.Errorf(c.CodeInvalidArgument, "machine name required")
	}
	rawSuffix, err := randomHex(24)
	if err != nil {
		return c.Machine{}, "", err
	}
	token := "mt_" + rawSuffix
	m := c.Machine{
		ID:    c.NewMachineID(),
		Name:  name,
		Owner: owner,
		Tools: slices.Clone(c.LocalTools),
	}
	tag, err := s.pool.Exec(ctx,
		`INSERT INTO machines (id, name, owner_id, token_hash, shared, dispatchers, capabilities, tools, revoked, created_at)
		 SELECT $1, $2, id, $3, FALSE, '{}', '{}', $4, FALSE, $5
		 FROM users WHERE id = $6`,
		string(m.ID), m.Name, sha256Sum(token), nonNilStrings(m.Tools), s.clock.Now(), string(owner),
	)
	if err != nil {
		return c.Machine{}, "", c.Errorf(c.CodeInternal, "register machine failed")
	}
	if tag.RowsAffected() == 0 {
		return c.Machine{}, "", c.Errorf(c.CodeNotFound, "owner %s", owner)
	}
	return m, token, nil
}

func (s *postgresStore) UpdateMachine(ctx context.Context, m c.Machine) error {
	if m.ID == "" {
		return c.Errorf(c.CodeInvalidArgument, "machine id required")
	}
	tag, err := s.pool.Exec(ctx,
		`UPDATE machines
		 SET name = $2, owner_id = $3, shared = $4, dispatchers = $5,
		     capabilities = $6, tools = $7, revoked = $8
		 WHERE id = $1`,
		string(m.ID), m.Name, string(m.Owner), m.Shared,
		toStrings(m.Dispatchers), nonNilStrings(m.Capabilities), nonNilStrings(m.Tools), m.Revoked,
	)
	if err != nil {
		if isForeignKeyViolation(err) {
			return c.Errorf(c.CodeNotFound, "owner %s", m.Owner)
		}
		return c.Errorf(c.CodeInternal, "update machine failed")
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "machine %s", m.ID)
	}
	return nil
}

func (s *postgresStore) SetPeerRule(ctx context.Context, r c.PeerRule) error {
	if r.From == "" || r.To == "" {
		return c.Errorf(c.CodeInvalidArgument, "from and to machine required")
	}
	_, err := s.pool.Exec(ctx,
		`INSERT INTO peer_rules (from_machine, to_machine, tools)
		 VALUES ($1, $2, $3)
		 ON CONFLICT (from_machine, to_machine) DO UPDATE
		 SET tools = EXCLUDED.tools`,
		string(r.From), string(r.To), nonNilStrings(r.Tools),
	)
	if err != nil {
		if isForeignKeyViolation(err) {
			return c.Errorf(c.CodeNotFound, "machine not found for peer rule")
		}
		return c.Errorf(c.CodeInternal, "set peer rule failed")
	}
	return nil
}

func (s *postgresStore) RevokeMachine(ctx context.Context, id c.MachineID) error {
	tag, err := s.pool.Exec(ctx,
		`UPDATE machines SET revoked = TRUE WHERE id = $1`,
		string(id),
	)
	if err != nil {
		return c.Errorf(c.CodeInternal, "revoke machine failed")
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeNotFound, "machine %s", id)
	}
	if s.onRevoke != nil {
		s.onRevoke(id)
	}
	return nil
}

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

func (s *postgresStore) BoundIMChats(ctx context.Context) ([]c.IMChat, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT DISTINCT b.platform,
		        CASE WHEN b.chat_id <> '' THEN b.chat_id ELSE b.im_user_id END
		 FROM im_bindings b
		 JOIN users u ON u.id = b.user_id
		 WHERE u.disabled = FALSE`,
	)
	if err != nil {
		return nil, c.Errorf(c.CodeInternal, "list bound IM chats failed")
	}
	defer rows.Close()

	var out []c.IMChat
	for rows.Next() {
		var chat c.IMChat
		if err := rows.Scan(&chat.Platform, &chat.ChatID); err != nil {
			return nil, c.Errorf(c.CodeInternal, "scan bound IM chat failed")
		}
		if chat.ChatID != "" {
			out = append(out, chat)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, c.Errorf(c.CodeInternal, "iterate bound IM chats failed")
	}
	return out, nil
}
