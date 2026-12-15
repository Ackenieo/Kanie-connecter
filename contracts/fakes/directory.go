package fakes

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	c "github.com/machine-mesh/mesh/contracts"
)

type fakeUserToken struct {
	info c.UserTokenInfo
	hash [32]byte
}

// Directory is an in-memory contracts.Directory + contracts.DirectoryAdmin.
type Directory struct {
	mu            sync.Mutex
	users         map[c.UserID]c.User
	bootKeyPolicy map[c.UserID]c.BootKeyPolicy
	machines      map[c.MachineID]c.Machine
	connected     map[c.MachineID]time.Time
	tokens        map[string]c.MachineID
	userTokens    map[string]fakeUserToken
	userTokHashes map[[32]byte]string
	im            map[c.IMIdentity]c.UserID
	imChats       map[c.IMIdentity]c.IMChat
	imRouting     map[c.UserID]c.UserRouting
	codes         map[string]c.UserID
	peers         []c.PeerRule
}

var (
	_ c.Directory                = (*Directory)(nil)
	_ c.DirectoryAdmin           = (*Directory)(nil)
	_ c.MachineConnectionTracker = (*Directory)(nil)
	_ c.IMChatStore              = (*Directory)(nil)
	_ c.UserTokenStore           = (*Directory)(nil)
	_ c.RoutingStore             = (*Directory)(nil)
)

func NewDirectory() *Directory {
	return &Directory{
		users:         map[c.UserID]c.User{},
		bootKeyPolicy: map[c.UserID]c.BootKeyPolicy{},
		machines:      map[c.MachineID]c.Machine{},
		connected:     map[c.MachineID]time.Time{},
		tokens:        map[string]c.MachineID{},
		userTokens:    map[string]fakeUserToken{},
		userTokHashes: map[[32]byte]string{},
		im:            map[c.IMIdentity]c.UserID{},
		imChats:       map[c.IMIdentity]c.IMChat{},
		imRouting:     map[c.UserID]c.UserRouting{},
		codes:         map[string]c.UserID{},
	}
}

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (d *Directory) User(_ context.Context, id c.UserID) (c.User, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	u, ok := d.users[id]
	if !ok {
		return c.User{}, c.Errorf(c.CodeNotFound, "user %s", id)
	}
	return u, nil
}

func (d *Directory) Machine(_ context.Context, id c.MachineID) (c.Machine, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	m, ok := d.machines[id]
	if !ok {
		return c.Machine{}, c.Errorf(c.CodeNotFound, "machine %s", id)
	}
	return m, nil
}

func (d *Directory) Machines(context.Context) ([]c.Machine, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]c.Machine, 0, len(d.machines))
	for _, m := range d.machines {
		out = append(out, m)
	}
	return out, nil
}

func (d *Directory) PeerRules(context.Context) ([]c.PeerRule, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]c.PeerRule(nil), d.peers...), nil
}

func (d *Directory) ResolveIM(_ context.Context, who c.IMIdentity) (c.User, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	id, ok := d.im[who]
	if !ok {
		return c.User{}, c.Errorf(c.CodeUnauthenticated, "IM identity not bound; use /bind <code>")
	}
	return d.users[id], nil
}

func (d *Directory) AuthenticateMachine(_ context.Context, token string) (c.Machine, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	id, ok := d.tokens[token]
	if !ok || d.machines[id].Revoked {
		return c.Machine{}, c.Errorf(c.CodeUnauthenticated, "invalid machine token")
	}
	return d.machines[id], nil
}

func (d *Directory) CreateUser(_ context.Context, name string, role c.Role) (c.User, error) {
	if name == "" {
		return c.User{}, c.Errorf(c.CodeInvalidArgument, "name required")
	}
	switch role {
	case c.RoleAdmin, c.RoleMember, c.RoleViewer:
	default:
		return c.User{}, c.Errorf(c.CodeInvalidArgument, "bad role %q", role)
	}
	u := c.User{ID: c.NewUserID(), Name: name, Role: role}
	d.mu.Lock()
	d.users[u.ID] = u
	d.mu.Unlock()
	return u, nil
}

func (d *Directory) CreateBindCode(_ context.Context, user c.UserID) (string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.users[user]; !ok {
		return "", c.Errorf(c.CodeNotFound, "user %s", user)
	}
	code := randHex(4)
	d.codes[code] = user
	return code, nil
}

func (d *Directory) BindIM(_ context.Context, code string, who c.IMIdentity) (c.User, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	id, ok := d.codes[code]
	if !ok {
		return c.User{}, c.Errorf(c.CodeNotFound, "invalid or used bind code")
	}
	delete(d.codes, code) // single use
	d.im[who] = id
	return d.users[id], nil
}

func (d *Directory) RegisterMachine(_ context.Context, name string, owner c.UserID) (c.Machine, string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.users[owner]; !ok {
		return c.Machine{}, "", c.Errorf(c.CodeNotFound, "owner %s", owner)
	}
	m := c.Machine{
		ID:        c.NewMachineID(),
		Name:      name,
		Owner:     owner,
		Tools:     append([]string(nil), c.LocalTools...),
		CreatedAt: time.Now().UTC(),
	}
	token := "mt_" + randHex(24)
	d.machines[m.ID] = m
	d.tokens[token] = m.ID
	return m, token, nil
}

func (d *Directory) UpdateMachine(_ context.Context, m c.Machine) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	prev, ok := d.machines[m.ID]
	if !ok {
		return c.Errorf(c.CodeNotFound, "machine %s", m.ID)
	}
	if m.CreatedAt.IsZero() {
		m.CreatedAt = prev.CreatedAt
	}
	m.ClientCatalog = c.BoundClientCatalog(m.ClientCatalog)
	d.machines[m.ID] = m
	return nil
}

func (d *Directory) SetPeerRule(_ context.Context, r c.PeerRule) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for i, p := range d.peers {
		if p.From == r.From && p.To == r.To {
			d.peers[i] = r
			return nil
		}
	}
	d.peers = append(d.peers, r)
	return nil
}

func (d *Directory) RevokeMachine(_ context.Context, id c.MachineID) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	m, ok := d.machines[id]
	if !ok {
		return c.Errorf(c.CodeNotFound, "machine %s", id)
	}
	m.Revoked = true
	d.machines[id] = m
	return nil
}

func (d *Directory) WasMachineConnected(_ context.Context, id c.MachineID) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	m, ok := d.machines[id]
	if !ok || m.Revoked {
		return false, nil
	}
	_, seen := d.connected[id]
	return seen, nil
}

func (d *Directory) MarkMachineConnected(_ context.Context, id c.MachineID, at time.Time) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.machines[id]; !ok {
		return c.Errorf(c.CodeNotFound, "machine %s", id)
	}
	d.connected[id] = at
	return nil
}

func (d *Directory) RecordIMChat(_ context.Context, who c.IMIdentity, chat c.IMChat) error {
	if who.Platform == "" || who.UserID == "" || chat.ChatID == "" {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.im[who]; ok {
		d.imChats[who] = chat
	}
	return nil
}

func (d *Directory) userHasConnectedMachineLocked(uid c.UserID) bool {
	for id, m := range d.machines {
		if m.Owner == uid && !m.Revoked {
			if _, seen := d.connected[id]; seen {
				return true
			}
		}
	}
	return false
}

func (d *Directory) userBootKeyPolicyLocked(uid c.UserID) c.BootKeyPolicy {
	if p, ok := d.bootKeyPolicy[uid]; ok && c.ValidBootKeyPolicy(p) {
		return p
	}
	return c.BootKeyPolicyAuto
}

func (d *Directory) userEligibleBootKeyLocked(u c.User) bool {
	if u.Disabled {
		return false
	}
	switch d.userBootKeyPolicyLocked(u.ID) {
	case c.BootKeyPolicyAllow:
		return true
	case c.BootKeyPolicyDeny:
		return false
	default:
		return d.userHasConnectedMachineLocked(u.ID)
	}
}

func (d *Directory) CanReceiveBootKey(_ context.Context, uid c.UserID) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	u, ok := d.users[uid]
	if !ok {
		return false, c.Errorf(c.CodeNotFound, "user %s", uid)
	}
	return d.userEligibleBootKeyLocked(u), nil
}

func (d *Directory) SetUserBootKeyPolicy(_ context.Context, uid c.UserID, policy c.BootKeyPolicy) error {
	if !c.ValidBootKeyPolicy(policy) {
		return c.Errorf(c.CodeInvalidArgument, "invalid boot key policy %q", policy)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.users[uid]; !ok {
		return c.Errorf(c.CodeNotFound, "user %s", uid)
	}
	d.bootKeyPolicy[uid] = policy
	return nil
}

func (d *Directory) ListBootKeyRecipients(_ context.Context) ([]c.BootKeyRecipient, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	boundUsers := make(map[c.UserID]bool)
	for _, uid := range d.im {
		boundUsers[uid] = true
	}
	out := make([]c.BootKeyRecipient, 0, len(d.users))
	for _, u := range d.users {
		hasConn := d.userHasConnectedMachineLocked(u.ID)
		policy := d.userBootKeyPolicyLocked(u.ID)
		eligible := d.userEligibleBootKeyLocked(u) && boundUsers[u.ID]
		out = append(out, c.BootKeyRecipient{
			UserID:              u.ID,
			Name:                u.Name,
			Role:                u.Role,
			Disabled:            u.Disabled,
			IMBound:             boundUsers[u.ID],
			HasConnectedMachine: hasConn,
			Policy:              policy,
			Eligible:            eligible,
		})
	}
	return out, nil
}

func (d *Directory) EligibleBootKeyIMChats(_ context.Context) ([]c.IMChat, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	seen := make(map[c.IMChat]struct{})
	var out []c.IMChat
	for who, uid := range d.im {
		u, ok := d.users[uid]
		if !ok || !d.userEligibleBootKeyLocked(u) {
			continue
		}
		chat, ok := d.imChats[who]
		if !ok || chat.ChatID == "" {
			chat = c.IMChat{Platform: who.Platform, ChatID: who.UserID}
		}
		if _, dup := seen[chat]; dup {
			continue
		}
		seen[chat] = struct{}{}
		out = append(out, chat)
	}
	return out, nil
}

func (d *Directory) CreateUserToken(_ context.Context, user c.UserID, name string) (c.UserTokenInfo, string, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.users[user]; !ok {
		return c.UserTokenInfo{}, "", c.Errorf(c.CodeNotFound, "user %s", user)
	}
	id := "utk_" + randHex(12)
	raw := "ut_" + randHex(24)
	sum := sha256.Sum256([]byte(raw))
	info := c.UserTokenInfo{
		ID:        id,
		UserID:    user,
		Name:      name,
		CreatedAt: time.Now().UTC(),
	}
	d.userTokens[id] = fakeUserToken{info: info, hash: sum}
	d.userTokHashes[sum] = id
	return info, raw, nil
}

func (d *Directory) AuthenticateUser(_ context.Context, rawToken string) (c.User, error) {
	sum := sha256.Sum256([]byte(rawToken))
	d.mu.Lock()
	defer d.mu.Unlock()
	id, ok := d.userTokHashes[sum]
	if !ok {
		return c.User{}, c.Errorf(c.CodeUnauthenticated, "invalid user token")
	}
	ft := d.userTokens[id]
	if ft.info.Revoked {
		return c.User{}, c.Errorf(c.CodeUnauthenticated, "invalid user token")
	}
	u, ok := d.users[ft.info.UserID]
	if !ok {
		return c.User{}, c.Errorf(c.CodeUnauthenticated, "invalid user token")
	}
	if u.Disabled {
		return c.User{}, c.Errorf(c.CodeDenied, "user is disabled")
	}
	return u, nil
}

func (d *Directory) ListUserTokens(_ context.Context, user c.UserID) ([]c.UserTokenInfo, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.users[user]; !ok {
		return nil, c.Errorf(c.CodeNotFound, "user %s", user)
	}
	var out []c.UserTokenInfo
	for _, ft := range d.userTokens {
		if ft.info.UserID == user {
			out = append(out, ft.info)
		}
	}
	return out, nil
}

func (d *Directory) RevokeUserToken(_ context.Context, tokenID string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	ft, ok := d.userTokens[tokenID]
	if !ok {
		return c.Errorf(c.CodeNotFound, "user token %s", tokenID)
	}
	ft.info.Revoked = true
	d.userTokens[tokenID] = ft
	return nil
}

func (d *Directory) GetUserRouting(_ context.Context, user c.UserID) (c.UserRouting, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.users[user]; !ok {
		return c.UserRouting{}, c.Errorf(c.CodeNotFound, "user %s", user)
	}
	r, ok := d.imRouting[user]
	if !ok {
		return c.UserRouting{UserID: user}, nil
	}
	return r, nil
}

func (d *Directory) SetUserRouting(_ context.Context, r c.UserRouting) error {
	if r.UserID == "" {
		return c.Errorf(c.CodeInvalidArgument, "user_id required")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.users[r.UserID]; !ok {
		return c.Errorf(c.CodeNotFound, "user %s", r.UserID)
	}
	if r.UpdatedAt.IsZero() {
		r.UpdatedAt = time.Now().UTC()
	}
	d.imRouting[r.UserID] = r
	return nil
}
