package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/machine-mesh/mesh/cloud/broker"
	"github.com/machine-mesh/mesh/cloud/identity"
	"github.com/machine-mesh/mesh/cloud/imgw"
	"github.com/machine-mesh/mesh/cloud/vcs"
	"github.com/machine-mesh/mesh/cloud/xfer"
	c "github.com/machine-mesh/mesh/contracts"
)

type apiServer struct {
	pool              *pgxpool.Pool
	dir               identity.Service
	tasks             c.TaskService
	broker            *broker.Server
	vcs               *vcs.Server
	xfer              *xfer.Server
	grants            c.GrantStore
	audit             c.AuditSink
	clock             c.Clock
	bootKey           *bootKeyManager
	gateway           *imgw.Gateway
	adminToken        string
	devNoAuth         bool
	allowOpenRegister bool

	mu           sync.Mutex
	defaultOwner c.UserID
	resolving    chan struct{}
}

func (a *apiServer) registerRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET "+c.RouteMachineChallenge, a.handleMachineChallenge)
	mux.HandleFunc("POST "+c.RouteMachineChallenge, a.handleMachineChallenge)
	mux.HandleFunc("POST "+c.RouteMachineSelfRegister, a.handleSelfRegisterMachine)
	mux.HandleFunc("GET "+c.RouteAdminBootKey, a.requireAdmin(a.handleAdminBootKey))
	mux.HandleFunc("GET "+c.RouteAdminBootKeyRecipients, a.requireAdmin(a.handleListBootKeyRecipients))
	mux.HandleFunc("POST "+c.RouteAdminBootKeyBroadcast, a.requireAdmin(a.handleBroadcastBootKey))
	mux.HandleFunc("POST "+c.RouteAdminUsers, a.requireAdmin(a.handleCreateUser))
	mux.HandleFunc("POST "+c.RouteAdminUserBindCode, a.requireAdmin(a.handleCreateBindCode))
	mux.HandleFunc("POST "+c.RouteAdminUserBootKey, a.requireAdmin(a.handleSetUserBootKeyPolicy))
	mux.HandleFunc("POST "+c.RouteAdminUserTokens, a.requireAdmin(a.handleCreateUserToken))
	mux.HandleFunc("GET "+c.RouteAdminUserTokens, a.requireAdmin(a.handleListUserTokens))
	mux.HandleFunc("POST "+c.RouteAdminUserTokenRevoke, a.requireAdmin(a.handleRevokeUserToken))
	mux.HandleFunc("POST "+c.RouteAdminMachines, a.requireAdmin(a.handleRegisterMachine))
	mux.HandleFunc("GET "+c.RouteAdminMachines, a.requireAdmin(a.handleListMachines))
	mux.HandleFunc("POST "+c.RouteAdminMachinePolicy, a.requireAdmin(a.handleUpdateMachinePolicy))
	mux.HandleFunc("POST "+c.RouteAdminPeerRules, a.requireAdmin(a.handleSetPeerRule))
	mux.HandleFunc("GET "+c.RouteAdminPeerRules, a.requireAdmin(a.handleListPeerRules))
	mux.HandleFunc("POST "+c.RouteAdminMachineRev, a.requireAdmin(a.handleRevokeMachine))

	mux.HandleFunc("GET "+c.RouteUserMe, a.requireUser(a.handleUserMe))
	mux.HandleFunc("GET "+c.RouteUserMachines, a.requireUser(a.handleUserMachines))
	mux.HandleFunc("POST "+c.RouteUserTasks, a.requireUser(a.handleUserSubmitTask))
	mux.HandleFunc("GET "+c.RouteUserTaskByID, a.requireUser(a.handleUserTaskStatus))
	mux.HandleFunc("POST "+c.RouteUserTaskCancel, a.requireUser(a.handleUserCancelTask))
	mux.HandleFunc("GET "+c.RouteConsoleAttach, a.handleConsoleAttach)

	mux.HandleFunc("POST "+c.RouteXferCreate, a.handleXferCreate)
	mux.HandleFunc("GET "+c.RouteXferCreate, a.handleXferList)
	mux.HandleFunc("HEAD "+c.RouteXferItem, a.handleXferHead)
	mux.HandleFunc("PUT "+c.RouteXferItem, a.handleXferPut)
	mux.HandleFunc("GET "+c.RouteXferItem, a.handleXferGet)
	mux.HandleFunc("POST "+c.RouteXferDeliver, a.handleXferDeliver)
	mux.HandleFunc("POST "+c.RouteXferFetch, a.handleXferFetch)

	mux.HandleFunc("POST "+c.RouteTasks, a.requireAdmin(a.handleSubmitTask))
	mux.HandleFunc("GET "+c.RouteTaskByID, a.requireAdmin(a.handleTaskStatus))
	mux.HandleFunc("POST "+c.RouteTaskCancel, a.requireAdmin(a.handleCancelTask))

	mux.HandleFunc("POST "+c.RouteProjectMilestones, a.handleTagMilestone)
	mux.HandleFunc("POST "+c.RouteProjectPromote, a.handlePromote)
}

func (a *apiServer) requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !a.isAdminRequest(r) {
			writeContractErr(w, c.Errorf(c.CodeUnauthenticated, "invalid admin bearer token"))
			return
		}
		next(w, r)
	}
}

func (a *apiServer) isAdminRequest(r *http.Request) bool {
	if a.adminToken == "" {
		return a.devNoAuth
	}
	tok, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(tok), []byte(a.adminToken)) == 1
}

func (a *apiServer) authorizeAdminOrMachine(r *http.Request) (isAdmin bool, machine *c.Machine, err error) {
	if a.isAdminRequest(r) {
		return true, nil, nil
	}
	tok, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok {
		return false, nil, c.Errorf(c.CodeUnauthenticated, "missing bearer token")
	}
	m, authErr := a.dir.AuthenticateMachine(r.Context(), tok)
	if authErr != nil {
		return false, nil, authErr
	}
	return false, &m, nil
}

func (a *apiServer) handleCreateUser(w http.ResponseWriter, r *http.Request) {
	var req c.CreateUserRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}
	u, err := a.dir.CreateUser(r.Context(), req.Name, req.Role)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, u)
}

func (a *apiServer) handleCreateBindCode(w http.ResponseWriter, r *http.Request) {
	uid := c.UserID(r.PathValue("id"))
	code, err := a.dir.CreateBindCode(r.Context(), uid)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	exp := a.clock.Now().Add(identity.BindCodeTTL).UTC().Format(time.RFC3339)
	writeJSON(w, http.StatusOK, c.BindCodeResponse{Code: code, ExpiresAt: exp})
}

func (a *apiServer) handleMachineChallenge(w http.ResponseWriter, _ *http.Request) {
	if a.bootKey == nil {
		writeContractErr(w, c.Errorf(c.CodeInternal, "boot key service unavailable"))
		return
	}
	ch, err := a.bootKey.IssueChallenge()
	if err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ch)
}

func (a *apiServer) handleAdminBootKey(w http.ResponseWriter, _ *http.Request) {
	if a.bootKey == nil {
		writeContractErr(w, c.Errorf(c.CodeInternal, "boot key service unavailable"))
		return
	}
	writeJSON(w, http.StatusOK, a.bootKey.Bundle())
}

func (a *apiServer) handleSelfRegisterMachine(w http.ResponseWriter, r *http.Request) {
	if !a.allowOpenRegister {
		writeContractErr(w, c.Errorf(c.CodeDenied, "open machine registration disabled"))
		return
	}
	var req c.SelfRegisterMachineRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}
	if a.bootKey != nil {
		if err := a.bootKey.VerifyChallenge(req.ChallengeID, req.ChallengePlaintext); err != nil {
			if a.audit != nil {
				_ = a.audit.Append(r.Context(), c.AuditEvent{
					Kind:    c.AuditAuthDenied,
					Actor:   strings.TrimSpace(req.Name),
					Allowed: false,
					Code:    c.CodeUnauthenticated,
					Detail:  "machine self-register boot key verification failed",
				})
			}
			writeContractErr(w, err)
			return
		}
	}
	req.Name = strings.TrimSpace(req.Name)
	if req.Name == "" {
		req.Name = "machine"
	}
	ownerID, err := a.resolveSelfRegisterOwner(r.Context(), req.Owner)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	m, tok, err := a.dir.RegisterMachine(r.Context(), req.Name, ownerID)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	m.Shared = req.Owner == "" || req.Shared
	m.Capabilities = req.Capabilities
	m.AllowedProjects = cleanProjectIDs(req.AllowedProjects)
	m.DeniedTools = cleanStrings(req.DeniedTools)
	if err := a.dir.UpdateMachine(r.Context(), m); err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c.RegisterMachineResponse{Machine: m, Token: tok})
}

func (a *apiServer) resolveSelfRegisterOwner(ctx context.Context, requested c.UserID) (c.UserID, error) {
	if requested != "" {
		u, err := a.dir.User(ctx, requested)
		if err != nil {
			return "", err
		}
		if u.Disabled {
			return "", c.Errorf(c.CodeDenied, "owner %s is disabled", requested)
		}
		return u.ID, nil
	}

	for {
		a.mu.Lock()
		if a.defaultOwner != "" {
			owner := a.defaultOwner
			a.mu.Unlock()
			return owner, nil
		}
		waitCh := a.resolving
		if waitCh == nil {
			waitCh = make(chan struct{})
			a.resolving = waitCh
			a.mu.Unlock()
			break
		}
		a.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			return "", c.Errorf(c.CodeCancelled, "request cancelled")
		}
	}

	owner, err := a.lookupOrCreateDefaultOwner(ctx)

	a.mu.Lock()
	if err == nil && a.defaultOwner == "" {
		a.defaultOwner = owner
	}
	if a.defaultOwner != "" {
		owner = a.defaultOwner
	}
	ch := a.resolving
	a.resolving = nil
	if ch != nil {
		close(ch)
	}
	a.mu.Unlock()

	if err != nil {
		return "", err
	}
	return owner, nil
}

func (a *apiServer) lookupOrCreateDefaultOwner(ctx context.Context) (c.UserID, error) {
	if a.pool != nil {
		var id string
		err := a.pool.QueryRow(ctx, `SELECT id FROM users WHERE name = 'default' AND NOT disabled ORDER BY created_at ASC LIMIT 1`).Scan(&id)
		if err == nil && id != "" {
			return c.UserID(id), nil
		}
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return "", c.Errorf(c.CodeInternal, "lookup default owner failed")
		}
	}
	u, err := a.dir.CreateUser(ctx, "default", c.RoleMember)
	if err != nil {
		return "", err
	}
	return u.ID, nil
}

func (a *apiServer) handleRegisterMachine(w http.ResponseWriter, r *http.Request) {
	var req c.RegisterMachineRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}
	m, tok, err := a.dir.RegisterMachine(r.Context(), req.Name, req.Owner)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	allowedProjects := cleanProjectIDs(req.AllowedProjects)
	deniedTools := cleanStrings(req.DeniedTools)
	if req.Shared || len(req.Dispatchers) > 0 || len(req.Capabilities) > 0 || len(allowedProjects) > 0 || len(deniedTools) > 0 {
		m.Shared = req.Shared
		m.Dispatchers = req.Dispatchers
		m.Capabilities = req.Capabilities
		m.AllowedProjects = allowedProjects
		m.DeniedTools = deniedTools
		if err := a.dir.UpdateMachine(r.Context(), m); err != nil {
			writeContractErr(w, err)
			return
		}
	}
	writeJSON(w, http.StatusOK, c.RegisterMachineResponse{Machine: m, Token: tok})
}

func (a *apiServer) handleUpdateMachinePolicy(w http.ResponseWriter, r *http.Request) {
	mid := c.MachineID(r.PathValue("id"))
	m, err := a.dir.Machine(r.Context(), mid)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	var req c.UpdateMachinePolicyRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}
	if req.Owner != nil {
		if *req.Owner == "" {
			writeContractErr(w, c.Errorf(c.CodeInvalidArgument, "owner cannot be empty"))
			return
		}
		u, uErr := a.dir.User(r.Context(), *req.Owner)
		if uErr != nil {
			writeContractErr(w, uErr)
			return
		}
		if u.Disabled {
			writeContractErr(w, c.Errorf(c.CodeDenied, "owner %s is disabled", *req.Owner))
			return
		}
		m.Owner = u.ID
	}
	if req.Shared != nil {
		m.Shared = *req.Shared
	}
	if req.Dispatchers != nil {
		m.Dispatchers = cleanUserIDs(*req.Dispatchers)
	}
	if req.AllowedProjects != nil {
		m.AllowedProjects = cleanProjectIDs(*req.AllowedProjects)
	}
	if req.DeniedTools != nil {
		m.DeniedTools = cleanStrings(*req.DeniedTools)
	}
	if err := a.dir.UpdateMachine(r.Context(), m); err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, m)
}

func (a *apiServer) handleListPeerRules(w http.ResponseWriter, r *http.Request) {
	rules, err := a.dir.PeerRules(r.Context())
	if err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c.ListPeerRulesResponse{Rules: rules})
}

func (a *apiServer) handleListMachines(w http.ResponseWriter, r *http.Request) {
	machines, err := a.dir.Machines(r.Context())
	if err != nil {
		writeContractErr(w, err)
		return
	}
	out := make([]c.MachineStatus, 0, len(machines))
	b := a.broker.Broker()
	for _, m := range machines {
		out = append(out, c.MachineStatus{
			Machine: m,
			Online:  b != nil && b.Online(m.ID),
		})
	}
	writeJSON(w, http.StatusOK, c.ListMachinesResponse{Machines: out})
}

func (a *apiServer) handleSetPeerRule(w http.ResponseWriter, r *http.Request) {
	var rule c.PeerRule
	if err := decodeJSON(r, &rule); err != nil {
		writeContractErr(w, err)
		return
	}
	if err := a.dir.SetPeerRule(r.Context(), rule); err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c.OKResponse{OK: true})
}

func (a *apiServer) handleRevokeMachine(w http.ResponseWriter, r *http.Request) {
	mid := c.MachineID(r.PathValue("id"))
	if err := a.dir.RevokeMachine(r.Context(), mid); err != nil {
		writeContractErr(w, err)
		return
	}
	a.broker.Revoke(mid, "revoked by admin")
	writeJSON(w, http.StatusOK, c.OKResponse{OK: true})
}

func (a *apiServer) handleSubmitTask(w http.ResponseWriter, r *http.Request) {
	var req c.SubmitRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}
	task, err := a.tasks.Submit(r.Context(), req)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	a.broker.NotifyOffer(r.Context(), task)
	writeJSON(w, http.StatusOK, task)
}

func (a *apiServer) handleTaskStatus(w http.ResponseWriter, r *http.Request) {
	tid := c.TaskID(r.PathValue("id"))
	task, err := a.tasks.Get(r.Context(), tid)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	a.writeTaskStatus(w, r, task)
}

func (a *apiServer) writeTaskStatus(w http.ResponseWriter, r *http.Request, task c.Task) {
	tid := task.ID
	q := r.URL.Query()
	cursor, _ := strconv.Atoi(q.Get("cursor"))
	if cursor < 0 {
		cursor = 0
	}
	waitS, _ := strconv.Atoi(q.Get("wait_s"))
	if waitS < 0 {
		waitS = 0
	}
	if waitS > 300 {
		waitS = 300
	}

	if waitS > 0 && !task.State.Terminal() {
		deadline := time.Now().Add(time.Duration(waitS) * time.Second)
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for !task.State.Terminal() && time.Now().Before(deadline) {
			select {
			case <-r.Context().Done():
				writeContractErr(w, c.Errorf(c.CodeCancelled, "request cancelled"))
				return
			case <-ticker.C:
				t2, gErr := a.tasks.Get(r.Context(), tid)
				if gErr != nil {
					writeContractErr(w, gErr)
					return
				}
				task = t2
			}
		}
	}

	events, nextCursor, err := a.tasks.Events(r.Context(), tid, cursor)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c.TaskStatusResponse{
		Task:       task,
		Events:     events,
		NextCursor: nextCursor,
	})
}

func (a *apiServer) handleCancelTask(w http.ResponseWriter, r *http.Request) {
	tid := c.TaskID(r.PathValue("id"))
	var req c.CancelTaskRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}
	if req.By == "" {
		writeContractErr(w, c.Errorf(c.CodeInvalidArgument, "by user id required"))
		return
	}
	user, err := a.dir.User(r.Context(), req.By)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	before, err := a.tasks.Get(r.Context(), tid)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	if err := a.tasks.Cancel(r.Context(), tid, user); err != nil {
		writeContractErr(w, err)
		return
	}
	target := before.Assigned
	if before.Lease != nil && before.Lease.Holder != "" {
		target = before.Lease.Holder
	}
	if target != "" {
		_ = a.broker.CancelTask(r.Context(), target, tid, "cancelled by user")
	}
	writeJSON(w, http.StatusOK, c.OKResponse{OK: true})
}

func (a *apiServer) handleTagMilestone(w http.ResponseWriter, r *http.Request) {
	_, machine, err := a.authorizeAdminOrMachine(r)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	pid := c.ProjectID(r.PathValue("id"))
	if machine != nil {
		if err := c.CheckMachineProject(*machine, pid); err != nil {
			writeContractErr(w, err)
			return
		}
	}
	var req c.MilestoneArgs
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}
	if err := a.vcs.Tag(r.Context(), pid, req.Changeset, req.Name); err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c.OKResponse{OK: true})
}

func (a *apiServer) handlePromote(w http.ResponseWriter, r *http.Request) {
	isAdmin, machine, err := a.authorizeAdminOrMachine(r)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	pid := c.ProjectID(r.PathValue("id"))
	if machine != nil {
		if err := c.CheckMachineProject(*machine, pid); err != nil {
			writeContractErr(w, err)
			return
		}
	}
	var req c.PromoteRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}
	grant := req.Grant
	if grant == "" {
		if !isAdmin || a.grants == nil {
			writeContractErr(w, c.Errorf(c.CodeDenied, "promote requires an approval grant"))
			return
		}
		tok, _, gErr := a.grants.Issue(r.Context(), c.GrantScope{
			Project:    pid,
			Changeset:  req.Changeset,
			Target:     req.Target,
			ApprovedBy: req.By,
		}, 5*time.Minute)
		if gErr != nil {
			writeContractErr(w, gErr)
			return
		}
		grant = tok
	}
	if err := a.vcs.Promote(r.Context(), pid, req.Changeset, req.Target, grant); err != nil {
		writeContractErr(w, err)
		return
	}
	if a.audit != nil {
		actor := string(req.By)
		if actor == "" {
			actor = "admin"
		}
		_ = a.audit.Append(r.Context(), c.AuditEvent{
			Kind:       c.AuditPromote,
			Actor:      actor,
			OnBehalfOf: req.By,
			Allowed:    true,
			Detail:     string(pid) + ":" + req.Target + "->" + string(req.Changeset),
		})
	}
	writeJSON(w, http.StatusOK, c.OKResponse{OK: true})
}

func decodeJSON(r *http.Request, dst any) error {
	defer r.Body.Close()
	dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
	if err := dec.Decode(dst); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "invalid json body")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeContractErr(w http.ResponseWriter, err error) {
	var ce *c.Error
	if !errors.As(err, &ce) {
		ce = c.Errorf(c.CodeInternal, "%s", err.Error())
	}
	writeJSON(w, c.HTTPStatus(ce.Code), ce)
}

func bearerToken(hdr string) (string, bool) {
	const prefix = "Bearer "
	if !strings.HasPrefix(hdr, prefix) {
		return "", false
	}
	tok := strings.TrimSpace(strings.TrimPrefix(hdr, prefix))
	return tok, tok != ""
}

func cleanStrings(in []string) []string {
	var out []string
	for _, s := range in {
		if t := strings.TrimSpace(s); t != "" && !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	return out
}

func cleanUserIDs(in []c.UserID) []c.UserID {
	var out []c.UserID
	for _, id := range in {
		if t := c.UserID(strings.TrimSpace(string(id))); t != "" && !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	return out
}

func cleanProjectIDs(in []c.ProjectID) []c.ProjectID {
	var out []c.ProjectID
	for _, id := range in {
		if t := c.ProjectID(strings.TrimSpace(string(id))); t != "" && !slices.Contains(out, t) {
			out = append(out, t)
		}
	}
	return out
}
