package e2e_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/machine-mesh/mesh/cloud/broker"
	"github.com/machine-mesh/mesh/cloud/identity"
	"github.com/machine-mesh/mesh/cloud/vcs"
	"github.com/machine-mesh/mesh/cloud/xfer"
	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/deploy/migrations"
)

type restAPI struct {
	dir        identity.Service
	tasks      c.TaskService
	broker     *broker.Server
	vcs        *vcs.Server
	xfer       *xfer.Server
	grants     c.GrantStore
	audit      c.AuditSink
	clock      c.Clock
	adminToken string
}

func (a *restAPI) register(mux *http.ServeMux) {
	mux.HandleFunc("POST "+c.RouteAdminUsers, a.authAdmin(a.createUser))
	mux.HandleFunc("POST "+c.RouteAdminUserBindCode, a.authAdmin(a.createBindCode))
	mux.HandleFunc("POST "+c.RouteAdminMachines, a.authAdmin(a.registerMachine))
	mux.HandleFunc("GET "+c.RouteAdminMachines, a.authAdmin(a.listMachines))
	mux.HandleFunc("GET "+c.RouteAdminPeerRules, a.authAdmin(a.listPeerPolicies))
	mux.HandleFunc("POST "+c.RouteAdminPeerRules, a.authAdmin(a.setPeerRule))
	mux.HandleFunc("POST "+c.RouteAdminMachineRev, a.authAdmin(a.revokeMachine))
	mux.HandleFunc("POST "+c.RouteTasks, a.authAdmin(a.submitTask))
	mux.HandleFunc("GET "+c.RouteTaskByID, a.authAdmin(a.taskStatus))
	mux.HandleFunc("POST "+c.RouteTaskCancel, a.authAdmin(a.cancelTask))
	mux.HandleFunc("POST "+c.RouteProjectMilestones, a.authAdmin(a.tagMilestone))
	mux.HandleFunc("POST "+c.RouteProjectPromote, a.authAdmin(a.promote))
	if a.xfer != nil {
		mux.HandleFunc("POST "+c.RouteXferCreate, a.xferCreate)
		mux.HandleFunc("GET "+c.RouteXferCreate, a.xferList)
		mux.HandleFunc("HEAD "+c.RouteXferItem, a.xfer.HandleHead)
		mux.HandleFunc("PUT "+c.RouteXferItem, a.xfer.HandlePut)
		mux.HandleFunc("GET "+c.RouteXferItem, a.xfer.HandleGet)
		mux.HandleFunc("POST "+c.RouteXferDeliver, a.xferDeliver)
		mux.HandleFunc("POST "+c.RouteXferFetch, a.xferFetch)
	}
}

func (a *restAPI) authAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tok := strings.TrimSpace(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") ||
			subtle.ConstantTimeCompare([]byte(tok), []byte(a.adminToken)) != 1 {
			writeRESTErr(w, c.Errorf(c.CodeUnauthenticated, "invalid admin token"))
			return
		}
		next(w, r)
	}
}

func (a *restAPI) createUser(w http.ResponseWriter, r *http.Request) {
	var req c.CreateUserRequest
	if err := decodeRESTJSON(r, &req); err != nil {
		writeRESTErr(w, err)
		return
	}
	u, err := a.dir.CreateUser(r.Context(), req.Name, req.Role)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	writeRESTJSON(w, http.StatusOK, u)
}

func (a *restAPI) createBindCode(w http.ResponseWriter, r *http.Request) {
	code, err := a.dir.CreateBindCode(r.Context(), c.UserID(r.PathValue("id")))
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	exp := a.clock.Now().Add(identity.BindCodeTTL).UTC().Format(time.RFC3339)
	writeRESTJSON(w, http.StatusOK, c.BindCodeResponse{Code: code, ExpiresAt: exp})
}

func (a *restAPI) registerMachine(w http.ResponseWriter, r *http.Request) {
	var req c.RegisterMachineRequest
	if err := decodeRESTJSON(r, &req); err != nil {
		writeRESTErr(w, err)
		return
	}
	m, tok, err := a.dir.RegisterMachine(r.Context(), req.Name, req.Owner)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	if req.Shared || len(req.Dispatchers) > 0 || len(req.Capabilities) > 0 {
		m.Shared, m.Dispatchers, m.Capabilities = req.Shared, req.Dispatchers, req.Capabilities
		if err := a.dir.UpdateMachine(r.Context(), m); err != nil {
			writeRESTErr(w, err)
			return
		}
	}
	writeRESTJSON(w, http.StatusOK, c.RegisterMachineResponse{Machine: m, Token: tok})
}

func (a *restAPI) listMachines(w http.ResponseWriter, r *http.Request) {
	ms, err := a.dir.Machines(r.Context())
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	out := make([]c.MachineStatus, 0, len(ms))
	b := a.broker.Broker()
	for _, m := range ms {
		out = append(out, c.MachineStatus{Machine: m, Online: b != nil && b.Online(m.ID)})
	}
	writeRESTJSON(w, http.StatusOK, c.ListMachinesResponse{Machines: out})
}

func (a *restAPI) listPeerPolicies(w http.ResponseWriter, r *http.Request) {
	policies, err := a.dir.ListPeerPolicies(r.Context())
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	writeRESTJSON(w, http.StatusOK, c.ListPeerPoliciesResponse{Policies: policies})
}

func (a *restAPI) setPeerRule(w http.ResponseWriter, _ *http.Request) {
	writeRESTErr(w, c.Errorf(c.CodeDenied, "admin peer rule mutation is disabled; configure locally via meshagent peer grant"))
}

func (a *restAPI) revokeMachine(w http.ResponseWriter, r *http.Request) {
	mid := c.MachineID(r.PathValue("id"))
	if err := a.dir.RevokeMachine(r.Context(), mid); err != nil {
		writeRESTErr(w, err)
		return
	}
	a.broker.Revoke(mid, "revoked by admin")
	writeRESTJSON(w, http.StatusOK, c.OKResponse{OK: true})
}

func (a *restAPI) submitTask(w http.ResponseWriter, r *http.Request) {
	var req c.SubmitRequest
	if err := decodeRESTJSON(r, &req); err != nil {
		writeRESTErr(w, err)
		return
	}
	task, err := a.tasks.Submit(r.Context(), req)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	a.broker.NotifyOffer(r.Context(), task)
	writeRESTJSON(w, http.StatusOK, task)
}

func (a *restAPI) taskStatus(w http.ResponseWriter, r *http.Request) {
	tid := c.TaskID(r.PathValue("id"))
	cursor, _ := strconv.Atoi(r.URL.Query().Get("cursor"))
	waitS, _ := strconv.Atoi(r.URL.Query().Get("wait_s"))
	task, err := a.tasks.Get(r.Context(), tid)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	if waitS > 0 && !task.State.Terminal() {
		deadline := time.Now().Add(time.Duration(min(waitS, 300)) * time.Second)
		tk := time.NewTicker(25 * time.Millisecond)
		defer tk.Stop()
		for !task.State.Terminal() && time.Now().Before(deadline) {
			select {
			case <-r.Context().Done():
				writeRESTErr(w, c.Errorf(c.CodeCancelled, "cancelled"))
				return
			case <-tk.C:
				if t2, gErr := a.tasks.Get(r.Context(), tid); gErr == nil {
					task = t2
				}
			}
		}
	}
	evs, next, err := a.tasks.Events(r.Context(), tid, max(cursor, 0))
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	writeRESTJSON(w, http.StatusOK, c.TaskStatusResponse{Task: task, Events: evs, NextCursor: next})
}

func (a *restAPI) cancelTask(w http.ResponseWriter, r *http.Request) {
	tid := c.TaskID(r.PathValue("id"))
	var req c.CancelTaskRequest
	if err := decodeRESTJSON(r, &req); err != nil {
		writeRESTErr(w, err)
		return
	}
	u, err := a.dir.User(r.Context(), req.By)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	if err := a.tasks.Cancel(r.Context(), tid, u); err != nil {
		writeRESTErr(w, err)
		return
	}
	writeRESTJSON(w, http.StatusOK, c.OKResponse{OK: true})
}

func (a *restAPI) tagMilestone(w http.ResponseWriter, r *http.Request) {
	var req c.MilestoneArgs
	if err := decodeRESTJSON(r, &req); err != nil {
		writeRESTErr(w, err)
		return
	}
	if err := a.vcs.Tag(r.Context(), c.ProjectID(r.PathValue("id")), req.Changeset, req.Name); err != nil {
		writeRESTErr(w, err)
		return
	}
	writeRESTJSON(w, http.StatusOK, c.OKResponse{OK: true})
}

func (a *restAPI) promote(w http.ResponseWriter, r *http.Request) {
	var req c.PromoteRequest
	if err := decodeRESTJSON(r, &req); err != nil {
		writeRESTErr(w, err)
		return
	}
	if err := a.vcs.Promote(r.Context(), c.ProjectID(r.PathValue("id")), req.Changeset, req.Target, req.Grant); err != nil {
		writeRESTErr(w, err)
		return
	}
	writeRESTJSON(w, http.StatusOK, c.OKResponse{OK: true})
}

func decodeRESTJSON(r *http.Request, dst any) error {
	defer r.Body.Close()
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(dst); err != nil {
		return c.Errorf(c.CodeInvalidArgument, "invalid json")
	}
	return nil
}

func writeRESTJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeRESTErr(w http.ResponseWriter, err error) {
	var ce *c.Error
	if !errors.As(err, &ce) {
		ce = c.Errorf(c.CodeInternal, "%s", err.Error())
	}
	writeRESTJSON(w, c.HTTPStatus(ce.Code), ce)
}

type pgAuditSink struct {
	pool  *pgxpool.Pool
	clock c.Clock
}

func (a *pgAuditSink) Append(ctx context.Context, e c.AuditEvent) error {
	if e.ID == "" {
		e.ID = c.NewAuditID()
	}
	if e.At.IsZero() {
		e.At = a.clock.Now()
	}
	detail := truncateUTF8(e.Detail, c.MaxAuditDetail)
	_, err := a.pool.Exec(ctx, `
		INSERT INTO audit_events (id, at, kind, actor, on_behalf_of, task_id, machine_id, target_id, tool, tool_call_id, allowed, code, detail)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)`,
		string(e.ID), e.At.UTC(), string(e.Kind), e.Actor, string(e.OnBehalfOf),
		string(e.Task), string(e.Machine), string(e.Target), e.Tool, string(e.ToolCall),
		e.Allowed, string(e.Code), detail)
	if err != nil {
		return c.Errorf(c.CodeInternal, "append audit")
	}
	return nil
}

type pgGrantStore struct {
	pool  *pgxpool.Pool
	clock c.Clock
}

func (g *pgGrantStore) Issue(ctx context.Context, scope c.GrantScope, ttl time.Duration) (string, time.Time, error) {
	if !scope.Project.Valid() || !scope.Changeset.Valid() || scope.Target == "" {
		return "", time.Time{}, c.Errorf(c.CodeInvalidArgument, "invalid grant scope")
	}
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	var rnd [16]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		return "", time.Time{}, c.Errorf(c.CodeInternal, "generate grant")
	}
	raw := "grt_" + hex.EncodeToString(rnd[:])
	exp := g.clock.Now().Add(ttl).UTC()
	sum := sha256.Sum256([]byte(raw))
	if _, err := g.pool.Exec(ctx, `
		INSERT INTO grants (grant_hash, project_id, changeset_id, target_ref, approved_by, expires_at)
		VALUES ($1,$2,$3,$4,$5,$6)`,
		sum[:], string(scope.Project), string(scope.Changeset), scope.Target, string(scope.ApprovedBy), exp); err != nil {
		return "", time.Time{}, c.Errorf(c.CodeInternal, "store grant")
	}
	return raw, exp, nil
}

func (g *pgGrantStore) Consume(ctx context.Context, scope c.GrantScope, rawToken string) error {
	if rawToken == "" {
		return c.Errorf(c.CodeDenied, "promote requires an approval grant")
	}
	now := g.clock.Now().UTC()
	sum := sha256.Sum256([]byte(rawToken))
	tag, err := g.pool.Exec(ctx, `
		UPDATE grants SET consumed_at = $1
		WHERE grant_hash = $2 AND project_id = $3 AND changeset_id = $4 AND target_ref = $5
		  AND consumed_at IS NULL AND expires_at > $1`,
		now, sum[:], string(scope.Project), string(scope.Changeset), scope.Target)
	if err != nil {
		return c.Errorf(c.CodeInternal, "consume grant")
	}
	if tag.RowsAffected() == 0 {
		return c.Errorf(c.CodeDenied, "invalid or reused grant")
	}
	return nil
}

func ensureTestMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`); err != nil {
		return err
	}
	entries, err := fs.ReadDir(migrations.FS, ".")
	if err != nil {
		return err
	}
	var files []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".sql") {
			files = append(files, e.Name())
		}
	}
	sort.Strings(files)
	for _, name := range files {
		var applied bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, name).Scan(&applied); err != nil {
			return err
		}
		if applied {
			continue
		}
		if name == "0001_init.sql" {
			var exists bool
			if err := pool.QueryRow(ctx, `SELECT to_regclass('public.users') IS NOT NULL`).Scan(&exists); err != nil {
				return err
			}
			if exists {
				if _, err := pool.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1) ON CONFLICT DO NOTHING`, name); err != nil {
					return err
				}
				continue
			}
		}
		b, err := fs.ReadFile(migrations.FS, name)
		if err != nil {
			return err
		}
		if _, err := pool.Exec(ctx, string(b)); err != nil {
			return err
		}
		if _, err := pool.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1) ON CONFLICT DO NOTHING`, name); err != nil {
			return err
		}
	}
	return nil
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes]
}

func (a *restAPI) authorizeXferActor(r *http.Request) (actor c.User, caller *c.Machine, isAdmin bool, err error) {
	hdr := r.Header.Get("Authorization")
	if !strings.HasPrefix(hdr, "Bearer ") {
		return c.User{}, nil, false, c.Errorf(c.CodeUnauthenticated, "missing bearer token")
	}
	tok := strings.TrimSpace(strings.TrimPrefix(hdr, "Bearer "))
	if subtle.ConstantTimeCompare([]byte(tok), []byte(a.adminToken)) == 1 {
		return c.User{ID: "usr_admin", Name: "admin", Role: c.RoleAdmin}, nil, true, nil
	}
	if strings.HasPrefix(tok, "ut_") {
		u, uErr := a.dir.AuthenticateUser(r.Context(), tok)
		return u, nil, false, uErr
	}
	m, mErr := a.dir.AuthenticateMachine(r.Context(), tok)
	if mErr != nil {
		return c.User{}, nil, false, mErr
	}
	u, uErr := a.dir.User(r.Context(), m.Owner)
	if uErr != nil {
		return c.User{}, nil, false, uErr
	}
	if u.Disabled {
		return c.User{}, nil, false, c.Errorf(c.CodeDenied, "machine owner is disabled")
	}
	return u, &m, false, nil
}

func (a *restAPI) checkXferAccess(ctx context.Context, actor c.User, caller *c.Machine, isAdmin bool, targetID c.MachineID) error {
	target, err := a.dir.Machine(ctx, targetID)
	if err != nil {
		return err
	}
	if target.Revoked {
		return c.Errorf(c.CodeDenied, "machine %s is revoked", target.ID)
	}
	if caller != nil {
		var targetPolicy *c.PeerPolicyManifest
		p, pErr := a.dir.PeerPolicy(ctx, target.ID)
		if pErr == nil {
			targetPolicy = &p
		} else if !c.IsCode(pErr, c.CodeNotFound) {
			return pErr
		}
		rules, err := a.dir.PeerRules(ctx)
		if err != nil {
			return err
		}
		return c.AuthorizeTransferWithPolicy(*caller, target, actor, targetPolicy, rules, a.clock.Now())
	}
	if !isAdmin && !c.CanDispatch(actor, target) {
		return c.Errorf(c.CodeDenied, "user %s may not access machine %s", actor.ID, target.ID)
	}
	return nil
}

func (a *restAPI) xferCreate(w http.ResponseWriter, r *http.Request) {
	actor, caller, isAdmin, err := a.authorizeXferActor(r)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	var req c.CreateTransferRequest
	if err := decodeRESTJSON(r, &req); err != nil {
		writeRESTErr(w, err)
		return
	}
	if !isAdmin {
		req.CreatedBy = actor.ID
	}
	if caller != nil {
		if req.FromMachine == "" && req.ToMachine != "" {
			req.FromMachine = caller.ID
		}
		if req.ToMachine == "" && req.FromMachine != "" {
			req.ToMachine = caller.ID
		}
		if req.FromMachine == "" && req.ToMachine == "" {
			writeRESTErr(w, c.Errorf(c.CodeInvalidArgument, "from_machine or to_machine required"))
			return
		}
		other := req.ToMachine
		if other == "" || other == caller.ID {
			other = req.FromMachine
		}
		if err := a.checkXferAccess(r.Context(), actor, caller, isAdmin, other); err != nil {
			writeRESTErr(w, err)
			return
		}
	} else if !isAdmin {
		for _, mid := range []c.MachineID{req.FromMachine, req.ToMachine} {
			if mid == "" {
				continue
			}
			if err := a.checkXferAccess(r.Context(), actor, nil, false, mid); err != nil {
				writeRESTErr(w, err)
				return
			}
		}
	}
	resp, err := a.xfer.Create(r.Context(), req)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	writeRESTJSON(w, http.StatusOK, resp)
}

func (a *restAPI) xferList(w http.ResponseWriter, r *http.Request) {
	actor, _, isAdmin, err := a.authorizeXferActor(r)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	q := r.URL.Query()
	uid := c.UserID(strings.TrimSpace(q.Get("user")))
	if !isAdmin {
		uid = actor.ID
	}
	list, err := a.xfer.List(r.Context(), uid, c.MachineID(strings.TrimSpace(q.Get("machine"))))
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	writeRESTJSON(w, http.StatusOK, c.ListTransfersResponse{Transfers: list})
}

func (a *restAPI) xferDeliver(w http.ResponseWriter, r *http.Request) {
	actor, caller, isAdmin, err := a.authorizeXferActor(r)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	id := c.TransferID(r.PathValue("id"))
	var req c.TransferDeliverRequest
	if r.ContentLength != 0 {
		if err := decodeRESTJSON(r, &req); err != nil {
			writeRESTErr(w, err)
			return
		}
	}
	rec, err := a.xfer.Get(r.Context(), id)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	targetID := req.Machine
	if targetID == "" {
		targetID = rec.ToMachine
	}
	if err := a.checkXferAccess(r.Context(), actor, caller, isAdmin, targetID); err != nil {
		writeRESTErr(w, err)
		return
	}
	grant := req.Grant
	if grant == "" {
		grant = strings.TrimSpace(r.Header.Get(c.HeaderXferGrant))
	}
	if rec, err = a.xfer.VerifyGrant(r.Context(), id, "download", grant); err != nil {
		writeRESTErr(w, err)
		return
	}
	dst := req.DstPath
	if dst == "" {
		dst = rec.DstPath
	}
	if dst == "" {
		dst = rec.FileName
	}
	var callerID c.MachineID
	if caller != nil {
		callerID = caller.ID
	}
	done, err := a.broker.DispatchXferOffer(r.Context(), targetID, c.XferOffer{
		Transfer:       id,
		Direction:      "download",
		Path:           dst,
		Grant:          grant,
		ExpectedSHA256: rec.SHA256,
		ExpectedSize:   rec.Size,
		Caller:         callerID,
		OnBehalfOf:     actor.ID,
	})
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	if done.Error != nil {
		writeRESTErr(w, done.Error)
		return
	}
	_ = a.xfer.MarkDelivered(r.Context(), id)
	writeRESTJSON(w, http.StatusOK, done)
}

func (a *restAPI) xferFetch(w http.ResponseWriter, r *http.Request) {
	actor, caller, isAdmin, err := a.authorizeXferActor(r)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	id := c.TransferID(r.PathValue("id"))
	var req c.TransferFetchRequest
	if err := decodeRESTJSON(r, &req); err != nil {
		writeRESTErr(w, err)
		return
	}
	rec, err := a.xfer.Get(r.Context(), id)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	srcID := req.Machine
	if srcID == "" {
		srcID = rec.FromMachine
	}
	if srcID == "" || strings.TrimSpace(req.SrcPath) == "" {
		writeRESTErr(w, c.Errorf(c.CodeInvalidArgument, "source machine and src_path required"))
		return
	}
	if err := a.checkXferAccess(r.Context(), actor, caller, isAdmin, srcID); err != nil {
		writeRESTErr(w, err)
		return
	}
	grant := req.Grant
	if grant == "" {
		grant = strings.TrimSpace(r.Header.Get(c.HeaderXferGrant))
	}
	if _, err := a.xfer.VerifyGrant(r.Context(), id, "upload", grant); err != nil {
		writeRESTErr(w, err)
		return
	}
	var callerID c.MachineID
	if caller != nil {
		callerID = caller.ID
	}
	done, err := a.broker.DispatchXferOffer(r.Context(), srcID, c.XferOffer{
		Transfer:   id,
		Direction:  "upload",
		Path:       req.SrcPath,
		Grant:      grant,
		Caller:     callerID,
		OnBehalfOf: actor.ID,
	})
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	if done.Error != nil {
		writeRESTErr(w, done.Error)
		return
	}
	updated, err := a.xfer.Get(r.Context(), id)
	if err != nil {
		writeRESTErr(w, err)
		return
	}
	writeRESTJSON(w, http.StatusOK, updated)
}
