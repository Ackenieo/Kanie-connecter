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

	"github.com/Ackenieo/ssrconnecter/cloud/broker"
	"github.com/Ackenieo/ssrconnecter/cloud/identity"
	"github.com/Ackenieo/ssrconnecter/cloud/vcs"
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/deploy/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

type restAPI struct {
	dir        identity.Service
	tasks      c.TaskService
	broker     *broker.Server
	vcs        *vcs.Server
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
	mux.HandleFunc("POST "+c.RouteAdminPeerRules, a.authAdmin(a.setPeerRule))
	mux.HandleFunc("POST "+c.RouteAdminMachineRev, a.authAdmin(a.revokeMachine))
	mux.HandleFunc("POST "+c.RouteTasks, a.authAdmin(a.submitTask))
	mux.HandleFunc("GET "+c.RouteTaskByID, a.authAdmin(a.taskStatus))
	mux.HandleFunc("POST "+c.RouteTaskCancel, a.authAdmin(a.cancelTask))
	mux.HandleFunc("POST "+c.RouteProjectMilestones, a.authAdmin(a.tagMilestone))
	mux.HandleFunc("POST "+c.RouteProjectPromote, a.authAdmin(a.promote))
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

func (a *restAPI) setPeerRule(w http.ResponseWriter, r *http.Request) {
	var rule c.PeerRule
	if err := decodeRESTJSON(r, &rule); err != nil {
		writeRESTErr(w, err)
		return
	}
	if err := a.dir.SetPeerRule(r.Context(), rule); err != nil {
		writeRESTErr(w, err)
		return
	}
	writeRESTJSON(w, http.StatusOK, c.OKResponse{OK: true})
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
