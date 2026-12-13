package main

import (
	"net/http"
	"strings"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func (a *apiServer) requireUser(next func(http.ResponseWriter, *http.Request, c.User)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tok, ok := bearerToken(r.Header.Get("Authorization"))
		if !ok {
			writeContractErr(w, c.Errorf(c.CodeUnauthenticated, "missing user bearer token"))
			return
		}
		user, err := a.dir.AuthenticateUser(r.Context(), tok)
		if err != nil {
			writeContractErr(w, err)
			return
		}
		next(w, r, user)
	}
}

func (a *apiServer) handleCreateUserToken(w http.ResponseWriter, r *http.Request) {
	uid := c.UserID(r.PathValue("id"))
	var req c.CreateUserTokenRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}
	info, raw, err := a.dir.CreateUserToken(r.Context(), uid, req.Name)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c.CreateUserTokenResponse{Token: info, RawToken: raw})
}

func (a *apiServer) handleListUserTokens(w http.ResponseWriter, r *http.Request) {
	uid := c.UserID(r.PathValue("id"))
	tokens, err := a.dir.ListUserTokens(r.Context(), uid)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c.ListUserTokensResponse{Tokens: tokens})
}

func (a *apiServer) handleRevokeUserToken(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := a.dir.RevokeUserToken(r.Context(), id); err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c.OKResponse{OK: true})
}

func (a *apiServer) handleUserMe(w http.ResponseWriter, _ *http.Request, user c.User) {
	writeJSON(w, http.StatusOK, user)
}

func (a *apiServer) handleUserMachines(w http.ResponseWriter, r *http.Request, user c.User) {
	machines, err := a.dir.Machines(r.Context())
	if err != nil {
		writeContractErr(w, err)
		return
	}
	out := make([]c.MachineStatus, 0, len(machines))
	b := a.broker.Broker()
	for _, m := range machines {
		if m.Revoked || !c.CanDispatch(user, m) {
			continue
		}
		out = append(out, c.MachineStatus{
			Machine: m,
			Online:  b != nil && b.Online(m.ID),
		})
	}
	writeJSON(w, http.StatusOK, c.ListMachinesResponse{Machines: out})
}

func (a *apiServer) handleUserSubmitTask(w http.ResponseWriter, r *http.Request, user c.User) {
	var req c.SubmitRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}
	// Never trust caller-supplied CreatedBy on user routes.
	req.CreatedBy = user.ID
	task, err := a.tasks.Submit(r.Context(), req)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	a.broker.NotifyOffer(r.Context(), task)
	writeJSON(w, http.StatusOK, task)
}

func (a *apiServer) handleUserTaskStatus(w http.ResponseWriter, r *http.Request, user c.User) {
	tid := c.TaskID(r.PathValue("id"))
	task, err := a.tasks.Get(r.Context(), tid)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	if task.CreatedBy != user.ID && user.Role != c.RoleAdmin {
		writeContractErr(w, c.Errorf(c.CodeDenied, "user %s may not view task %s", user.ID, tid))
		return
	}
	a.writeTaskStatus(w, r, task)
}

func (a *apiServer) handleUserCancelTask(w http.ResponseWriter, r *http.Request, user c.User) {
	tid := c.TaskID(r.PathValue("id"))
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

func (a *apiServer) handleConsoleAttach(w http.ResponseWriter, r *http.Request) {
	var actor c.User
	if a.isAdminRequest(r) {
		if uid := strings.TrimSpace(r.URL.Query().Get("user")); uid != "" {
			u, err := a.dir.User(r.Context(), c.UserID(uid))
			if err != nil {
				writeContractErr(w, err)
				return
			}
			actor = u
		} else {
			actor = c.User{ID: "usr_admin", Name: "admin", Role: c.RoleAdmin}
		}
	} else {
		tok, ok := bearerToken(r.Header.Get("Authorization"))
		if !ok {
			writeContractErr(w, c.Errorf(c.CodeUnauthenticated, "missing bearer token"))
			return
		}
		u, err := a.dir.AuthenticateUser(r.Context(), tok)
		if err != nil {
			writeContractErr(w, err)
			return
		}
		actor = u
	}
	a.broker.ServeConsoleAttach(w, r, actor)
}
