package main

import (
	"context"
	"net/http"
	"strings"

	c "github.com/machine-mesh/mesh/contracts"
)

func (a *apiServer) handleXferHead(w http.ResponseWriter, r *http.Request) {
	if a.xfer == nil {
		writeContractErr(w, c.Errorf(c.CodeUnavailable, "file transfer service not configured"))
		return
	}
	a.xfer.HandleHead(w, r)
}

func (a *apiServer) handleXferPut(w http.ResponseWriter, r *http.Request) {
	if a.xfer == nil {
		writeContractErr(w, c.Errorf(c.CodeUnavailable, "file transfer service not configured"))
		return
	}
	a.xfer.HandlePut(w, r)
}

func (a *apiServer) handleXferGet(w http.ResponseWriter, r *http.Request) {
	if a.xfer == nil {
		writeContractErr(w, c.Errorf(c.CodeUnavailable, "file transfer service not configured"))
		return
	}
	a.xfer.HandleGet(w, r)
}

func (a *apiServer) authorizeTransferActor(r *http.Request) (actor c.User, caller *c.Machine, isAdmin bool, err error) {
	if a.isAdminRequest(r) {
		return c.User{ID: "usr_admin", Name: "admin", Role: c.RoleAdmin}, nil, true, nil
	}
	tok, ok := bearerToken(r.Header.Get("Authorization"))
	if !ok {
		return c.User{}, nil, false, c.Errorf(c.CodeUnauthenticated, "missing bearer token")
	}
	if strings.HasPrefix(tok, "ut_") {
		u, err := a.dir.AuthenticateUser(r.Context(), tok)
		return u, nil, false, err
	}
	m, err := a.dir.AuthenticateMachine(r.Context(), tok)
	if err != nil {
		return c.User{}, nil, false, err
	}
	u, err := a.dir.User(r.Context(), m.Owner)
	if err != nil {
		return c.User{}, nil, false, err
	}
	if u.Disabled {
		return c.User{}, nil, false, c.Errorf(c.CodeDenied, "machine owner is disabled")
	}
	return u, &m, false, nil
}

func (a *apiServer) checkPeerOrUserMachine(ctx context.Context, actor c.User, caller *c.Machine, isAdmin bool, targetID c.MachineID) error {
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

func (a *apiServer) handleXferCreate(w http.ResponseWriter, r *http.Request) {
	if a.xfer == nil {
		writeContractErr(w, c.Errorf(c.CodeUnavailable, "file transfer service not configured"))
		return
	}
	actor, caller, isAdmin, err := a.authorizeTransferActor(r)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	var req c.CreateTransferRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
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
			writeContractErr(w, c.Errorf(c.CodeInvalidArgument, "from_machine or to_machine required"))
			return
		}
		other := req.ToMachine
		if other == "" || other == caller.ID {
			other = req.FromMachine
		}
		if err := a.checkPeerOrUserMachine(r.Context(), actor, caller, isAdmin, other); err != nil {
			writeContractErr(w, err)
			return
		}
	} else if !isAdmin {
		for _, mid := range []c.MachineID{req.FromMachine, req.ToMachine} {
			if mid == "" {
				continue
			}
			if err := a.checkPeerOrUserMachine(r.Context(), actor, nil, false, mid); err != nil {
				writeContractErr(w, err)
				return
			}
		}
	}

	resp, err := a.xfer.Create(r.Context(), req)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (a *apiServer) handleXferList(w http.ResponseWriter, r *http.Request) {
	if a.xfer == nil {
		writeContractErr(w, c.Errorf(c.CodeUnavailable, "file transfer service not configured"))
		return
	}
	actor, _, isAdmin, err := a.authorizeTransferActor(r)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	q := r.URL.Query()
	uid := c.UserID(strings.TrimSpace(q.Get("user")))
	if !isAdmin {
		uid = actor.ID
	}
	list, err := a.xfer.List(r.Context(), uid, c.MachineID(strings.TrimSpace(q.Get("machine"))))
	if err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c.ListTransfersResponse{Transfers: list})
}

func (a *apiServer) handleXferDeliver(w http.ResponseWriter, r *http.Request) {
	if a.xfer == nil {
		writeContractErr(w, c.Errorf(c.CodeUnavailable, "file transfer service not configured"))
		return
	}
	actor, caller, isAdmin, err := a.authorizeTransferActor(r)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	id := c.TransferID(r.PathValue("id"))
	var req c.TransferDeliverRequest
	if r.ContentLength != 0 {
		if err := decodeJSON(r, &req); err != nil {
			writeContractErr(w, err)
			return
		}
	}

	rec, err := a.xfer.Get(r.Context(), id)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	targetID := req.Machine
	if targetID == "" {
		targetID = rec.ToMachine
	}
	if targetID == "" {
		writeContractErr(w, c.Errorf(c.CodeInvalidArgument, "target machine required"))
		return
	}
	if err := a.checkPeerOrUserMachine(r.Context(), actor, caller, isAdmin, targetID); err != nil {
		writeContractErr(w, err)
		return
	}

	grant := req.Grant
	if grant == "" {
		grant = strings.TrimSpace(r.Header.Get(c.HeaderXferGrant))
	}
	if rec, err = a.xfer.VerifyGrant(r.Context(), id, "download", grant); err != nil {
		writeContractErr(w, err)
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
		writeContractErr(w, err)
		return
	}
	if done.Error != nil {
		writeContractErr(w, done.Error)
		return
	}
	_ = a.xfer.MarkDelivered(r.Context(), id)
	writeJSON(w, http.StatusOK, done)
}

func (a *apiServer) handleXferFetch(w http.ResponseWriter, r *http.Request) {
	if a.xfer == nil {
		writeContractErr(w, c.Errorf(c.CodeUnavailable, "file transfer service not configured"))
		return
	}
	actor, caller, isAdmin, err := a.authorizeTransferActor(r)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	id := c.TransferID(r.PathValue("id"))
	var req c.TransferFetchRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}

	rec, err := a.xfer.Get(r.Context(), id)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	srcID := req.Machine
	if srcID == "" {
		srcID = rec.FromMachine
	}
	if srcID == "" || strings.TrimSpace(req.SrcPath) == "" {
		writeContractErr(w, c.Errorf(c.CodeInvalidArgument, "source machine and src_path required"))
		return
	}
	if err := a.checkPeerOrUserMachine(r.Context(), actor, caller, isAdmin, srcID); err != nil {
		writeContractErr(w, err)
		return
	}

	grant := req.Grant
	if grant == "" {
		grant = strings.TrimSpace(r.Header.Get(c.HeaderXferGrant))
	}
	if _, err := a.xfer.VerifyGrant(r.Context(), id, "upload", grant); err != nil {
		writeContractErr(w, err)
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
		writeContractErr(w, err)
		return
	}
	if done.Error != nil {
		writeContractErr(w, done.Error)
		return
	}
	updated, err := a.xfer.Get(r.Context(), id)
	if err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}
