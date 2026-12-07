package main

import (
	"net/http"
	"strings"
	"unicode/utf8"

	c "github.com/Ackenieo/ssrconnecter/contracts"
)

func (a *apiServer) handleRenameMachine(w http.ResponseWriter, r *http.Request) {
	id := c.MachineID(r.PathValue("id"))
	if !id.Valid() {
		writeContractErr(w, c.Errorf(c.CodeInvalidArgument, "invalid machine id"))
		return
	}
	var req c.RenameMachineRequest
	if err := decodeJSON(r, &req); err != nil {
		writeContractErr(w, err)
		return
	}
	name := strings.TrimSpace(req.Name)
	if name == "" || utf8.RuneCountInString(name) > 80 {
		writeContractErr(w, c.Errorf(c.CodeInvalidArgument, "machine name must be 1 to 80 characters"))
		return
	}
	if err := a.dir.RenameMachine(r.Context(), id, name); err != nil {
		writeContractErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, c.OKResponse{OK: true})
}
