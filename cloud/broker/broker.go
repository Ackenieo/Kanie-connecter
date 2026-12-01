// Package broker manages outbound-only machine WebSocket sessions
// (GET /v1/machine/connect), heartbeats, task offer fan-out, authorized
// cross-machine tool routing (mesh_machine_call), and the emergency kill switch.
//
// Owner: Broker Agent (cloud/identity + cloud/broker).
// Memory budget on 2C2G: <= 50 MiB at 100 connected machines.
package broker

import (
	"net/http"

	c "github.com/machine-mesh/mesh/contracts"
)

// Deps bundles the collaborators injected by cmd/meshd.
type Deps struct {
	Dir   c.Directory
	Tasks c.TaskService
	Mem   c.Memory
	Audit c.AuditSink
	Clock c.Clock
}

// Server wraps a contracts.Broker and exposes the machine WebSocket endpoint.
type Server struct {
	deps   Deps
	router c.Broker
}

func NewServer(deps Deps, router c.Broker) *Server {
	return &Server{deps: deps, router: router}
}

func (s *Server) Broker() c.Broker { return s.router }

// RegisterRoutes mounts /v1/machine/connect on mux. P1 Broker Agent replaces
// the placeholder response with the WebSocket upgrade + Envelope loop.
func (s *Server) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/machine/connect", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "P1 TODO: WebSocket upgrade (cloud/broker)", http.StatusNotImplemented)
	})
}
