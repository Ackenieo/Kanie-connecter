// Package identity implements contracts.Directory and contracts.DirectoryAdmin
// backed by Postgres (users, roles, single-use Telegram /bind codes, machine
// bearer tokens, peer ACL rules, and machine revocation).
//
// Owner: Broker Agent (cloud/identity + cloud/broker).
// Conformance gate: contracts/contracttest.RunDirectory.
package identity

import (
	"time"

	c "github.com/machine-mesh/mesh/contracts"
	"github.com/machine-mesh/mesh/contracts/fakes"
)

// BindCodeTTL is the validity window of a one-time /bind code.
const BindCodeTTL = 10 * time.Minute

// Config configures the Postgres-backed directory store.
type Config struct {
	DSN string
}

// Service combines read, admin, and edge peer-policy directory contracts.
type Service interface {
	c.Directory
	c.DirectoryAdmin
	c.PeerPolicyStore
	c.UserTokenStore
	c.RoutingStore
}

// NewInMemory returns the reference in-memory directory for local dev and P0
// wiring. Broker Agent adds NewPostgres(cfg) in P1.
func NewInMemory() Service {
	return fakes.NewDirectory()
}
