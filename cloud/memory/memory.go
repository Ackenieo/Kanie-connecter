// Package memory implements contracts.Memory on Postgres using tsvector
// full-text search + pg_trgm (zero LLM / zero vector DB on the 2C2G cloud).
// Every entry may cite the SourceChangeset it was derived from.
//
// Owner: Memory Agent.
// Conformance gate: contracts/contracttest.RunMemory.
package memory

import (
	c "github.com/Ackenieo/ssrconnecter/contracts"
	"github.com/Ackenieo/ssrconnecter/contracts/fakes"
)

// NewInMemory returns the reference Memory store for P0 dev wiring.
// Memory Agent adds NewPostgres(pool, clock) in P1.
func NewInMemory(clock c.Clock) c.Memory {
	return fakes.NewMemory(clock)
}
