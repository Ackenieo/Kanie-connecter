// Package contracts is the single source of truth for every boundary in
// machine-mesh: IDs, wire messages, the task state machine, error codes,
// authorization policy, and the Go interfaces each module implements.
//
// Ownership: coordinator only. Changes require an RFC in docs/rfc.
//
// Rules for implementers:
//   - Cloud (meshd) and machine (meshagent) both import this package, so the
//     Go types here ARE the wire format. Do not redefine them elsewhere.
//   - Every interface has a conformance suite in contracts/contracttest.
//     A real implementation is only mergeable when its suite passes.
//   - Policy functions in policy.go are normative. Callers must use them,
//     not re-implement them.
package contracts
