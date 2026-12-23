package contracts

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"
	"time"
)

// PeerPolicyVersion is the current canonical version for signed edge peer policies.
const (
	PeerPolicyVersion             = 1
	MaxPeerPolicyEntries          = 256
	MaxPeerPolicyToolsPerEntry    = 64
	MaxPeerPolicyDeniedCommands   = 64
	MaxPeerPolicyCommandPrefixLen = 128
	MaxPeerPolicyBytes            = 32 << 10

	peerPolicyDomainPrefix = "machine-mesh:peer-policy:v1\n"
	helloKeyProofPrefix    = "machine-mesh:hello-key:v1:"
)

// PeerPolicyEntry declares the tools caller From may invoke on the signing target machine.
// An empty Tools slice explicitly denies From (overriding AllowSameOwner).
// DeniedCommands adds caller-specific command prefix blocks on top of manifest-level DeniedCommands.
type PeerPolicyEntry struct {
	From           MachineID  `json:"from"`
	Tools          []string   `json:"tools"`
	DeniedCommands []string   `json:"denied_commands,omitempty"`
	ExpiresAt      *time.Time `json:"expires_at,omitempty"`
}

// PeerPolicyManifest is a target-machine-signed Ed25519 authorization list.
// Only the holder of Machine's local private key can create or update this policy.
type PeerPolicyManifest struct {
	Version        int               `json:"version"`
	Machine        MachineID         `json:"machine"`
	PubKey         []byte            `json:"pub_key"`
	Revision       uint64            `json:"revision"`
	AllowSameOwner bool              `json:"allow_same_owner"`
	DeniedCommands []string          `json:"denied_commands,omitempty"`
	Rules          []PeerPolicyEntry `json:"rules"`
	IssuedAt       time.Time         `json:"issued_at"`
	Signature      []byte            `json:"signature,omitempty"`
}

type canonicalPeerPolicyEntry struct {
	From           MachineID `json:"from"`
	Tools          []string  `json:"tools"`
	DeniedCommands []string  `json:"denied_commands,omitempty"`
	ExpiresAt      *int64    `json:"expires_at,omitempty"`
}

type canonicalPeerPolicyPayload struct {
	Version        int                        `json:"version"`
	Machine        MachineID                  `json:"machine"`
	PubKey         string                     `json:"pub_key"`
	Revision       uint64                     `json:"revision"`
	AllowSameOwner bool                       `json:"allow_same_owner"`
	DeniedCommands []string                   `json:"denied_commands,omitempty"`
	Rules          []canonicalPeerPolicyEntry `json:"rules"`
	IssuedAt       int64                      `json:"issued_at"`
}

// SignMachineKeyProof signs the domain-separated proof-of-possession message for priv.
func SignMachineKeyProof(priv ed25519.PrivateKey) []byte {
	if len(priv) != ed25519.PrivateKeySize {
		return nil
	}
	pub := priv.Public().(ed25519.PublicKey)
	msg := make([]byte, 0, len(helloKeyProofPrefix)+len(pub))
	msg = append(msg, helloKeyProofPrefix...)
	msg = append(msg, pub...)
	return ed25519.Sign(priv, msg)
}

// VerifyMachineKeyProof checks that proof was produced by the private key matching pub.
func VerifyMachineKeyProof(pub ed25519.PublicKey, proof []byte) error {
	if len(pub) != ed25519.PublicKeySize {
		return Errorf(CodeUnauthenticated, "invalid machine ed25519 public key")
	}
	if len(proof) != ed25519.SignatureSize {
		return Errorf(CodeUnauthenticated, "missing or invalid machine key proof")
	}
	msg := make([]byte, 0, len(helloKeyProofPrefix)+len(pub))
	msg = append(msg, helloKeyProofPrefix...)
	msg = append(msg, pub...)
	if !ed25519.Verify(pub, msg, proof) {
		return Errorf(CodeUnauthenticated, "machine key proof signature mismatch")
	}
	return nil
}

// PubKeyFingerprint returns a short lowercase hex SHA-256 fingerprint of pub.
func PubKeyFingerprint(pub []byte) string {
	if len(pub) == 0 {
		return ""
	}
	sum := sha256.Sum256(pub)
	return hex.EncodeToString(sum[:8])
}

// normalizeDeniedCommands validates, collapses whitespace, lowercases, sorts, and deduplicates command prefixes.
func normalizeDeniedCommands(in []string) ([]string, error) {
	if len(in) == 0 {
		return nil, nil
	}
	if len(in) > MaxPeerPolicyDeniedCommands {
		return nil, Errorf(CodeInvalidArgument, "peer policy exceeds max denied commands (%d)", MaxPeerPolicyDeniedCommands)
	}
	out := make([]string, 0, len(in))
	for _, raw := range in {
		norm := strings.ToLower(strings.Join(strings.Fields(raw), " "))
		if norm == "" {
			return nil, Errorf(CodeInvalidArgument, "peer policy contains empty denied command prefix")
		}
		if len(norm) > MaxPeerPolicyCommandPrefixLen {
			return nil, Errorf(CodeInvalidArgument, "denied command prefix exceeds %d bytes", MaxPeerPolicyCommandPrefixLen)
		}
		out = append(out, norm)
	}
	slices.Sort(out)
	out = slices.Compact(out)
	return out, nil
}

// normalizePeerPolicyRules validates, sorts, and deduplicates policy entries, tools, and denied commands.
func normalizePeerPolicyRules(in []PeerPolicyEntry) ([]PeerPolicyEntry, error) {
	if len(in) > MaxPeerPolicyEntries {
		return nil, Errorf(CodeInvalidArgument, "peer policy exceeds max entries (%d)", MaxPeerPolicyEntries)
	}
	seenFrom := make(map[MachineID]bool, len(in))
	out := make([]PeerPolicyEntry, 0, len(in))
	for _, entry := range in {
		from := MachineID(strings.TrimSpace(string(entry.From)))
		if from == "" {
			return nil, Errorf(CodeInvalidArgument, "peer policy rule missing from machine")
		}
		if seenFrom[from] {
			return nil, Errorf(CodeInvalidArgument, "duplicate peer policy entry for %s", from)
		}
		seenFrom[from] = true

		if len(entry.Tools) > MaxPeerPolicyToolsPerEntry {
			return nil, Errorf(CodeInvalidArgument, "peer policy entry %s exceeds max tools (%d)", from, MaxPeerPolicyToolsPerEntry)
		}
		tools := make([]string, 0, len(entry.Tools))
		for _, rawTool := range entry.Tools {
			tool := strings.TrimSpace(rawTool)
			if tool == "" {
				return nil, Errorf(CodeInvalidArgument, "peer policy entry %s contains empty tool name", from)
			}
			tools = append(tools, tool)
		}
		slices.Sort(tools)
		tools = slices.Compact(tools)

		denied, err := normalizeDeniedCommands(entry.DeniedCommands)
		if err != nil {
			return nil, err
		}

		var exp *time.Time
		if entry.ExpiresAt != nil && !entry.ExpiresAt.IsZero() {
			t := entry.ExpiresAt.UTC().Truncate(time.Second)
			exp = &t
		}
		out = append(out, PeerPolicyEntry{
			From:           from,
			Tools:          tools,
			DeniedCommands: denied,
			ExpiresAt:      exp,
		})
	}
	slices.SortFunc(out, func(a, b PeerPolicyEntry) int {
		return strings.Compare(string(a.From), string(b.From))
	})
	return out, nil
}

// CanonicalBytes validates and deterministically encodes the unsigned manifest fields.
func (m PeerPolicyManifest) CanonicalBytes() ([]byte, error) {
	if m.Version != PeerPolicyVersion {
		return nil, Errorf(CodeInvalidArgument, "unsupported peer policy version %d", m.Version)
	}
	if strings.TrimSpace(string(m.Machine)) == "" {
		return nil, Errorf(CodeInvalidArgument, "peer policy missing machine id")
	}
	if len(m.PubKey) != ed25519.PublicKeySize {
		return nil, Errorf(CodeUnauthenticated, "peer policy invalid ed25519 public key")
	}
	if m.Revision < 1 {
		return nil, Errorf(CodeInvalidArgument, "peer policy revision must be >= 1")
	}
	globalDenied, err := normalizeDeniedCommands(m.DeniedCommands)
	if err != nil {
		return nil, err
	}
	norm, err := normalizePeerPolicyRules(m.Rules)
	if err != nil {
		return nil, err
	}
	rules := make([]canonicalPeerPolicyEntry, 0, len(norm))
	for _, r := range norm {
		tools := r.Tools
		if tools == nil {
			tools = []string{}
		}
		var expUnix *int64
		if r.ExpiresAt != nil {
			u := r.ExpiresAt.UTC().Unix()
			expUnix = &u
		}
		rules = append(rules, canonicalPeerPolicyEntry{
			From:           r.From,
			Tools:          tools,
			DeniedCommands: r.DeniedCommands,
			ExpiresAt:      expUnix,
		})
	}
	body, err := json.Marshal(canonicalPeerPolicyPayload{
		Version:        m.Version,
		Machine:        m.Machine,
		PubKey:         hex.EncodeToString(m.PubKey),
		Revision:       m.Revision,
		AllowSameOwner: m.AllowSameOwner,
		DeniedCommands: globalDenied,
		Rules:          rules,
		IssuedAt:       m.IssuedAt.UTC().Unix(),
	})
	if err != nil {
		return nil, Errorf(CodeInternal, "encode peer policy: %v", err)
	}
	out := make([]byte, 0, len(peerPolicyDomainPrefix)+len(body))
	out = append(out, peerPolicyDomainPrefix...)
	out = append(out, body...)
	if len(out) > MaxPeerPolicyBytes {
		return nil, Errorf(CodeInvalidArgument, "peer policy exceeds max size (%d bytes)", MaxPeerPolicyBytes)
	}
	return out, nil
}

// SignPeerPolicy normalizes m, sets Version and PubKey from priv, and attaches an Ed25519 signature.
func SignPeerPolicy(priv ed25519.PrivateKey, m PeerPolicyManifest) (PeerPolicyManifest, error) {
	if len(priv) != ed25519.PrivateKeySize {
		return PeerPolicyManifest{}, Errorf(CodeUnauthenticated, "invalid ed25519 signing key")
	}
	globalDenied, err := normalizeDeniedCommands(m.DeniedCommands)
	if err != nil {
		return PeerPolicyManifest{}, err
	}
	norm, err := normalizePeerPolicyRules(m.Rules)
	if err != nil {
		return PeerPolicyManifest{}, err
	}
	pub := priv.Public().(ed25519.PublicKey)
	out := PeerPolicyManifest{
		Version:        PeerPolicyVersion,
		Machine:        MachineID(strings.TrimSpace(string(m.Machine))),
		PubKey:         slices.Clone(pub),
		Revision:       m.Revision,
		AllowSameOwner: m.AllowSameOwner,
		DeniedCommands: globalDenied,
		Rules:          norm,
		IssuedAt:       m.IssuedAt.UTC().Truncate(time.Second),
	}
	raw, err := out.CanonicalBytes()
	if err != nil {
		return PeerPolicyManifest{}, err
	}
	out.Signature = ed25519.Sign(priv, raw)
	return out, nil
}

// VerifyPeerPolicy checks canonical validity, machine/pubkey pinning, minimum revision, and signature.
func VerifyPeerPolicy(m PeerPolicyManifest, expectedMachine MachineID, pinnedPub ed25519.PublicKey, minRevision uint64) error {
	raw, err := m.CanonicalBytes()
	if err != nil {
		return err
	}
	if expectedMachine != "" && m.Machine != expectedMachine {
		return Errorf(CodeDenied, "peer policy machine %s does not match expected %s", m.Machine, expectedMachine)
	}
	if len(pinnedPub) > 0 {
		if len(pinnedPub) != ed25519.PublicKeySize {
			return Errorf(CodeUnauthenticated, "invalid pinned public key")
		}
		if !bytes.Equal(m.PubKey, pinnedPub) {
			return Errorf(CodeUnauthenticated, "peer policy public key mismatch for %s", m.Machine)
		}
	}
	if m.Revision < minRevision {
		return Errorf(CodeConflict, "peer policy revision rollback for %s: got %d < %d", m.Machine, m.Revision, minRevision)
	}
	if len(m.Signature) != ed25519.SignatureSize {
		return Errorf(CodeUnauthenticated, "missing or invalid peer policy signature")
	}
	if !ed25519.Verify(ed25519.PublicKey(m.PubKey), raw, m.Signature) {
		return Errorf(CodeUnauthenticated, "peer policy signature mismatch for %s", m.Machine)
	}
	return nil
}

// EqualPeerPolicy reports whether a and b have identical canonical payloads and signatures.
func EqualPeerPolicy(a, b PeerPolicyManifest) bool {
	rawA, errA := a.CanonicalBytes()
	rawB, errB := b.CanonicalBytes()
	if errA != nil || errB != nil {
		return false
	}
	return bytes.Equal(rawA, rawB) && bytes.Equal(a.Signature, b.Signature)
}

// ClonePeerPolicy returns a deep copy of m.
func ClonePeerPolicy(m PeerPolicyManifest) PeerPolicyManifest {
	cp := m
	cp.PubKey = slices.Clone(m.PubKey)
	cp.Signature = slices.Clone(m.Signature)
	cp.DeniedCommands = slices.Clone(m.DeniedCommands)
	cp.Rules = make([]PeerPolicyEntry, len(m.Rules))
	for i, r := range m.Rules {
		var exp *time.Time
		if r.ExpiresAt != nil {
			t := r.ExpiresAt.UTC()
			exp = &t
		}
		cp.Rules[i] = PeerPolicyEntry{
			From:           r.From,
			Tools:          slices.Clone(r.Tools),
			DeniedCommands: slices.Clone(r.DeniedCommands),
			ExpiresAt:      exp,
		}
	}
	return cp
}

// EvaluatePeerPolicy enforces target's signed manifest against caller and tool.
// Explicit entries override AllowSameOwner (including empty Tools to block a peer).
func EvaluatePeerPolicy(caller, target Machine, manifest *PeerPolicyManifest, tool string, now time.Time) bool {
	if caller.ID == target.ID {
		return true
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if manifest != nil {
		if manifest.Machine != target.ID {
			return false
		}
		for _, r := range manifest.Rules {
			if r.From != caller.ID {
				continue
			}
			if r.ExpiresAt != nil && now.UTC().After(r.ExpiresAt.UTC()) {
				return false
			}
			return slices.Contains(r.Tools, "*") || slices.Contains(r.Tools, tool)
		}
		return manifest.AllowSameOwner && caller.Owner != "" && caller.Owner == target.Owner
	}
	return caller.Owner != "" && caller.Owner == target.Owner
}

// PeerReachableWithPolicy evaluates manifest if present, otherwise falls back to legacy rules.
func PeerReachableWithPolicy(caller, target Machine, manifest *PeerPolicyManifest, fallbackRules []PeerRule, tool string, now time.Time) bool {
	if manifest != nil {
		return EvaluatePeerPolicy(caller, target, manifest, tool, now)
	}
	return PeerReachable(caller, target, fallbackRules, tool)
}

// ActivePeerRules projects non-expired positive rules into legacy PeerRule form.
func (m PeerPolicyManifest) ActivePeerRules(now time.Time) []PeerRule {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	var out []PeerRule
	for _, r := range m.Rules {
		if len(r.Tools) == 0 {
			continue
		}
		if r.ExpiresAt != nil && now.UTC().After(r.ExpiresAt.UTC()) {
			continue
		}
		out = append(out, PeerRule{
			From:  r.From,
			To:    m.Machine,
			Tools: slices.Clone(r.Tools),
		})
	}
	return out
}

// AllowsPeerAny reports whether caller holds at least one non-expired permission on m.Machine.
func (m PeerPolicyManifest) AllowsPeerAny(caller MachineID, sameOwner bool, now time.Time) bool {
	if caller == m.Machine {
		return true
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	for _, r := range m.Rules {
		if r.From != caller {
			continue
		}
		if r.ExpiresAt != nil && now.UTC().After(r.ExpiresAt.UTC()) {
			return false
		}
		return len(r.Tools) > 0
	}
	return m.AllowSameOwner && sameOwner
}

// DeniedCommandsFor returns the merged global and caller-specific command prefix blacklist.
func (m PeerPolicyManifest) DeniedCommandsFor(caller MachineID) []string {
	var out []string
	out = append(out, m.DeniedCommands...)
	for _, r := range m.Rules {
		if r.From == caller {
			out = append(out, r.DeniedCommands...)
			break
		}
	}
	if len(out) == 0 {
		return nil
	}
	norm, err := normalizeDeniedCommands(out)
	if err != nil {
		return out
	}
	return norm
}

// EvaluatePeerCommand checks whether command violates target's signed command prefix blacklist for caller.
// Self calls (caller == target) are never restricted by the peer command blacklist.
func EvaluatePeerCommand(caller, target MachineID, manifest *PeerPolicyManifest, command string) (matchedPrefix string, blocked bool) {
	if caller == "" || caller == target || manifest == nil {
		return "", false
	}
	return MatchDeniedCommandPrefix(command, manifest.DeniedCommandsFor(caller))
}

// MatchDeniedCommandPrefix checks command (and each shell-separated segment) against denied prefixes
// using case-insensitive, whitespace-collapsed, boundary-aware prefix matching.
func MatchDeniedCommandPrefix(command string, denied []string) (matchedPrefix string, blocked bool) {
	if len(denied) == 0 || strings.TrimSpace(command) == "" {
		return "", false
	}
	normPrefixes := make([]string, 0, len(denied))
	for _, raw := range denied {
		if p := strings.ToLower(strings.Join(strings.Fields(raw), " ")); p != "" {
			normPrefixes = append(normPrefixes, p)
		}
	}
	if len(normPrefixes) == 0 {
		return "", false
	}
	for _, seg := range splitShellCommandSegments(command) {
		normSeg := strings.ToLower(strings.Join(strings.Fields(seg), " "))
		for _, prefix := range normPrefixes {
			if hasCommandPrefix(normSeg, prefix) {
				return prefix, true
			}
		}
	}
	return "", false
}

func splitShellCommandSegments(cmd string) []string {
	var segs []string
	var cur strings.Builder
	flush := func() {
		if s := strings.TrimSpace(cur.String()); s != "" {
			segs = append(segs, s)
		}
		cur.Reset()
	}
	for i := 0; i < len(cmd); i++ {
		switch cmd[i] {
		case ';', '|', '&', '\n', '\r':
			flush()
		default:
			cur.WriteByte(cmd[i])
		}
	}
	flush()
	return segs
}

func hasCommandPrefix(normSeg, normPrefix string) bool {
	if !strings.HasPrefix(normSeg, normPrefix) {
		return false
	}
	if len(normSeg) == len(normPrefix) {
		return true
	}
	return isCommandBoundary(normSeg[len(normPrefix)])
}

func isCommandBoundary(b byte) bool {
	switch b {
	case ' ', '\t', '\r', '\n', ';', '|', '&', '/', '\\', '(', ')', '"', '\'', '=', ',':
		return true
	default:
		return false
	}
}
