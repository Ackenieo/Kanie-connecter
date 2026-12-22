package contracts

import (
	"crypto/ed25519"
	"crypto/rand"
	"testing"
	"time"
)

func TestSelectPunchStrategy(t *testing.T) {
	tests := []struct {
		name    string
		a, b    NatType
		sameLAN bool
		want    PunchStrategy
	}{
		{"same lan overrides symmetric", NatSymmetric, NatSymmetric, true, StrategyLANDirect},
		{"cone + cone", NatCone, NatCone, false, StrategyDirectExchange},
		{"open + cone", NatOpen, NatCone, false, StrategyDirectExchange},
		{"cone + symmetric", NatCone, NatSymmetric, false, StrategyPortPrediction},
		{"symmetric + open", NatSymmetric, NatOpen, false, StrategyPortPrediction},
		{"symmetric + symmetric skips", NatSymmetric, NatSymmetric, false, StrategySkip},
		{"unknown skips", NatUnknown, NatCone, false, StrategySkip},
		{"empty skips", "", NatOpen, false, StrategySkip},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := SelectPunchStrategy(tc.a, tc.b, tc.sameLAN); got != tc.want {
				t.Fatalf("SelectPunchStrategy(%q, %q, %v) = %q, want %q", tc.a, tc.b, tc.sameLAN, got, tc.want)
			}
		})
	}
}

func TestPeerTicketSignAndVerify(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	tk := PeerTicket{
		TicketID:          "tk_1",
		IssuerKeyID:       "k_1",
		FromMachine:       NewMachineID(),
		ToMachine:         NewMachineID(),
		OnBehalfOf:        NewUserID(),
		PeerCertSHA256:    "abcdef",
		AllowedTools:      []string{"console_exec", "agent_list"},
		AllowFileTransfer: true,
		IssuedAt:          now,
		ExpiresAt:         now.Add(10 * time.Minute),
	}
	signed, err := SignPeerTicket(priv, tk)
	if err != nil {
		t.Fatalf("SignPeerTicket: %v", err)
	}
	if err := VerifyPeerTicket(pub, signed, now.Add(time.Minute)); err != nil {
		t.Fatalf("VerifyPeerTicket valid failed: %v", err)
	}
	if !signed.AllowsTool("console_exec") || signed.AllowsTool("console_open") {
		t.Fatalf("unexpected AllowsTool result")
	}
	if err := VerifyPeerTicket(pub, signed, now.Add(11*time.Minute)); !IsCode(err, CodeUnauthenticated) {
		t.Fatalf("expected unauthenticated on expiry, got %v", err)
	}
	tampered := signed
	tampered.AllowConsole = true
	if err := VerifyPeerTicket(pub, tampered, now.Add(time.Minute)); !IsCode(err, CodeUnauthenticated) {
		t.Fatalf("expected unauthenticated on tamper, got %v", err)
	}
}

func TestNewTunnelAndIMSessionIDs(t *testing.T) {
	tid := NewTunnelID()
	if !tid.Valid() {
		t.Fatalf("invalid TunnelID: %q", tid)
	}
	sid := NewIMSessionID()
	if !sid.Valid() {
		t.Fatalf("invalid IMSessionID: %q", sid)
	}
}
