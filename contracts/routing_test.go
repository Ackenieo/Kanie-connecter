package contracts

import (
	"testing"
	"time"
)

func TestMachineAliasesAndResolution(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	m1 := Machine{ID: "mch_01", Name: "BLUEACHIEVE", CreatedAt: t0}
	m2 := Machine{ID: "mch_02", Name: "Ackenieo_PC", CreatedAt: t0.Add(time.Minute)}
	m3 := Machine{ID: "mch_03", Name: "ackenieo_TEce", CreatedAt: t0.Add(2 * time.Minute)}
	m4 := Machine{ID: "mch_04", Name: "1234", CreatedAt: t0.Add(3 * time.Minute)}
	mRev := Machine{ID: "mch_05", Name: "Ackenieo_Revoked", CreatedAt: t0, Revoked: true}

	aliases := AssignMachineAliases([]Machine{m3, mRev, m2, m4, m1})
	if len(aliases) != 4 {
		t.Fatalf("expected 4 active aliases, got %d", len(aliases))
	}
	want := map[MachineID]string{
		"mch_01": "bl",
		"mch_02": "ac1",
		"mch_03": "ac2",
		"mch_04": "40",
	}
	for _, a := range aliases {
		if a.Alias != want[a.Machine.ID] {
			t.Fatalf("machine %s alias = %q, want %q", a.Machine.ID, a.Alias, want[a.Machine.ID])
		}
	}

	if got, ok := ResolveMachineAlias(aliases, "BL1"); !ok || got.Machine.ID != "mch_01" {
		t.Fatalf("unique prefix+1 lookup failed: %+v ok=%v", got, ok)
	}
	if got, ok := ResolveMachineAlias(aliases, "AC2"); !ok || got.Machine.ID != "mch_03" {
		t.Fatalf("ac2 lookup failed: %+v ok=%v", got, ok)
	}
	if got, ok := ResolveMachineAlias(aliases, "mch_02"); !ok || got.Machine.ID != "mch_02" {
		t.Fatalf("id lookup failed: %+v ok=%v", got, ok)
	}
	if _, ok := ResolveMachineAlias(aliases, "ac"); ok {
		t.Fatalf("ambiguous prefix 'ac' should not resolve")
	}
}

func TestEffortAndCatalogSupport(t *testing.T) {
	for _, raw := range []string{"NONE", " low ", "Medium", "HIGH", "xhigh", "MAX"} {
		if _, ok := NormalizeEffort(raw); !ok {
			t.Fatalf("expected effort %q to be valid", raw)
		}
	}
	if _, ok := NormalizeEffort("turbo"); ok {
		t.Fatalf("unexpectedly accepted invalid effort")
	}

	m := Machine{
		Capabilities: []string{"ide:agyide", "cli:opencode"},
		ClientCatalog: []ClientCapability{
			{Client: "opencode", Available: true},
			{Client: "agyide", Available: false, Backend: "agy"},
		},
	}
	if !MachineSupportsClient(m, "opencode") {
		t.Fatalf("expected opencode supported")
	}
	if MachineSupportsClient(m, "agyide") {
		t.Fatalf("expected unavailable agyide in catalog to override ide cap")
	}
}
