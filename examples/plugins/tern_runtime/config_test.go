package main

import (
	"slices"
	"strings"
	"testing"
)

func TestTernSessionNameIsDerivedAndBounded(t *testing.T) {
	name, err := TernSessionName("rtreq_0123456789abcdef01234567")
	if err != nil {
		t.Fatalf("a plain request id should form a name: %v", err)
	}
	if name != "amg-rtreq_0123456789abcdef01234567" {
		t.Fatalf("unexpected session name %q", name)
	}
	if !ValidTernSessionName(name) {
		t.Fatalf("derived name %q is not accepted by ValidTernSessionName", name)
	}

	// Distinct ids must stay distinct: the name is an ownership key, not a hash.
	other, err := TernSessionName("rtreq_0123456789abcdef01234566")
	if err != nil {
		t.Fatalf("second request id should form a name: %v", err)
	}
	if other == name {
		t.Fatalf("distinct request ids collapsed to one session name %q", name)
	}

	invalid := []string{
		"",
		"   ",
		"-leading-dash",
		"has space",
		"has/slash",
		"quote'",
		"semi;colon",
		"dollar$sign",
		"..",
		strings.Repeat("a", 49),
	}
	for _, id := range invalid {
		if _, err := TernSessionName(id); err == nil {
			t.Errorf("request id %q must be refused, not turned into a session name", id)
		}
	}
}

func TestRuntimeIDsAreThisPluginsOwnFrozenIdentities(t *testing.T) {
	cfg := ProviderConfig{Targets: map[string]TargetConfig{
		RuntimeIDLocal:     {ID: RuntimeIDLocal},
		RuntimeIDTmuxLocal: {ID: RuntimeIDTmuxLocal, Backend: BackendTmux},
		RuntimeIDHostC1:    {ID: RuntimeIDHostC1},
		RuntimeIDBoxC1:     {ID: RuntimeIDBoxC1},
	}}
	provider := NewProvider(cfg, nil)

	// A runtime id is a durable snapshot key that survives plugin removal, so
	// reusing another provider's ids would reassign its snapshots.
	otherProviderIDs := map[string]bool{"local": true, "host-c1": true, "box-c1": true}
	seen := map[string]bool{}
	wantHarnesses := map[string][]string{
		RuntimeIDLocal:     {"omp", "codex", "agy"},
		RuntimeIDTmuxLocal: {"omp", "codex", "agy"},
		RuntimeIDHostC1:    {"omp"},
		RuntimeIDBoxC1:     {"omp"},
	}
	for _, spec := range provider.Runtimes() {
		if otherProviderIDs[spec.ID] {
			t.Errorf("runtime id %q belongs to another provider's frozen identities", spec.ID)
		}
		if seen[spec.ID] {
			t.Errorf("runtime id %q is declared twice", spec.ID)
		}
		seen[spec.ID] = true
		want, ok := wantHarnesses[spec.ID]
		if !ok {
			t.Errorf("runtime %q declares an unexpected harness set %v", spec.ID, spec.Harnesses)
		} else if !slices.Equal(spec.Harnesses, want) {
			t.Errorf("runtime %q must declare harnesses %v, got %v", spec.ID, want, spec.Harnesses)
		}
		if !spec.Enabled {
			t.Errorf("runtime %q must be enabled", spec.ID)
		}
	}

	for _, want := range []string{RuntimeIDLocal, RuntimeIDTmuxLocal, RuntimeIDHostC1, RuntimeIDBoxC1} {
		if !seen[want] {
			t.Errorf("runtime %q is not declared", want)
		}
	}
	if len(seen) != 4 {
		t.Errorf("expected exactly four runtimes, got %d", len(seen))
	}
}

func TestResolveGatewayURLFailsClosedForRemoteLoopback(t *testing.T) {
	cfg := ProviderConfig{Targets: map[string]TargetConfig{
		RuntimeIDLocal:  {ID: RuntimeIDLocal},
		RuntimeIDHostC1: {ID: RuntimeIDHostC1, SSHHost: "host-c1"},
		RuntimeIDBoxC1:  {ID: RuntimeIDBoxC1, SSHHost: "box-c1"},
	}}

	// A local target is the gateway's own machine: loopback is exactly right.
	if got, err := cfg.ResolveGatewayURL(RuntimeIDLocal, "http://127.0.0.1:60037"); err != nil || got != "http://127.0.0.1:60037" {
		t.Fatalf("local loopback should pass through unchanged, got %q err=%v", got, err)
	}

	for _, loopback := range []string{"http://127.0.0.1:60037", "http://localhost:60037", "http://[::1]:60037"} {
		if _, err := cfg.ResolveGatewayURL(RuntimeIDHostC1, loopback); err == nil {
			t.Errorf("remote target must fail closed on %q without an override", loopback)
		}
	}

	// A remote reachable address passes through as given.
	if got, err := cfg.ResolveGatewayURL(RuntimeIDHostC1, "http://100.90.73.69:56243"); err != nil || got != "http://100.90.73.69:56243" {
		t.Errorf("expected a reachable remote URL to pass through, got %q err=%v", got, err)
	}

	// An explicit per-target override is the operator saying what that host can
	// reach — including that host's own loopback, which is what an SSH reverse
	// mapping looks like from inside it.
	cfg.Targets[RuntimeIDBoxC1] = TargetConfig{
		ID: RuntimeIDBoxC1, SSHHost: "box-c1", GatewayURLOverride: "http://[::1]:59733",
	}
	if got, err := cfg.ResolveGatewayURL(RuntimeIDBoxC1, "http://127.0.0.1:60037"); err != nil || got != "http://[::1]:59733" {
		t.Errorf("expected the explicit override to win, got %q err=%v", got, err)
	}
}

func TestParseTargetEnvCarriesTargetLocalEnvironmentOnly(t *testing.T) {
	got, err := parseTargetEnv("AMG_TERN_TARGET_ENV_BOX_C1", "HTTP_PROXY=http://[::1]:60756\nNO_PROXY=localhost,127.0.0.1,::1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(got) != 2 || got[0] != [2]string{"HTTP_PROXY", "http://[::1]:60756"} || got[1] != [2]string{"NO_PROXY", "localhost,127.0.0.1,::1"} {
		t.Fatalf("unexpected pairs: %v", got)
	}

	if pairs, err := parseTargetEnv("X", "   "); err != nil || pairs != nil {
		t.Errorf("an empty value should produce no pairs, got %v err=%v", pairs, err)
	}

	// The AMG_ namespace is composed by this provider; a target configuration
	// that would redefine it is refused, and the value never appears in the
	// diagnostic because an environment commonly carries a credential.
	_, err = parseTargetEnv("AMG_TERN_TARGET_ENV_BOX_C1", "AMG_URL=http://elsewhere.invalid")
	if err == nil {
		t.Fatalf("an AMG_ key must be refused")
	}
	if strings.Contains(err.Error(), "elsewhere.invalid") {
		t.Errorf("error must not echo a configured value: %q", err.Error())
	}

	_, err = parseTargetEnv("AMG_TERN_TARGET_ENV_BOX_C1", "NO_PROXY=localhost\nBROKEN-ENTRY")
	if err == nil {
		t.Fatalf("a malformed entry must be refused")
	}
	if strings.Contains(err.Error(), "BROKEN-ENTRY") {
		t.Errorf("error must not echo the malformed entry: %q", err.Error())
	}
}
