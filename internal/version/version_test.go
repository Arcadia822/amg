package version

import (
	"testing"
)

func TestVersionGet(t *testing.T) {
	v := Get()
	if v == "" {
		t.Fatalf("expected non-empty version, got empty string")
	}
	t.Logf("running version: %s", v)
}

func TestVersionExplicitOverride(t *testing.T) {
	orig := Version
	defer func() { Version = orig }()

	Version = "v1.2.3-test"
	if got := Get(); got != "v1.2.3-test" {
		t.Fatalf("Get() = %q, want %q", got, "v1.2.3-test")
	}
}
