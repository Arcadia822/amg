package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The fixture bundle below has the shape of the shipped one: the entrypoint
// imports a shared module by relative path, and that module imports a second
// shared module by relative path. Bun is the runtime the Harness uses, so
// importing the deployed entrypoint is the same resolution the target performs.
const fixtureDeployedIndex = `import { HINT } from "../shared/hints.js";
import { sseNames } from "../shared/endpoint.js";

console.log("deployed-bundle:" + HINT + ":" + sseNames(["ready", "notification"]));
`

const fixtureDeployedEndpoint = `import { joinNames } from "./sse.js";

export function sseNames(names: string[]): string {
	return joinNames(names);
}
`

const fixtureDeployedSse = `export function joinNames(names: string[]): string {
	return names.join("|");
}
`

const fixtureDeployedHints = `export const HINT = "hint";
`
const fixtureDeployedToolSpecs = `export const TOOL_SPECS = 1;
`
const fixtureDeployedTurnHold = `export const TURN_HOLD = 1;
`

// lookBun returns the installed Bun or skips the test. Only a real import of the
// deployed tree can prove the bundle is complete; counting files cannot.
func lookBun(t *testing.T) string {
	t.Helper()
	path, err := exec.LookPath("bun")
	if err != nil {
		t.Skip("bun is not installed; the deployed-bundle import check needs it")
	}
	return path
}

// TestDeployedExtensionBundleImportsAllSharedDependencies imports the entrypoint
// this provider actually deployed, from the deployed directory alone.
//
// This is the regression for the bundle that carried only the entrypoint and the
// hints module: the Harness then failed with `Cannot find module
// '../shared/endpoint.js'` imported from the deployed omp/index.ts, while local
// runs looked fine because extension discovery also loaded the repository copy.
func TestDeployedExtensionBundleImportsAllSharedDependencies(t *testing.T) {
	bun := lookBun(t)

	home := t.TempDir()
	t.Setenv("HOME", home)

	client := NewTernClient()
	target := TargetConfig{ID: RuntimeIDLocal}
	const sessionName = "test-deployed-import"
	bundle := ExtensionBundle{
		IndexContent:     []byte(fixtureDeployedIndex),
		HintsContent:     []byte(fixtureDeployedHints),
		EndpointContent:  []byte(fixtureDeployedEndpoint),
		SseContent:       []byte(fixtureDeployedSse),
		ToolSpecsContent: []byte(fixtureDeployedToolSpecs),
		TurnHoldContent:  []byte(fixtureDeployedTurnHold),
	}

	entrypoint, err := client.DeployExtension(context.Background(), target, sessionName, bundle)
	if err != nil {
		t.Fatalf("DeployExtension failed: %v", err)
	}

	// Bun resolves the relative specifiers from the entrypoint's own directory, and
	// the working directory is unrelated scratch space, so nothing of the provider's
	// working tree can satisfy an import the deployed tree is missing.
	runDeployedEntrypoint := func() (string, error) {
		cmd := exec.Command(bun, entrypoint)
		cmd.Dir = t.TempDir()
		out, err := cmd.CombinedOutput()
		return string(out), err
	}

	out, err := runDeployedEntrypoint()
	if err != nil {
		t.Fatalf("importing the deployed extension failed (%v):\n%s", err, out)
	}
	if !strings.Contains(out, "deployed-bundle:hint:ready|notification") {
		t.Fatalf("the deployed extension did not run its own imports; output:\n%s", out)
	}

	// The check has to be able to fail: dropping the file the shared endpoint
	// imports must break the same import, exactly as it broke on the target.
	ssePath := filepath.Join(filepath.Dir(entrypoint), "..", "shared", "sse.ts")
	if err := os.Remove(ssePath); err != nil {
		t.Fatalf("failed to remove the deployed shared/sse.ts: %v", err)
	}
	out, err = runDeployedEntrypoint()
	if err == nil {
		t.Fatalf("importing the deployed extension without shared/sse.ts must fail; output:\n%s", out)
	}
	if !strings.Contains(out, "sse") {
		t.Errorf("the failure does not name the missing module: %s", out)
	}
}

// TestShippedExtensionBundleResolvesAtItsDeployedLocation resolves the real,
// shipped bundle from the directory it was deployed into, so the bundle that
// actually ships is proven complete rather than a fixture that happens to be.
func TestShippedExtensionBundleResolvesAtItsDeployedLocation(t *testing.T) {
	bun := lookBun(t)

	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("AMG_OMP_EXTENSION_PATH", "")

	// The shipped bundle is validated while loading: a missing or empty dependency
	// fails here, before any session exists.
	bundle, err := loadExtensionContent()
	if err != nil {
		t.Fatalf("the shipped bundle must load: %v", err)
	}

	client := NewTernClient()
	target := TargetConfig{ID: RuntimeIDLocal}
	entrypoint, err := client.DeployExtension(context.Background(), target, "test-shipped-bundle", bundle)
	if err != nil {
		t.Fatalf("DeployExtension failed: %v", err)
	}

	// The Harness's own SDK packages stay external: they are installed by the
	// Harness, not shipped inside this bundle. Everything the extension imports from
	// its own tree has to resolve inside the deployed directory, and Bun fails the
	// build with `Could not resolve: "../shared/endpoint.js"` when it does not.
	outFile := filepath.Join(t.TempDir(), "deployed-bundle.js")
	cmd := exec.Command(bun, "build", entrypoint,
		"--target=bun",
		"--outfile="+outFile,
		"--external=@sinclair/typebox",
		"--external=@oh-my-pi/pi-coding-agent",
	)
	cmd.Dir = t.TempDir()
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the deployed shipped extension does not resolve (%v):\n%s", err, out)
	}

	// Positive marker: the endpoint's own `./sse.js` import was resolved out of the
	// deployed tree, not skipped.
	built, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("failed to read the resolved bundle: %v", err)
	}
	if !strings.Contains(string(built), "SseParser") {
		t.Errorf("the resolved bundle does not carry the shared SSE parser; shared/sse.ts was not resolved from the deployed directory")
	}
}
