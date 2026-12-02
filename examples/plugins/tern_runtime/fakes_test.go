package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fakeArgSeparator ends one recorded argument in the stand-in CLI's log, so a
// multi-line argument can never be mistaken for an invocation boundary.
const fakeArgSeparator = "\x1e"

// writeScript materialises one executable /bin/sh script.
func writeScript(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatalf("failed to write script %s: %v", path, err)
	}
	return path
}

// fakeTernOptions describe the stand-in native Tern CLI.
type fakeTernOptions struct {
	// Listing is what `ls --json` prints.
	Listing string
	// Tree is what `inspect --json` prints.
	Tree string
	// Create is what `new …` prints on success.
	Create string
	// NewBody replaces the whole `new` branch with the given shell statements,
	// for a create that stalls or fails.
	NewBody string
	// CreatedMarker makes the stand-in behave like a real target: until `new` has
	// run, `ls --json` reports no session, and after it the stand-in marks that
	// file and reports the listing. Without it a create would collide with the
	// session its own fixture already describes.
	CreatedMarker string
	// Capture replaces the `capture` branch with the given shell statements, so a
	// test can script what a pane shows over time (a starting TUI, then the
	// composer, then the typed text). The default prints the ComposerText.
	CaptureBody string
	// ComposerText is what a default `capture` prints: the pane's visible text.
	ComposerText string
}

// writeFakeTern writes a stand-in for the native CLI that answers the commands
// this provider issues, and records every invocation in $FAKE_TERN_LOG.
func writeFakeTern(t *testing.T, opts fakeTernOptions) string {
	t.Helper()

	newBranch := "\tcat <<'AMG_EOF'\n" + opts.Create + "\nAMG_EOF\n"
	if opts.NewBody != "" {
		newBranch = opts.NewBody
	}

	lsBranch := "\tcat <<'AMG_EOF'\n" + opts.Listing + "\nAMG_EOF\n"
	if opts.CreatedMarker != "" {
		marker := shellQuote(opts.CreatedMarker)
		newBranch = "\t: > " + marker + "\n" + newBranch
		lsBranch = "\tif [ -f " + marker + " ]; then\n" +
			"\t\tcat <<'AMG_EOF'\n" + opts.Listing + "\nAMG_EOF\n" +
			"\telse\n\t\techo '{\"sessions\":[],\"detached\":[]}'\n\tfi\n"
	}

	captureBranch := "\techo " + shellQuote(opts.ComposerText) + "\n"
	if opts.CaptureBody != "" {
		captureBranch = opts.CaptureBody
	}

	body := `#!/bin/sh
if [ -n "$FAKE_TERN_LOG" ]; then
	printf '%s\036' "$@" >> "$FAKE_TERN_LOG"
	printf '\n' >> "$FAKE_TERN_LOG"
fi
case "$1" in
--version)
	echo "tern 9.9.9 (fake)"
	;;
ls)
` + lsBranch + `	;;
inspect)
	cat <<'AMG_EOF'
` + opts.Tree + `
AMG_EOF
	;;
new)
` + newBranch + `	;;
capture)
` + captureBranch + `	;;
send)
	# Recorded by the invocation log above; nothing to answer.
	;;
rename)
	echo '{"ok":true}'
	;;
*)
	echo "fake tern: unexpected arguments: $*" >&2
	exit 2
	;;
esac
exit 0
`
	return writeScript(t, t.TempDir(), "fake-tern", body)
}

// fakeBlock is one block of a stand-in session listing. An empty Command means the
// block is running this provider's own launch material, which is what a session
// this provider created looks like.
type fakeBlock struct {
	ID      int64
	CWD     string
	Command string
}

// listingJSONWithBlocks is what `ls --json` prints for one session whose blocks
// are given in listing order. Every block is kept, so a test can pin what happens
// when a recorded block is no longer the first one.
func listingJSONWithBlocks(sessionName string, sessionID int64, blocks ...fakeBlock) string {
	var b strings.Builder
	fmt.Fprintf(&b, `{"sessions":[{"id":%d,"name":%q,"shown":true,"tabs":[{"id":%d,"number":1,"blocks":[`, sessionID, sessionName, sessionID+1)
	for i, block := range blocks {
		if i > 0 {
			b.WriteString(",")
		}
		program, args, command := "/bin/zsh", `["-l"]`, "zsh -l"
		if block.Command == "" {
			script := "/home/fake/" + LaunchMaterialSignature(sessionName)
			program, args, command = "/bin/sh", fmt.Sprintf(`[%q]`, script), "/bin/sh "+script
		} else if block.Command != "zsh -l" {
			command = block.Command
		}
		fmt.Fprintf(&b, `{"id":%d,"cwd":%q,"program":%q,"args":%s,"command":%q,"live":true}`, block.ID, block.CWD, program, args, command)
	}
	b.WriteString(`]}],"splits":{}}],"detached":[]}`)
	return b.String()
}

// listingJSON is what `ls --json` prints for one session with one block, running
// this provider's own launch material.
func listingJSON(sessionName string, sessionID, blockID int64, cwd string) string {
	return listingJSONWithBlocks(sessionName, sessionID, fakeBlock{ID: blockID, CWD: cwd})
}

// emptyListingJSON is what `ls --json` prints when no session matches.
func emptyListingJSON() string {
	return `{"sessions":[],"detached":[]}`
}

// fakePane is one pane of a stand-in pane tree.
type fakePane struct {
	ID     int64
	CWD    string
	Exited *int
}

// treeJSONWithPanes is what `inspect --json` prints. `inspect` takes no target
// argument; a caller filters this tree by the native ids it reports.
func treeJSONWithPanes(panes ...fakePane) string {
	var b strings.Builder
	b.WriteString(`{"sessions":[],"detached":[],"panes":[`)
	for i, pane := range panes {
		if i > 0 {
			b.WriteString(",")
		}
		exited := "null"
		if pane.Exited != nil {
			exited = fmt.Sprintf("%d", *pane.Exited)
		}
		fmt.Fprintf(&b, `{"pane":%d,"program":"/bin/sh","cwd":%q,"exited":%s,"omp_session_file":null}`, pane.ID, pane.CWD, exited)
	}
	b.WriteString(`],"clients":[]}`)
	return b.String()
}

// treeJSON is what `inspect --json` prints for one live pane.
func treeJSON(blockID int64, cwd string) string {
	return treeJSONWithPanes(fakePane{ID: blockID, CWD: cwd})
}

// emptyTreeJSON is what `inspect --json` prints when the block is gone.
func emptyTreeJSON() string {
	return `{"sessions":[],"detached":[],"panes":[],"clients":[]}`
}

// newTestProvider builds a provider whose targets point at stand-ins, and a
// journal in a temporary directory. Only the local target is ever exercised
// against a stand-in: a remote target would run `ssh`.
func newTestProvider(t *testing.T, mutate ...func(*ProviderConfig)) (*Provider, *Journal, string) {
	t.Helper()

	dir := t.TempDir()
	journalPath := filepath.Join(dir, "test.journal")
	journal, err := NewJournal(journalPath)
	if err != nil {
		t.Fatalf("failed to create journal: %v", err)
	}

	cfg := ProviderConfig{
		JournalPath:   journalPath,
		LocalTernPath: "/fake/local/tern",
		Targets: map[string]TargetConfig{
			RuntimeIDLocal: {
				ID:        RuntimeIDLocal,
				Name:      "Local Tern",
				TernPath:  "tern",
				OMPPath:   "omp",
				CodexPath: "/fake/codex",
			},
			RuntimeIDHostC1: {
				ID:       RuntimeIDHostC1,
				Name:     "host-c1 Tern",
				SSHHost:  "host-c1",
				TernPath: "/root/.local/bin/tern",
				OMPPath:  "/usr/local/bin/omp",
			},
			RuntimeIDBoxC1: {
				ID:       RuntimeIDBoxC1,
				Name:     "box-c1 Tern",
				SSHHost:  "box-c1",
				TernPath: "/opt/homebrew/bin/tern",
				OMPPath:  "/opt/homebrew/bin/omp",
			},
		},
	}
	for _, apply := range mutate {
		apply(&cfg)
	}

	return NewProvider(cfg, journal), journal, journalPath
}

// withLocalTern points the local target at a stand-in CLI.
func withLocalTern(path string, extraEnv [][2]string) func(*ProviderConfig) {
	return func(cfg *ProviderConfig) {
		cfg.Targets[RuntimeIDLocal] = TargetConfig{
			ID:        RuntimeIDLocal,
			OMPPath:   "/fake/omp",
			CodexPath: "/fake/codex",
			TernPath:  path,
			ExtraEnv:  extraEnv,
		}
	}
}

// fakeExtension writes a complete, readable extension bundle and points the
// provider at its entrypoint: the entrypoint plus every shared module it imports.
func fakeExtension(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	ompDir := filepath.Join(dir, "extensions", "omp")
	sharedDir := filepath.Join(dir, "extensions", "shared")
	if err := os.MkdirAll(ompDir, 0755); err != nil {
		t.Fatalf("failed to create ompDir: %v", err)
	}
	if err := os.MkdirAll(sharedDir, 0755); err != nil {
		t.Fatalf("failed to create sharedDir: %v", err)
	}
	path := filepath.Join(ompDir, "index.ts")
	if err := os.WriteFile(path, []byte("export default async function () {}\n"), 0o644); err != nil {
		t.Fatalf("failed to write extension fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedDir, "hints.ts"), []byte("export const TEST = 1;\n"), 0o644); err != nil {
		t.Fatalf("failed to write shared hints fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedDir, "endpoint.ts"), []byte("export const TEST_ENDPOINT = 1;\n"), 0o644); err != nil {
		t.Fatalf("failed to write shared endpoint fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedDir, "sse.ts"), []byte("export const TEST_SSE = 1;\n"), 0o644); err != nil {
		t.Fatalf("failed to write shared sse fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedDir, "tool_specs.ts"), []byte("export const TEST_TOOL_SPECS = 1;\n"), 0o644); err != nil {
		t.Fatalf("failed to write shared tool specs fixture: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedDir, "turn_hold.ts"), []byte("export const TEST_TURN_HOLD = 1;\n"), 0o644); err != nil {
		t.Fatalf("failed to write shared turn hold fixture: %v", err)
	}
	t.Setenv("AMG_OMP_EXTENSION_PATH", path)
}

// readInvocations returns the argv of every recorded native invocation.
func readInvocations(t *testing.T, logPath string) [][]string {
	t.Helper()
	raw, err := os.ReadFile(logPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatalf("failed to read invocation log: %v", err)
	}

	var out [][]string
	for _, line := range strings.Split(strings.TrimRight(string(raw), "\n"), "\n") {
		if line == "" {
			continue
		}
		parts := strings.Split(line, fakeArgSeparator)
		if len(parts) > 0 && parts[len(parts)-1] == "" {
			parts = parts[:len(parts)-1]
		}
		out = append(out, parts)
	}
	return out
}

// enableInvocationLog points the stand-in CLI at a log file and returns its path.
func enableInvocationLog(t *testing.T) string {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), "invocations.log")
	t.Setenv("FAKE_TERN_LOG", logPath)
	return logPath
}

// probeHangGuard is the backstop these tests need to fail fast. Without it a
// regression blocks until the test binary's own timeout, hiding the cause.
const probeHangGuard = 8 * time.Second

// statusAnswerBudget is the most one probe may cost: the provider's own bound
// plus the pipe-wait bound that makes the cancellation itself complete.
var statusAnswerBudget = statusProbeTimeout + commandWaitDelay + 500*time.Millisecond

// requestStatusBudget is the same bound for the lookup that settles an original
// request id.
var requestStatusBudget = requestStatusLookupTimeout + commandWaitDelay + 500*time.Millisecond

// probeStatus runs one runtime.status RPC and reports how long it took.
func probeStatus(t *testing.T, provider *Provider, runtimeID string) (RuntimeStatusResult, time.Duration) {
	t.Helper()

	type answered struct {
		res     RuntimeStatusResult
		err     error
		elapsed time.Duration
	}
	done := make(chan answered, 1)
	go func() {
		start := time.Now()
		res, err := provider.HandleStatus(context.Background(), RuntimeStatusParams{RuntimeID: runtimeID})
		done <- answered{res, err, time.Since(start)}
	}()

	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("unexpected error: %v", got.err)
		}
		return got.res, got.elapsed
	case <-time.After(probeHangGuard):
		t.Fatalf("the status probe never answered")
		return RuntimeStatusResult{}, 0
	}
}

// awaitFile waits for a marker a stand-in CLI wrote, so a test acts on a state
// the provider has reached instead of guessing a delay.
func awaitFile(t *testing.T, path string, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", within, path)
}
