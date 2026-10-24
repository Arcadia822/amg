package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func newTestProvider(t *testing.T, cfgMutators ...func(*ProviderConfig)) (*Provider, *Journal, string) {
	t.Helper()
	tmpDir := t.TempDir()
	journalPath := filepath.Join(tmpDir, "test.journal")
	journal, err := NewJournal(journalPath)
	if err != nil {
		t.Fatalf("failed to create journal: %v", err)
	}
	cfg := LoadConfig()
	cfg.JournalPath = journalPath
	for _, mutate := range cfgMutators {
		mutate(&cfg)
	}
	return NewProvider(cfg, journal), journal, journalPath
}

func TestJournal0600PermissionsAndPersistence(t *testing.T) {
	_, journal, journalPath := newTestProvider(t)

	info, err := os.Stat(journalPath)
	if err != nil {
		t.Fatalf("failed to stat journal: %v", err)
	}
	if mode := info.Mode().Perm(); mode != 0600 {
		t.Fatalf("expected journal mode 0600, got %o", mode)
	}

	req := RuntimeCreateRequest{
		RequestID: "req-12345",
		TriggerID: "trig-999",
		Runtime:   "local",
		Harness:   "omp",
		Workspace: "/tmp/test",
	}
	agentName := StableAgentName(req.RequestID)
	if _, err := journal.RecordAttempt(req, "amg", agentName); err != nil {
		t.Fatalf("failed to record attempt: %v", err)
	}

	reloaded, err := NewJournal(journalPath)
	if err != nil {
		t.Fatalf("failed to reload journal: %v", err)
	}
	rec, ok := reloaded.GetRecord("req-12345")
	if !ok {
		t.Fatalf("expected record req-12345 after reload")
	}
	if rec.State != "attempt" {
		t.Errorf("expected state attempt, got %q", rec.State)
	}
	if rec.SessionName != "amg" {
		t.Errorf("expected recorded session name amg, got %q", rec.SessionName)
	}
	if rec.AgentName != agentName {
		t.Errorf("expected agent name %q, got %q", agentName, rec.AgentName)
	}

	entry, _ := json.Marshal(RuntimeEntry{Kind: "command", Command: []string{"herdr", "--session", "amg", "agent", "attach", agentName}})
	if err := reloaded.RecordCreated("req-12345", "w1:p1", "herdr://local/amg/agent/"+agentName, entry, ""); err != nil {
		t.Fatalf("failed to record creation: %v", err)
	}
	after, _ := reloaded.GetRecord("req-12345")
	if after.State != RuntimeStatusCreated {
		t.Errorf("expected state created, got %q", after.State)
	}
	if after.PaneID != "w1:p1" {
		t.Errorf("expected pane w1:p1, got %q", after.PaneID)
	}
}

func TestRecordAttemptRejectsCollisions(t *testing.T) {
	_, journal, _ := newTestProvider(t)

	first := RuntimeCreateRequest{RequestID: "req-a", Runtime: "local", Harness: "omp"}
	name := StableAgentName(first.RequestID)
	if _, err := journal.RecordAttempt(first, "amg", name); err != nil {
		t.Fatalf("unexpected error for first attempt: %v", err)
	}

	// Same request id under a different runtime is a cross-runtime collision.
	crossRuntime := RuntimeCreateRequest{RequestID: "req-a", Runtime: "host-c1", Harness: "omp"}
	if _, err := journal.RecordAttempt(crossRuntime, "amg", name); err == nil {
		t.Errorf("expected cross-runtime request_id collision to be rejected")
	}

	// A second request must not be allowed to claim an already-used agent name.
	second := RuntimeCreateRequest{RequestID: "req-b", Runtime: "local", Harness: "omp"}
	if _, err := journal.RecordAttempt(second, "amg", name); err == nil {
		t.Errorf("expected agent name collision to be rejected")
	}

	if _, err := journal.RecordAttempt(second, "amg", "BadName!"); err == nil {
		t.Errorf("expected invalid agent name to be rejected")
	}
}

func TestStableAgentNameIsBoundedAndDistinct(t *testing.T) {
	seen := map[string]string{}
	for _, id := range []string{
		"req-1", "req-2",
		"a-very-long-request-identifier-that-would-truncate-collide-with-another-one",
		"a-very-long-request-identifier-that-would-truncate-collide-with-another-two",
		strings.Repeat("x", 300),
	} {
		name := StableAgentName(id)
		if !ValidAgentName(name) {
			t.Fatalf("StableAgentName(%q) = %q is not a valid Herdr agent name", id, name)
		}
		if len(name) > 31 {
			t.Fatalf("StableAgentName(%q) = %q exceeds 31 characters", id, name)
		}
		if prev, ok := seen[name]; ok {
			t.Fatalf("collision: %q and %q both map to %q", prev, id, name)
		}
		seen[name] = id
	}
}

func TestResolveGatewayURL(t *testing.T) {
	cfg := LoadConfig()

	if got, err := cfg.ResolveGatewayURL("local", "http://127.0.0.1:8765"); err != nil || got != "http://127.0.0.1:8765" {
		t.Fatalf("local loopback should pass through unchanged, got %q err=%v", got, err)
	}

	cfg.Targets["host-c1"] = TargetConfig{ID: "host-c1", SSHHost: "host-c1", HerdrPath: "/usr/local/bin/herdr"}
	if _, err := cfg.ResolveGatewayURL("host-c1", "http://127.0.0.1:8765"); err == nil {
		t.Errorf("expected a remote target to fail closed on a loopback gateway URL")
	}
	if got, err := cfg.ResolveGatewayURL("host-c1", "http://100.90.73.69:8765"); err != nil || got != "http://100.90.73.69:8765" {
		t.Errorf("expected a reachable remote URL to pass through, got %q err=%v", got, err)
	}
	if _, err := cfg.ResolveGatewayURL("host-c1", "http://[::1]:8765"); err == nil {
		t.Errorf("expected a remote target to fail closed on an IPv6 loopback gateway URL")
	}

	cfg.Targets["box-c1"] = TargetConfig{ID: "box-c1", SSHHost: "box-c1", HerdrPath: "/opt/homebrew/bin/herdr", GatewayURLOverride: "http://10.0.0.5:8765"}
	if got, err := cfg.ResolveGatewayURL("box-c1", "http://127.0.0.1:8765"); err != nil || got != "http://10.0.0.5:8765" {
		t.Errorf("expected the explicit override to win, got %q err=%v", got, err)
	}

	// A target's own loopback is exactly what an explicit override is for.
	cfg.Targets["box-c1"] = TargetConfig{ID: "box-c1", SSHHost: "box-c1", HerdrPath: "/opt/homebrew/bin/herdr", GatewayURLOverride: "http://[::1]:56011"}
	if got, err := cfg.ResolveGatewayURL("box-c1", "http://127.0.0.1:59915"); err != nil || got != "http://[::1]:56011" {
		t.Errorf("expected an explicit IPv6 loopback override to be honoured, got %q err=%v", got, err)
	}
}

func TestLoadExtensionContentFailsClosed(t *testing.T) {
	// An explicit path that cannot be read must fail instead of silently falling
	// back to anything else.
	t.Setenv("AMG_OMP_EXTENSION_PATH", filepath.Join(t.TempDir(), "missing-extension.ts"))
	if _, err := loadExtensionContent(); err == nil {
		t.Errorf("an unreadable AMG_OMP_EXTENSION_PATH must fail, not fall back")
	}

	// An explicit path whose shared hints dependency is missing must fail explicitly
	// without falling back to the repository shipped shared hints.
	missingSharedDir := t.TempDir()
	ompOnlyDir := filepath.Join(missingSharedDir, "extensions", "omp")
	if err := os.MkdirAll(ompOnlyDir, 0755); err != nil {
		t.Fatalf("failed to create ompOnlyDir: %v", err)
	}
	explicitMissingShared := filepath.Join(ompOnlyDir, "index.ts")
	if err := os.WriteFile(explicitMissingShared, []byte("export default async function () {}\n"), 0644); err != nil {
		t.Fatalf("failed to write explicit extension: %v", err)
	}
	t.Setenv("AMG_OMP_EXTENSION_PATH", explicitMissingShared)
	if _, err := loadExtensionContent(); err == nil {
		t.Errorf("an explicit AMG_OMP_EXTENSION_PATH missing shared hints must fail, not fall back to repository version")
	}

	// An explicit path with an empty shared hints file must also fail.
	sharedOnlyDir := filepath.Join(missingSharedDir, "extensions", "shared")
	if err := os.MkdirAll(sharedOnlyDir, 0755); err != nil {
		t.Fatalf("failed to create sharedOnlyDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedOnlyDir, "hints.ts"), []byte(""), 0644); err != nil {
		t.Fatalf("failed to write empty hints: %v", err)
	}
	if _, err := loadExtensionContent(); err == nil {
		t.Errorf("an explicit AMG_OMP_EXTENSION_PATH with empty shared hints must fail")
	}
	// Default shipped resolution succeeds when repository extension and shared dependency exist.
	t.Setenv("AMG_OMP_EXTENSION_PATH", "")
	shipped, err := loadExtensionContent()
	if err != nil {
		t.Fatalf("shipped extension bundle must be readable: %v", err)
	}
	if len(shipped.IndexContent) == 0 || len(shipped.SharedContent) == 0 {
		t.Fatalf("shipped extension bundle must contain non-empty index and shared content")
	}

	// A configured path with relative shared dependency is used verbatim.
	tempDir := t.TempDir()
	ompDir := filepath.Join(tempDir, "extensions", "omp")
	sharedDir := filepath.Join(tempDir, "extensions", "shared")
	if err := os.MkdirAll(ompDir, 0755); err != nil {
		t.Fatalf("failed to create ompDir: %v", err)
	}
	if err := os.MkdirAll(sharedDir, 0755); err != nil {
		t.Fatalf("failed to create sharedDir: %v", err)
	}
	explicit := filepath.Join(ompDir, "index.ts")
	sharedExplicit := filepath.Join(sharedDir, "hints.ts")
	const body = "export default async function () {}\n"
	const sharedBody = "export const TEST_HINT = 1;\n"
	if err := os.WriteFile(explicit, []byte(body), 0644); err != nil {
		t.Fatalf("failed to write fixture extension: %v", err)
	}
	if err := os.WriteFile(sharedExplicit, []byte(sharedBody), 0644); err != nil {
		t.Fatalf("failed to write fixture shared hints: %v", err)
	}
	t.Setenv("AMG_OMP_EXTENSION_PATH", explicit)
	data, err := loadExtensionContent()
	if err != nil {
		t.Fatalf("explicit extension should be read: %v", err)
	}
	if string(data.IndexContent) != body {
		t.Errorf("explicit index content was not used verbatim: got %q, want %q", string(data.IndexContent), body)
	}
	if string(data.SharedContent) != sharedBody {
		t.Errorf("explicit shared content was not used verbatim: got %q, want %q", string(data.SharedContent), sharedBody)
	}
}

func TestDeployExtensionPlacesFilesAtRelativePaths(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	client := NewHerdrClient()
	target := TargetConfig{ID: "local"}
	const sessionName = "test-session-deploy"
	const indexData = "export default function() {}\n"
	const sharedData = "export interface Badge {}\n"

	indexPath, err := client.DeployExtension(context.Background(), target, sessionName, []byte(indexData), []byte(sharedData))
	if err != nil {
		t.Fatalf("DeployExtension failed: %v", err)
	}

	expectedIndex := filepath.Join(home, ".amg/extensions/herdr_runtime", sessionName, "omp", "index.ts")
	if indexPath != expectedIndex {
		t.Errorf("expected index path %q, got %q", expectedIndex, indexPath)
	}

	readIndex, err := os.ReadFile(expectedIndex)
	if err != nil {
		t.Fatalf("failed to read deployed index: %v", err)
	}
	if string(readIndex) != indexData {
		t.Errorf("deployed index content mismatch: got %q, want %q", string(readIndex), indexData)
	}

	expectedShared := filepath.Join(home, ".amg/extensions/herdr_runtime", sessionName, "shared", "hints.ts")
	readShared, err := os.ReadFile(expectedShared)
	if err != nil {
		t.Fatalf("failed to read deployed shared hints: %v", err)
	}
	if string(readShared) != sharedData {
		t.Errorf("deployed shared content mismatch: got %q, want %q", string(readShared), sharedData)
	}
}

func TestDeployExtensionSessionIsolation(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	client := NewHerdrClient()
	target := TargetConfig{ID: "local"}
	const sessionOne = "test-session-1"
	const sessionTwo = "test-session-2"

	const indexDataOne = "export default function sessionOne() {}\n"
	const sharedDataOne = "export const VERSION = 'session-1';\n"
	const indexDataTwo = "export default function sessionTwo() {}\n"
	const sharedDataTwo = "export const VERSION = 'session-2';\n"

	indexOne, err := client.DeployExtension(context.Background(), target, sessionOne, []byte(indexDataOne), []byte(sharedDataOne))
	if err != nil {
		t.Fatalf("DeployExtension sessionOne failed: %v", err)
	}

	indexTwo, err := client.DeployExtension(context.Background(), target, sessionTwo, []byte(indexDataTwo), []byte(sharedDataTwo))
	if err != nil {
		t.Fatalf("DeployExtension sessionTwo failed: %v", err)
	}

	if indexOne == indexTwo {
		t.Fatalf("expected different extension paths for distinct sessions, got %q", indexOne)
	}

	expectedSharedOne := filepath.Join(home, ".amg/extensions/herdr_runtime", sessionOne, "shared", "hints.ts")
	expectedSharedTwo := filepath.Join(home, ".amg/extensions/herdr_runtime", sessionTwo, "shared", "hints.ts")

	readSharedOne, err := os.ReadFile(expectedSharedOne)
	if err != nil {
		t.Fatalf("failed to read sessionOne shared hints: %v", err)
	}
	if string(readSharedOne) != sharedDataOne {
		t.Errorf("sessionOne shared hints mismatch: got %q, want %q", string(readSharedOne), sharedDataOne)
	}

	readSharedTwo, err := os.ReadFile(expectedSharedTwo)
	if err != nil {
		t.Fatalf("failed to read sessionTwo shared hints: %v", err)
	}
	if string(readSharedTwo) != sharedDataTwo {
		t.Errorf("sessionTwo shared hints mismatch: got %q, want %q", string(readSharedTwo), sharedDataTwo)
	}

	legacyShared := filepath.Join(home, ".amg/extensions/herdr_runtime", "shared", "hints.ts")
	if _, err := os.Stat(legacyShared); err == nil {
		t.Errorf("legacy shared path %q must not exist; dependencies must be per-session", legacyShared)
	}
}

func TestDeployOwnedFileDisallowsEscape(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	client := NewHerdrClient()
	target := TargetConfig{ID: "local"}
	const sessionName = "test-session-escape"

	for _, bad := range []string{
		"../shared/hints.ts",
		"../../escape.txt",
		"/etc/passwd",
		"omp/../../escape.txt",
		"..",
		".",
	} {
		_, err := client.deployOwnedFile(context.Background(), target, sessionName, bad, 0o644, []byte("danger"))
		if err == nil {
			t.Errorf("deployOwnedFile should reject escaping path %q, but succeeded", bad)
		}
	}
}

func TestDeployExtensionRejectsEmptyContent(t *testing.T) {
	client := NewHerdrClient()
	target := TargetConfig{ID: "local"}

	if _, err := client.DeployExtension(context.Background(), target, "s1", nil, []byte("hints")); err == nil {
		t.Errorf("expected error when extensionContent is nil")
	}
	if _, err := client.DeployExtension(context.Background(), target, "s1", []byte(""), []byte("hints")); err == nil {
		t.Errorf("expected error when extensionContent is empty string")
	}
	if _, err := client.DeployExtension(context.Background(), target, "s1", []byte("index"), nil); err == nil {
		t.Errorf("expected error when sharedContent is nil")
	}
	if _, err := client.DeployExtension(context.Background(), target, "s1", []byte("index"), []byte("")); err == nil {
		t.Errorf("expected error when sharedContent is empty string")
	}
}

func TestComposeOperatorMessage(t *testing.T) {
	req := RuntimeCreateRequest{
		Instruction: "do the thing",
		Event: RuntimeEvent{
			ID:      "evt-42",
			AppID:   "inbox",
			Type:    "inbox.message",
			Channel: "inbox.res-1",
			Summary: RuntimeSummary{Title: "Build failed", Body: "job 7"},
		},
	}
	msg := composeOperatorMessage(req)
	for _, want := range []string{"evt-42", "Build failed", "job 7", "do the thing"} {
		if !strings.Contains(msg, want) {
			t.Errorf("operator message missing %q: %q", want, msg)
		}
	}
	if strings.Count(msg, "evt-42") != 1 {
		t.Errorf("event id must appear exactly once, got: %q", msg)
	}
	if strings.Count(msg, "do the thing") != 1 {
		t.Errorf("instruction must appear exactly once, got: %q", msg)
	}
}

func TestRequestStatusUnknownForMissing(t *testing.T) {
	provider, _, _ := newTestProvider(t)
	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: "local",
		RequestID: "non-existent-request",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Errorf("expected status %q, got %q", RuntimeStatusUnknown, res.Status)
	}
}

func TestCreateSessionValidation(t *testing.T) {
	provider, _, _ := newTestProvider(t)

	cases := []struct {
		name string
		req  RuntimeCreateRequest
	}{
		{"missing request id", RuntimeCreateRequest{Runtime: "local", Harness: "omp"}},
		{"invalid target", RuntimeCreateRequest{RequestID: "req-1", Runtime: "nope", Harness: "omp"}},
		{"unsupported harness", RuntimeCreateRequest{RequestID: "req-1", Runtime: "local", Harness: "unknown"}},
	}
	for _, tc := range cases {
		res, err := provider.HandleCreateSession(context.Background(), tc.req)
		if err != nil {
			t.Fatalf("%s: unexpected error: %v", tc.name, err)
		}
		if res.Status != RuntimeStatusRejected {
			t.Errorf("%s: expected rejection, got %q", tc.name, res.Status)
		}
	}
}

func TestCreatedRecordWithoutNativeAgentStaysUnknown(t *testing.T) {
	provider, journal, _ := newTestProvider(t, func(cfg *ProviderConfig) {
		// A non-existent executable makes the native probe fail, which must be
		// treated as inconclusive rather than as a confirmed absence.
		cfg.Targets["local"] = TargetConfig{ID: "local", HerdrPath: filepath.Join(t.TempDir(), "missing-herdr")}
	})

	req := RuntimeCreateRequest{RequestID: "req-created", Runtime: "local", Harness: "omp"}
	name := StableAgentName(req.RequestID)
	if _, err := journal.RecordAttempt(req, "amg", name); err != nil {
		t.Fatalf("failed to record attempt: %v", err)
	}
	entry, _ := json.Marshal(buildEntry(provider.config.Targets["local"], "amg", name))
	if err := journal.RecordCreated(req.RequestID, "w1:p1", "herdr://local/amg/agent/"+name, entry, ""); err != nil {
		t.Fatalf("failed to record creation: %v", err)
	}

	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: "local",
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Errorf("inconclusive native evidence must stay %q, got %q", RuntimeStatusUnknown, res.Status)
	}
}

func TestShellQuote(t *testing.T) {
	if got := shellQuote("plain/path"); got != "plain/path" {
		t.Errorf("plain path should not be quoted, got %q", got)
	}
	if got := shellQuote("foo; rm -rf /"); got != "'foo; rm -rf /'" {
		t.Errorf("dangerous value must be fully single-quoted, got %q", got)
	}
	if got := shellQuote("it's"); got != `'it'\''s'` {
		t.Errorf("embedded single quote must be escaped, got %q", got)
	}
}
func TestCreateSessionRejectsBlankWorkspace(t *testing.T) {
	provider, _, _ := newTestProvider(t)
	res, err := provider.HandleCreateSession(context.Background(), RuntimeCreateRequest{
		RequestID: "req-blank-ws",
		Runtime:   "local",
		Harness:   "omp",
		Workspace: "   ",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusRejected {
		t.Errorf("expected rejection for a blank workspace, got %q", res.Status)
	}
	// Nothing was dispatched, so no attempt may be recorded.
	if _, ok := provider.journal.GetRecord("req-blank-ws"); ok {
		t.Errorf("a blank-workspace rejection must not write a journal attempt")
	}
}

func TestPersistCreatedPreservesDeliveryDiagnostic(t *testing.T) {
	provider, journal, _ := newTestProvider(t)

	req := RuntimeCreateRequest{RequestID: "req-note", Runtime: "local", Harness: "omp", Workspace: "/tmp/x"}
	name := StableAgentName(req.RequestID)
	if _, err := journal.RecordAttempt(req, "amg", name); err != nil {
		t.Fatalf("failed to record attempt: %v", err)
	}

	const note = "session created but the initial instruction was not delivered"
	if err := journal.RecordState(req.RequestID, RuntimeStatusUnknown, "", nil, note); err != nil {
		t.Fatalf("failed to record diagnostic: %v", err)
	}

	res := provider.persistCreated(req.RequestID, provider.config.Targets["local"], name, "w1:p1", "")
	if res.Status != RuntimeStatusCreated {
		t.Fatalf("expected a created receipt, got %q", res.Status)
	}
	if res.SessionRef == "" || len(res.Entry) == 0 {
		t.Fatalf("created receipt must carry a session ref and an entry")
	}
	if res.Error != note {
		t.Errorf("recorded delivery diagnostic was erased from the result: %q", res.Error)
	}
	rec, _ := journal.GetRecord(req.RequestID)
	if rec.State != RuntimeStatusCreated {
		t.Errorf("expected journal state created, got %q", rec.State)
	}
	if rec.Error != note {
		t.Errorf("recorded delivery diagnostic was erased from the journal: %q", rec.Error)
	}
}
func TestNewJournalFailsClosedOnExistingLedger(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{"empty file", ""},
		{"whitespace only", "   \n\t"},
		{"malformed json", "{not json"},
		{"not an array", `{"request_id":"req-1"}`},
		{"null ledger", "null"},
		{"record without id", `[{"state":"created"}]`},
		{"duplicate request ids", `[{"request_id":"req-1"},{"request_id":"req-1"}]`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "ledger.journal")
			if err := os.WriteFile(path, []byte(tc.content), 0600); err != nil {
				t.Fatalf("failed to write fixture ledger: %v", err)
			}
			if _, err := NewJournal(path); err == nil {
				t.Errorf("an existing %s ledger must fail initialization, not start a new one", tc.name)
			}
		})
	}

	// Only a genuinely absent file starts an empty ledger.
	freshDir := t.TempDir()
	freshPath := filepath.Join(freshDir, "fresh.journal")
	journal, err := NewJournal(freshPath)
	if err != nil {
		t.Fatalf("a missing journal file should initialize: %v", err)
	}
	if _, ok := journal.GetRecord("anything"); ok {
		t.Errorf("a new ledger must start empty")
	}
	if info, statErr := os.Stat(freshPath); statErr != nil || info.Mode().Perm() != 0600 {
		t.Errorf("a new ledger must exist with 0600 (info=%v err=%v)", info, statErr)
	}
}

func TestRecordAttemptRollsBackWhenPersistenceFails(t *testing.T) {
	provider, journal, journalPath := newTestProvider(t)

	first := RuntimeCreateRequest{RequestID: "req-first", Runtime: "local", Harness: "omp", Workspace: "/tmp/a"}
	if _, err := journal.RecordAttempt(first, "amg", StableAgentName(first.RequestID)); err != nil {
		t.Fatalf("failed to record first attempt: %v", err)
	}

	// Make persistence impossible by removing the ledger's directory.
	if err := os.RemoveAll(filepath.Dir(journalPath)); err != nil {
		t.Fatalf("failed to remove ledger directory: %v", err)
	}

	second := RuntimeCreateRequest{RequestID: "req-second", Runtime: "local", Harness: "omp", Workspace: "/tmp/b"}
	if _, err := journal.RecordAttempt(second, "amg", StableAgentName(second.RequestID)); err == nil {
		t.Fatalf("an attempt that cannot be persisted must fail")
	}

	// A definite rejection must not become a recorded uncertain attempt.
	if _, ok := journal.GetRecord(second.RequestID); ok {
		t.Errorf("failed attempt left an in-memory record that was never durable")
	}

	// The previously committed ledger is untouched.
	if rec, ok := journal.GetRecord(first.RequestID); !ok || rec.State != "attempt" {
		t.Errorf("a failed write must not disturb previously committed records: %+v", rec)
	}

	// And the provider reports the unknown-free answer: no recorded attempt.
	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: "local",
		RequestID: second.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Errorf("expected unknown for an unrecorded request, got %q", res.Status)
	}
	if !strings.Contains(res.Error, "no recorded creation attempt") {
		t.Errorf("expected the unrecorded-request diagnosis, got %q", res.Error)
	}
}

func TestRecordCreatedWritesFactsAndDiagnosticInOneDurableRecord(t *testing.T) {
	_, journal, journalPath := newTestProvider(t)

	req := RuntimeCreateRequest{RequestID: "req-atomic", Runtime: "local", Harness: "omp", Workspace: "/tmp/atomic"}
	name := StableAgentName(req.RequestID)
	if _, err := journal.RecordAttempt(req, "amg", name); err != nil {
		t.Fatalf("failed to record attempt: %v", err)
	}

	entry, _ := json.Marshal(buildEntry(TargetConfig{ID: "local", HerdrPath: "herdr"}, "amg", name))
	const note = "session created but the initial instruction was not delivered"
	sessionRef := "herdr://local/amg/agent/" + name
	if err := journal.RecordCreated(req.RequestID, "w1:p1", sessionRef, entry, note); err != nil {
		t.Fatalf("failed to record creation: %v", err)
	}

	// The facts and the diagnostic must survive a reload together: a durable
	// "created" record without its diagnostic is exactly the defect.
	reloaded, err := NewJournal(journalPath)
	if err != nil {
		t.Fatalf("failed to reload ledger: %v", err)
	}
	rec, ok := reloaded.GetRecord(req.RequestID)
	if !ok {
		t.Fatalf("expected the creation record after reload")
	}
	if rec.State != RuntimeStatusCreated {
		t.Errorf("expected state created, got %q", rec.State)
	}
	if rec.SessionRef != sessionRef {
		t.Errorf("expected session ref %q, got %q", sessionRef, rec.SessionRef)
	}
	if len(rec.Entry) == 0 {
		t.Errorf("expected the attach entry to be recorded")
	}
	if rec.Error != note {
		t.Errorf("the delivery diagnostic and the creation facts were not written together: %q", rec.Error)
	}
}

func TestRecordCreatedRollsBackWhenPersistenceFails(t *testing.T) {
	_, journal, journalPath := newTestProvider(t)

	req := RuntimeCreateRequest{RequestID: "req-fail", Runtime: "local", Harness: "omp", Workspace: "/tmp/fail"}
	name := StableAgentName(req.RequestID)
	if _, err := journal.RecordAttempt(req, "amg", name); err != nil {
		t.Fatalf("failed to record attempt: %v", err)
	}
	const note = "initial instruction was not delivered"
	if err := journal.RecordState(req.RequestID, RuntimeStatusUnknown, "", nil, note); err != nil {
		t.Fatalf("failed to record diagnostic: %v", err)
	}

	if err := os.RemoveAll(filepath.Dir(journalPath)); err != nil {
		t.Fatalf("failed to remove ledger directory: %v", err)
	}

	entry, _ := json.Marshal(buildEntry(TargetConfig{ID: "local", HerdrPath: "herdr"}, "amg", name))
	if err := journal.RecordCreated(req.RequestID, "w1:p1", "herdr://local/amg/agent/"+name, entry, note); err == nil {
		t.Fatalf("a creation record that cannot be persisted must fail")
	}

	rec, ok := journal.GetRecord(req.RequestID)
	if !ok {
		t.Fatalf("expected the pre-existing record to survive the failed write")
	}
	if rec.State == RuntimeStatusCreated {
		t.Errorf("in-memory state advanced to created although nothing was durable")
	}
	if rec.Error != note {
		t.Errorf("the known diagnostic must survive a failed creation write: %q", rec.Error)
	}
}

func TestBuildEntryRemoteQuotesNativeCommand(t *testing.T) {
	target := TargetConfig{ID: "host-c1", SSHHost: "host-c1", HerdrPath: "/opt/my tools/herdr"}

	entry := buildEntry(target, "amg run", "amg-abcdef")
	if len(entry.Command) != 5 {
		t.Fatalf("expected ssh -t -- host <command>, got %#v", entry.Command)
	}
	if entry.Command[0] != "ssh" || entry.Command[1] != "-t" || entry.Command[2] != "--" || entry.Command[3] != "host-c1" {
		t.Fatalf("unexpected ssh prefix: %#v", entry.Command)
	}

	remote := entry.Command[4]
	if !strings.Contains(remote, "'/opt/my tools/herdr'") {
		t.Errorf("the native executable must be shell-quoted for the remote shell, got %q", remote)
	}
	if !strings.Contains(remote, "--session 'amg run'") {
		t.Errorf("the session name must be shell-quoted for the remote shell, got %q", remote)
	}
	if !strings.HasSuffix(remote, "agent attach amg-abcdef") {
		t.Errorf("the native command must end with the attach invocation, got %q", remote)
	}

	local := buildEntry(TargetConfig{ID: "local", HerdrPath: "/opt/my tools/herdr"}, "amg", "amg-abcdef")
	wantLocal := []string{"/opt/my tools/herdr", "--session", "amg", "agent", "attach", "amg-abcdef"}
	if len(local.Command) != len(wantLocal) {
		t.Fatalf("unexpected local entry: %#v", local.Command)
	}
	for i, want := range wantLocal {
		if local.Command[i] != want {
			t.Errorf("local entry element %d = %q, want %q", i, local.Command[i], want)
		}
	}
}
func TestStatusPreservesRecordedNoteWhenVerificationIsInconclusive(t *testing.T) {
	const note = "session created but the initial instruction was not delivered"

	// A nonexistent executable makes native verification fail, which must be
	// inconclusive rather than a confirmed absence.
	provider, journal, _ := newTestProvider(t, func(cfg *ProviderConfig) {
		cfg.Targets["local"] = TargetConfig{ID: "local", HerdrPath: filepath.Join(t.TempDir(), "missing-herdr")}
	})

	req := RuntimeCreateRequest{RequestID: "req-note-status", Runtime: "local", Harness: "omp", Workspace: "/tmp/x"}
	name := StableAgentName(req.RequestID)
	if _, err := journal.RecordAttempt(req, "amg", name); err != nil {
		t.Fatalf("failed to record attempt: %v", err)
	}
	entry, _ := json.Marshal(buildEntry(provider.config.Targets["local"], "amg", name))
	if err := journal.RecordCreated(req.RequestID, "w1:p1", "herdr://local/amg/agent/"+name, entry, note); err != nil {
		t.Fatalf("failed to record creation: %v", err)
	}

	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: "local",
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Errorf("inconclusive verification must stay %q, got %q", RuntimeStatusUnknown, res.Status)
	}
	if !strings.Contains(res.Error, note) {
		t.Errorf("the recorded delivery note was discarded by an inconclusive re-verification: %q", res.Error)
	}

	// The same must hold while the request is still an unresolved attempt.
	attemptOnly := RuntimeCreateRequest{RequestID: "req-note-attempt", Runtime: "local", Harness: "omp", Workspace: "/tmp/y"}
	if _, err := journal.RecordAttempt(attemptOnly, "amg", StableAgentName(attemptOnly.RequestID)); err != nil {
		t.Fatalf("failed to record attempt: %v", err)
	}
	if err := journal.RecordState(attemptOnly.RequestID, RuntimeStatusUnknown, "", nil, note); err != nil {
		t.Fatalf("failed to record diagnostic: %v", err)
	}

	attemptRes, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: "local",
		RequestID: attemptOnly.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if attemptRes.Status != RuntimeStatusUnknown {
		t.Errorf("expected unknown for an unresolved attempt, got %q", attemptRes.Status)
	}
	if !strings.Contains(attemptRes.Error, note) {
		t.Errorf("the recorded delivery note was discarded for an unresolved attempt: %q", attemptRes.Error)
	}
}

func TestPostRenameFailureKeepsInstalledReplacement(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("the directory-read permission boundary does not apply to root")
	}

	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.journal")
	journal, err := NewJournal(path)
	if err != nil {
		t.Fatalf("failed to create journal: %v", err)
	}

	req := RuntimeCreateRequest{RequestID: "req-post-rename", Runtime: "local", Harness: "omp", Workspace: "/tmp/x"}
	name := StableAgentName(req.RequestID)
	if _, err := journal.RecordAttempt(req, "amg", name); err != nil {
		t.Fatalf("failed to record attempt: %v", err)
	}
	const note = "session created but the initial instruction was not delivered"
	if err := journal.RecordState(req.RequestID, RuntimeStatusUnknown, "", nil, note); err != nil {
		t.Fatalf("failed to record diagnostic: %v", err)
	}

	// Write and execute without read: creating and renaming inside the directory
	// still works, while opening it for the post-rename sync fails. That is the
	// real boundary between "replacement installed" and "durability confirmed".
	if err := os.Chmod(dir, 0o300); err != nil {
		t.Fatalf("failed to restrict the ledger directory: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	entry, _ := json.Marshal(buildEntry(TargetConfig{ID: "local", HerdrPath: "herdr"}, "amg", name))
	if err := journal.RecordCreated(req.RequestID, "w1:p1", "herdr://local/amg/agent/"+name, entry, note); err == nil {
		t.Fatalf("expected the unconfirmed directory sync to be reported")
	}

	// The replacement is already on disk, so memory must keep it. Rolling back
	// would let the next successful write resurrect the pre-creation record.
	rec, ok := journal.GetRecord(req.RequestID)
	if !ok || rec.State != RuntimeStatusCreated {
		t.Fatalf("the installed replacement was rolled back: %+v", rec)
	}
	if rec.Error != note {
		t.Errorf("the delivery diagnostic was dropped: %q", rec.Error)
	}

	// A later successful write must not resurrect the stale record either.
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatalf("failed to restore the ledger directory: %v", err)
	}
	other := RuntimeCreateRequest{RequestID: "req-after-post-rename", Runtime: "local", Harness: "omp", Workspace: "/tmp/z"}
	if _, err := journal.RecordAttempt(other, "amg", StableAgentName(other.RequestID)); err != nil {
		t.Fatalf("failed to record the following attempt: %v", err)
	}

	reloaded, err := NewJournal(path)
	if err != nil {
		t.Fatalf("failed to reload ledger: %v", err)
	}
	rr, ok := reloaded.GetRecord(req.RequestID)
	if !ok || rr.State != RuntimeStatusCreated || rr.Error != note {
		t.Errorf("a later write resurrected the stale record instead of the replacement: %+v", rr)
	}
}
