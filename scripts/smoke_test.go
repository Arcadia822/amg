package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/scripts/smokelib"
)

// nativeTransportTestBudget is the budget this fixture grants one native
// transport command, and it is a hang guard rather than a performance bound:
// the fake ssh/cat chain below runs in milliseconds whenever it runs at all, so
// a tighter bound here would measure cold process startup on a loaded machine
// instead of the transport behaviour under test. The smoke run itself reads this
// same command with its own budget - nativeTranscript and readNativeFile callers
// pass 20s - so this fixture is held to that caller budget and no tighter.
const nativeTransportTestBudget = 20 * time.Second

func TestNativeTransportCustomRemoteCLIBasenameNoLocalLeak(t *testing.T) {
	tempDir := t.TempDir()
	binDir := filepath.Join(tempDir, "bin")
	customBin := filepath.Join(tempDir, "remote tools", "tern 'prod'")
	for _, dir := range []string{binDir, filepath.Dir(customBin)} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	remoteTranscript := "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"GENUINE_REMOTE_TRANSCRIPT\"}]}}\n"
	localTrapFile := filepath.Join(tempDir, "local 'trap' transcript.jsonl")
	remoteFile := filepath.Join(tempDir, "remote.jsonl")
	files := map[string]string{
		localTrapFile: "TRAP_LOCAL_FILE_NEVER_READ",
		remoteFile:    remoteTranscript,
		customBin: `#!/bin/sh
test "$#" -eq 4 && test "$1" = kill && test "$2" = session && test "$3" = amg-test1 && test "$4" = --json || exit 4
printf '%s\n' '{"killed":"amg-test1"}'
`,
		filepath.Join(binDir, "ssh"): `#!/bin/sh
while test "$#" -gt 0; do
    case "$1" in
        -o) shift 2 ;;
        --) shift ;;
        host-c1-special) shift; exec /bin/sh -c "$*" ;;
        *) exit 5 ;;
    esac
done
exit 6
`,
		filepath.Join(binDir, "cat"): `#!/bin/sh
test "$#" -eq 1 && test "$1" = "$AMG_TEST_LOCAL_TRAP" || exit 7
exec /bin/cat "$AMG_TEST_REMOTE_FILE"
`,
	}
	for path, content := range files {
		if err := os.WriteFile(path, []byte(content), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", binDir+":"+os.Getenv("PATH"))
	t.Setenv("AMG_TEST_LOCAL_TRAP", localTrapFile)
	t.Setenv("AMG_TEST_REMOTE_FILE", remoteFile)
	lookup := func(key string) (string, bool) {
		switch key {
		case "AMG_TERN_BIN_HOST_C1":
			return customBin, true
		case "AMG_TERN_SSH_HOST_C1":
			return "host-c1-special", true
		default:
			return "", false
		}
	}
	trigger := smokelib.WireTrigger{
		RuntimeSessionRef: "tern://tern-host-c1/session/amg-test1/block/274877906947",
		Entry:             json.RawMessage(`{"kind":"command","command":["/Applications/Tern.app/Contents/MacOS/tern","ctl","session","switch","amg-test1"]}`),
	}
	_, _, _, _, transport, err := smokelib.NativeSessionRefs(trigger, lookup)
	if err != nil {
		t.Fatal(err)
	}
	data, err := transport.ReadFile(localTrapFile, nativeTransportTestBudget)
	if err != nil {
		t.Fatalf("read remote transcript: %v", err)
	}
	if string(data) != remoteTranscript {
		t.Fatalf("wrong transcript source: got %q, want remote content %q", data, remoteTranscript)
	}
	killCmd, err := transport.Command("kill", "session", "amg-test1", "--json")
	if err != nil {
		t.Fatal(err)
	}
	out, err := smokelib.RunNativeCapture(killCmd, nativeTransportTestBudget)
	if err != nil || out != "{\"killed\":\"amg-test1\"}\n" {
		t.Fatalf("remote binary or arguments were not executed correctly: output=%q err=%v", out, err)
	}
}

func TestNativeTransportUnknownRefused(t *testing.T) {
	// Unknown or unconfigured transport must fail closed, never fall back to local read.
	unknown := smokelib.NativeTransport{
		Kind:   "bogus-transport",
		Target: "unknown-target",
	}

	_, err := unknown.ReadFile("/some/path", time.Second)
	if err == nil || !strings.Contains(err.Error(), "unknown native transport") {
		t.Fatalf("expected unknown transport refusal error, got: %v", err)
	}

	_, err = unknown.Command("inspect")
	if err == nil || !strings.Contains(err.Error(), "unknown native transport") {
		t.Fatalf("expected unknown transport command refusal error, got: %v", err)
	}

	// Unknown remote host mapping must fail
	_, err = smokelib.NativeTernRemoteHost("tern-unknown-nonexistent", nil)
	if err == nil || !strings.Contains(err.Error(), "no native host mapping is declared") {
		t.Fatalf("expected undeclared target error, got: %v", err)
	}
}

func TestNativeTernManifestEnvPrecedence(t *testing.T) {
	// Ambient environment has baseline values
	t.Setenv("AMG_TERN_BIN_HOST_C1", "/ambient/tern-bin")
	t.Setenv("AMG_TERN_SSH_HOST_C1", "ambient-host")

	// Case 1: Manifest explicitly defines a key -> manifest wins over ambient
	eWithManifest := smokelib.NewEnvWithManifestEnv(map[string]string{
		"AMG_TERN_BIN_HOST_C1": "/manifest/tern-bin",
		"AMG_TERN_SSH_HOST_C1": "manifest-host",
	})
	reach, err := smokelib.NativeTernRemoteHost("tern-host-c1", eWithManifest.ProviderEnv)
	if err != nil {
		t.Fatalf("nativeTernRemoteHost failed: %v", err)
	}
	if reach.CLI != "/manifest/tern-bin" {
		t.Errorf("expected manifest CLI /manifest/tern-bin, got %q", reach.CLI)
	}
	if reach.SSH != "manifest-host" {
		t.Errorf("expected manifest SSH host manifest-host, got %q", reach.SSH)
	}

	// Case 2: Manifest has key unset -> falls back to ambient environment
	eUnsetManifest := smokelib.NewEnvWithManifestEnv(map[string]string{})
	reach2, err := smokelib.NativeTernRemoteHost("tern-host-c1", eUnsetManifest.ProviderEnv)
	if err != nil {
		t.Fatalf("nativeTernRemoteHost failed: %v", err)
	}
	if reach2.CLI != "/ambient/tern-bin" {
		t.Errorf("expected ambient CLI /ambient/tern-bin, got %q", reach2.CLI)
	}
	if reach2.SSH != "ambient-host" {
		t.Errorf("expected ambient SSH host ambient-host, got %q", reach2.SSH)
	}

	// Case 3: Manifest explicitly defines key as empty string -> overrides ambient with empty,
	// so the target falls back to its baseline default rather than ambient!
	eEmptyManifest := smokelib.NewEnvWithManifestEnv(map[string]string{
		"AMG_TERN_BIN_HOST_C1": "",
	})
	reach3, err := smokelib.NativeTernRemoteHost("tern-host-c1", eEmptyManifest.ProviderEnv)
	if err != nil {
		t.Fatalf("nativeTernRemoteHost failed: %v", err)
	}
	if reach3.CLI != "/root/.local/bin/tern" {
		t.Errorf("expected explicit empty in manifest to override ambient and yield default /root/.local/bin/tern, got %q", reach3.CLI)
	}
}

func TestNativeTransportLocalFileRead(t *testing.T) {
	// Local transport legitimately reads local files
	tempDir := t.TempDir()
	path := filepath.Join(tempDir, "local-transcript.jsonl")
	expected := "{\"type\":\"message\",\"message\":{\"role\":\"user\",\"content\":[{\"type\":\"text\",\"text\":\"hello\"}]}}\n"
	if err := os.WriteFile(path, []byte(expected), 0o600); err != nil {
		t.Fatal(err)
	}

	localTransport := smokelib.NativeTransport{
		Kind:   smokelib.NativeTransportLocal,
		Target: "tern-local",
		Binary: "/Applications/Tern.app/Contents/MacOS/tern",
	}

	data, err := localTransport.ReadFile(path, time.Second)
	if err != nil {
		t.Fatalf("local ReadFile failed: %v", err)
	}
	if string(data) != expected {
		t.Fatalf("expected %q, got %q", expected, string(data))
	}
}

func TestNativeTransportHerdrRemoteAndLocal(t *testing.T) {
	// Local Herdr entry produces nativeTransportLocal
	localEntry := []string{"herdr", "--session", "amg", "agent", "attach", "ag1"}
	_, _, agent, localTrans, ok := smokelib.NativeHerdrCommands(localEntry, "herdr://local/amg/agent/ag1")
	if !ok || agent != "ag1" {
		t.Fatalf("expected local herdr command ok, got ok=%v agent=%s", ok, agent)
	}
	if localTrans.Kind != smokelib.NativeTransportLocal {
		t.Errorf("expected local transport for local herdr, got %s", localTrans.Kind)
	}

	// Remote Herdr entry with ssh produces nativeTransportSSH
	remoteEntry := []string{"ssh", "-t", "--", "host-c1", "herdr", "--session", "amg", "agent", "attach", "ag2"}
	_, _, agent2, remoteTrans, ok2 := smokelib.NativeHerdrCommands(remoteEntry, "herdr://host-c1/amg/agent/ag2")
	if !ok2 || agent2 != "ag2" {
		t.Fatalf("expected remote herdr command ok, got ok=%v agent=%s", ok2, agent2)
	}
	if remoteTrans.Kind != smokelib.NativeTransportSSH {
		t.Errorf("expected ssh transport for remote herdr, got %s", remoteTrans.Kind)
	}
	if !strings.Contains(strings.Join(remoteTrans.SSHPrefix, " "), "host-c1") {
		t.Errorf("expected ssh prefix to contain host-c1, got %v", remoteTrans.SSHPrefix)
	}
}

func TestOpenEnvelopeFormat(t *testing.T) {
	raw := `{"format":"amg.message.v1","inbox_id":"inb_1","from":"","message":{"title":"","content":"hello open","data":{"message_id":"1","from":"sender1"}}}`
	envelopeJSON := `{"data":` + raw + `}`
	data, err := smokelib.OpenEnvelope(envelopeJSON)
	if err != nil {
		t.Fatalf("openEnvelope failed: %v", err)
	}
	if data["format"] != "amg.message.v1" {
		t.Errorf("expected format amg.message.v1, got %v", data["format"])
	}
	msg, ok := data["message"].(map[string]any)
	if !ok {
		t.Fatalf("expected message in data, got %v", data)
	}
	if msg["content"] != "hello open" {
		t.Errorf("expected content hello open, got %v", msg["content"])
	}
}

func TestScenarioMatches(t *testing.T) {
	cases := []struct {
		list string
		name string
		want bool
	}{
		{"message,inbox", "message.transport", true},
		{"message.transport", "message.transport", true},
		{"message", "message.direct_cross_session", true},
		{"inbox", "inbox.protected_app", true},
		{"message", "session.lifecycle", false},
		{"message", "session.register", true},
		{"message", "subscription.setup", true},
		{"transport", "catalog.schema", true},
		{"transport", "session.register", true},
		{"transport", "cli.transport", true},
		{"transport", "mcp.transport", true},
		{"transport", "message.transport", true},
		{"transport", "runtime.registered_target", true},
		{"inbox", "inbox.protected_app", true},
		{"inbox", "runtime.registered_target", false},
		{"inbox", "session.register", false},
		{"message", "runtime.registered_target", false},
		{"message", "catalog.schema", false},
		{"catalog.refresh", "catalog.refresh", true},
		{"catalog.refresh", "plugin.external", true},
		{"", "anything", false},
		{"  dedup  ,  inbox  ", "dedup.stability", true},
	}
	for _, c := range cases {
		got := smokelib.ScenarioMatches(c.list, c.name)
		if got != c.want {
			t.Errorf("scenarioMatches(%q, %q) = %v; want %v", c.list, c.name, got, c.want)
		}
	}
}

func TestParseConfigScenario(t *testing.T) {
	cfg, err := smokelib.ParseConfig([]string{"--scenario", "message.transport,inbox"})
	if err != nil {
		t.Fatalf("parseConfig failed: %v", err)
	}
	if cfg.Scenario() != "message.transport,inbox" {
		t.Errorf("expected scenario message.transport,inbox, got %q", cfg.Scenario())
	}
	if _, err := smokelib.ParseConfig([]string{"--scenario", "unknown_scenario"}); err == nil {
		t.Errorf("expected error for unknown scenario, got nil")
	}
}

// TestNamedInboxEvidenceIsRedacted pins the report contract: evidence names the
// address a scenario used and never the receiver token that authorizes reading
// it, so a published smoke report can be shared as-is.
func TestNamedInboxEvidenceIsRedacted(t *testing.T) {
	const token = "amg_inb_secret_value"
	inbox := smokelib.NamedInbox{ID: "inb_1", Channel: "inbox.inb_1", Name: "Smoke", Token: token}
	raw, err := json.Marshal(inbox.Evidence())
	if err != nil {
		t.Fatalf("marshal evidence: %v", err)
	}
	if strings.Contains(string(raw), token) {
		t.Fatalf("evidence disclosed the receiver token: %s", raw)
	}
	if !strings.Contains(string(raw), smokelib.TokenFingerprint(token)) {
		t.Fatalf("evidence does not carry the token fingerprint: %s", raw)
	}
	if !strings.Contains(string(raw), inbox.Channel) {
		t.Fatalf("evidence does not name the Inbox channel: %s", raw)
	}
}

// TestIsRetiredInboxAddress pins which channels the Inbox cutover retired: the
// session.<id> and agent.<owner> default addresses, and nothing a named Inbox
// owns.
func TestIsRetiredInboxAddress(t *testing.T) {
	cases := []struct {
		channel string
		want    bool
	}{
		{"session.smoke-sess-a", true},
		{"agent.smoke-owner", true},
		{"inbox.inb_1", false},
		{"direct", false},
		{"", false},
	}
	for _, c := range cases {
		if got := smokelib.IsRetiredInboxAddress(c.channel); got != c.want {
			t.Errorf("isRetiredInboxAddress(%q) = %v; want %v", c.channel, got, c.want)
		}
	}
}
