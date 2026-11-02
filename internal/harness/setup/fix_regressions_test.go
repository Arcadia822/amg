package setup

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pelletier/go-toml/v2"
)

// TestSetupRefusesTOMLTheHostCannotParse covers the two shapes a structurally
// plausible append still breaks: an inline table cannot be extended with a
// header, and a static array cannot be redefined as a table array. Setup must
// report the conflict and leave the user's readable file readable.
func TestSetupRefusesTOMLTheHostCannotParse(t *testing.T) {
	for _, tc := range []struct{ name, document string }{
		{"inline parent table", "mcp_servers = {}\n"},
		{"static skill array", "skills.config = []\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, root, _ := newOptions(t, "codex")
			opts.NoPrompt = false
			integ := mustIntegration(t, "codex")
			configFile := filepath.Join(root, "config.toml")
			if err := os.WriteFile(configFile, []byte(tc.document), 0o644); err != nil {
				t.Fatal(err)
			}

			report, err := Setup(integ, opts)
			if err != nil {
				t.Fatalf("setup returned an error instead of preserving the file: %v", err)
			}
			if len(report.Conflicts) == 0 {
				t.Fatalf("setup reported no conflict; status=%s changes=%+v", report.Status, report.Changes)
			}
			// The refusal is per block: the other, compatible block may still be
			// installed. What must never happen is a file the host cannot load,
			// or a second definition of the shape the user already owns.
			installed := readFile(t, configFile)
			var parsed map[string]any
			if err := toml.Unmarshal([]byte(installed), &parsed); err != nil {
				t.Fatalf("setup left invalid TOML: %v\n%s", err, installed)
			}
			if tc.name == "inline parent table" && strings.Contains(installed, "[mcp_servers.amg]") {
				t.Fatalf("setup extended an inline table:\n%s", installed)
			}
			if tc.name == "static skill array" && strings.Contains(installed, "[[skills.config]]") {
				t.Fatalf("setup redefined a static array:\n%s", installed)
			}
		})
	}
}

// TestCodexBridgeEscapesPythonStringValues proves a legal token path containing
// a quote or a backslash survives into the generated bridge as the same path.
// Before the fix the raw substitution ended the literal and the installed MCP
// server could not even be parsed.
func TestCodexBridgeEscapesPythonStringValues(t *testing.T) {
	opts, root, _ := newOptions(t, "codex")
	opts.ExtensionSource = repoExtensions(t)
	integ := mustIntegration(t, "codex")
	tokenPath := filepath.Join(root, `keys"prod\token`)
	opts.TokenFile = tokenPath

	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("setup failed: %v", err)
	}
	bridge := readFile(t, filepath.Join(root, "amg", "amg_mcp_bridge.py"))
	line := ""
	for _, candidate := range strings.Split(bridge, "\n") {
		if strings.HasPrefix(candidate, "AMG_MCP_TOKEN_FILE = ") {
			line = candidate
			break
		}
	}
	if line == "" {
		t.Fatalf("generated bridge carries no token assignment:\n%s", bridge)
	}
	literal := strings.TrimPrefix(line, "AMG_MCP_TOKEN_FILE = ")
	got, ok := decodePythonBasicString(literal)
	if !ok {
		t.Fatalf("%s is not one double-quoted Python literal", literal)
	}
	if got != tokenPath {
		t.Fatalf("bridge token path decodes to %q, want %q", got, tokenPath)
	}
}

// decodePythonBasicString decodes one double-quoted Python literal and reports
// whether the whole literal was well formed.
func decodePythonBasicString(literal string) (string, bool) {
	if len(literal) < 2 || literal[0] != '"' || literal[len(literal)-1] != '"' {
		return "", false
	}
	var b strings.Builder
	for i := 1; i < len(literal)-1; i++ {
		ch := literal[i]
		if ch != '\\' {
			if ch == '"' {
				return "", false
			}
			b.WriteByte(ch)
			continue
		}
		i++
		if i >= len(literal)-1 {
			return "", false
		}
		switch literal[i] {
		case '\\', '"':
			b.WriteByte(literal[i])
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 't':
			b.WriteByte('\t')
		case 'x':
			if i+2 >= len(literal) {
				return "", false
			}
			var value byte
			for _, hex := range []byte{literal[i+1], literal[i+2]} {
				value *= 16
				switch {
				case hex >= '0' && hex <= '9':
					value += hex - '0'
				case hex >= 'a' && hex <= 'f':
					value += hex - 'a' + 10
				case hex >= 'A' && hex <= 'F':
					value += hex - 'A' + 10
				default:
					return "", false
				}
			}
			b.WriteByte(value)
			i += 2
		default:
			return "", false
		}
	}
	return b.String(), true
}

// TestMentionsPathDecodesConfiguration proves a shared entry is found through
// its stored escaping, not just its raw bytes: otherwise unsetup deletes the
// script a retained hook still names.
func TestMentionsPathDecodesConfiguration(t *testing.T) {
	target := `/tmp/quoted " \ root/amg/session_start.sh`
	hooks := `{"hooks":{"SessionStart":[{"hooks":[{"command":"bash '` + `/tmp/quoted \" \\ root/amg/session_start.sh` + `'","timeout":31}]}]}}`
	if !mentionsPath("/tmp/hooks.json", []byte(hooks), target) {
		t.Fatalf("JSON-escaped reference was not detected")
	}
	foreign := `{"hooks":{"SessionStart":[]}}`
	if mentionsPath("/tmp/hooks.json", []byte(foreign), target) {
		t.Fatalf("unrelated configuration reported a reference")
	}
}

// TestClaudeSetupRecordsItsConfigRoot proves a run that adopts nothing still
// records the root it installed into, so the fresh record can be removed.
func TestClaudeSetupRecordsItsConfigRoot(t *testing.T) {
	opts, root, _ := newOptions(t, "claude-code")
	integ := mustIntegration(t, "claude-code")
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("first setup failed: %v", err)
	}
	// A fresh state directory sees the identical entry and adopts nothing, so
	// the skill file is the only thing this run installs. Its ownership record
	// must still name the root: a record saved with an empty config_root
	// resolves to "." and makes every later setup or unsetup report a conflict.
	second, _, secondState := newOptions(t, "claude-code")
	second.ConfigRoot = root
	second.NoPrompt = false
	if _, err := Setup(integ, second); err != nil {
		t.Fatalf("second setup failed: %v", err)
	}
	rec, err := loadRecord(secondState, "claude-code")
	if err != nil || rec == nil {
		t.Fatalf("second setup wrote no record: %v", err)
	}
	if rec.ConfigRoot != root {
		t.Fatalf("record config_root = %q, want %q", rec.ConfigRoot, root)
	}
	skillPath := filepath.Join(root, ".claude", "skills", "amg-runtime", "SKILL.md")
	if _, statErr := os.Stat(skillPath); statErr != nil {
		t.Fatalf("second setup installed no skill: %v", statErr)
	}
	report, err := Unsetup(integ, second)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "removed" || len(report.Conflicts) != 0 {
		t.Fatalf("unsetup of an AMG-installed skill reported %s %+v", report.Status, report.Conflicts)
	}
	if _, statErr := os.Stat(skillPath); !os.IsNotExist(statErr) {
		t.Fatalf("unsetup left the owned skill behind: %v", statErr)
	}
}

// TestTextBlockOwnershipRecoversFromWriteIntent proves an install interrupted
// between the block rename and the record save keeps its evidence: the rerun
// adopts the committed block, and unsetup can still withdraw it.
func TestTextBlockOwnershipRecoversFromWriteIntent(t *testing.T) {
	opts, root, state := newOptions(t, "codex")
	integ := mustIntegration(t, "codex")
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("first setup failed: %v", err)
	}
	rec, err := loadRecord(state, "codex")
	if err != nil || rec == nil {
		t.Fatalf("first setup wrote no record: %v", err)
	}
	configFile := filepath.Join(root, "config.toml")
	var mcp FileRecord
	for _, fr := range rec.Files {
		if fr.Path == configFile {
			mcp = fr
		}
	}
	if len(mcp.Entries) != 1 || len(mcp.Entries[0].Pointer) != 1 || mcp.Entries[0].Pointer[0] != "mcp" {
		t.Fatalf("fixture expects one recorded mcp block, got %+v", mcp.Entries)
	}
	intent := Intent{
		Schema:       IntentSchema,
		Harness:      "codex",
		ConfigRoot:   opts.ConfigRoot,
		RootIdentity: rec.RootIdentity,
		GatewayURL:   opts.GatewayURL,
		StartedAt:    "2026-11-02T00:00:00Z",
		Files:        []FileRecord{mcp},
	}
	data, err := json.MarshalIndent(intent, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(state, intentDir), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(intentPath(state, "codex"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(filepath.Join(state, recordDir)); err != nil {
		t.Fatal(err)
	}

	// The rerun also installs the managed skill, which is a second block in the
	// same file: it must not overwrite the earlier block's evidence.
	opts.NoPrompt = false
	if _, err := Setup(integ, opts); err != nil {
		t.Fatalf("recovering setup failed: %v", err)
	}
	recovered, err := loadRecord(state, "codex")
	if err != nil || recovered == nil {
		t.Fatalf("recovering setup wrote no record: %v", err)
	}
	found := false
	for _, fr := range recovered.Files {
		if fr.Path != configFile {
			continue
		}
		for _, entry := range fr.Entries {
			if len(entry.Pointer) == 1 && entry.Pointer[0] == "mcp" {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("the committed mcp block lost its ownership: %+v", recovered.Files)
	}

	report, err := Unsetup(integ, opts)
	if err != nil {
		t.Fatalf("unsetup failed: %v", err)
	}
	if report.Status != "removed" || len(report.Conflicts) != 0 {
		t.Fatalf("unsetup after recovery reported %s %+v", report.Status, report.Conflicts)
	}
	// config.toml did not exist before AMG created it, so a complete unsetup
	// removes the file itself; either way no AMG block may survive.
	if remaining, readErr := os.ReadFile(configFile); readErr == nil && strings.Contains(string(remaining), "[mcp_servers.amg]") {
		t.Fatalf("unsetup left the adopted block behind:\n%s", remaining)
	}
}

// TestEntryBindsPersistedCredentialToItsGateway proves the generated entry only
// installs the recorded token while the effective URL is still that gateway, so
// pointing AMG_URL elsewhere does not carry the first gateway's credential over.
func TestEntryBindsPersistedCredentialToItsGateway(t *testing.T) {
	opts := Options{GatewayURL: "http://127.0.0.1:17890", TokenFile: "/tmp/amg-token"}
	entry, err := entryBytes(extensionLayout{InstalledEntry: "index.ts"}, opts)
	if err != nil {
		t.Fatalf("entryBytes failed: %v", err)
	}
	text := string(entry)
	if !strings.Contains(text, "__amgGatewayKey(process.env.AMG_URL) === __amgGatewayKey(") {
		t.Fatalf("entry does not bind the credential to its gateway:\n%s", text)
	}
	if strings.Contains(text, `process.env.AMG_TOKEN_FILE ||= "/tmp/amg-token"`) {
		t.Fatalf("entry still assigns the credential unconditionally:\n%s", text)
	}

	plain, err := entryBytes(extensionLayout{InstalledEntry: "index.ts"}, Options{GatewayURL: "http://127.0.0.1:17890"})
	if err != nil {
		t.Fatalf("entryBytes failed: %v", err)
	}
	if strings.Contains(string(plain), "__amgGatewayKey") {
		t.Fatalf("entry without a credential carries the binding guard:\n%s", plain)
	}
}
