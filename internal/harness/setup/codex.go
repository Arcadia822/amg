package setup

import (
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/arcadia/amg/internal/harness"
)

// Codex keeps its user configuration in CODEX_HOME (default ~/.codex). AMG
// installs a stdio MCP bridge, one SessionStart hook that registers the
// authoritative Codex session id, and a managed skill that carries the runtime
// behavior. It never invents CODEX_SESSION_ID and never edits global AGENTS.md;
// the hook payload and the bridge's own turn metadata are the only identities.
//
// This is a user-level install, so it owns no run: the hook writes no session id
// for the bridge to reuse, and the bridge refuses a tools/call that carries no
// turn metadata instead of borrowing another session's id.
func setupCodex(integ harness.Integration, opts Options, report *Report) (*Report, error) {
	root := opts.ConfigRoot
	amgDir := filepath.Join(root, "amg")
	bridgePath := filepath.Join(amgDir, "amg_mcp_bridge.py")
	startPath := filepath.Join(amgDir, "session_start.sh")
	skillPath := filepath.Join(amgDir, "skills", "amg-runtime", "SKILL.md")
	configPath := filepath.Join(root, "config.toml")
	hooksPath := filepath.Join(root, "hooks.json")

	source, _, err := ResolveExtensionSource(opts.ExtensionSource, opts.AMGBinary)
	if err != nil {
		return report, err
	}
	bridgeSource, err := fs.ReadFile(source, "codex/amg_mcp_bridge.py")
	if err != nil {
		return report, fmt.Errorf("failed to read codex/amg_mcp_bridge.py: %w", err)
	}
	bridge := strings.ReplaceAll(string(bridgeSource), "@AMG_URL@", pythonStringContent(opts.GatewayURL))
	bridge = strings.ReplaceAll(bridge, "@AMG_TOKEN_FILE@", pythonStringContent(opts.TokenFile))
	// Empty means "this deployment owns no run": the bridge has no run-scoped
	// session id file, so a call without turn metadata fails closed.
	bridge = strings.ReplaceAll(bridge, "@AMG_SESSION_ID_FILE@", "")

	files := []struct {
		path    string
		content []byte
		mode    os.FileMode
	}{
		{bridgePath, []byte(bridge), 0o600},
		{startPath, []byte(codexSessionStartScript(opts)), 0o600},
	}
	if !opts.NoPrompt {
		files = append(files, struct {
			path    string
			content []byte
			mode    os.FileMode
		}{skillPath, []byte(amgSkill("amg-runtime")), 0o600})
	}

	if !opts.DryRun {
		release, err := acquireWriterLock(opts.StateDir)
		if err != nil {
			return report, err
		}
		defer release()
	}
	rec, err := loadRecord(opts.StateDir, integ.ID)
	if err != nil {
		return report, err
	}
	if !checkRecordRoot(rec, opts, report) {
		return report, nil
	}
	if rec == nil {
		rec = &Record{Harness: integ.ID}
	}
	rec.ConfigRoot = opts.ConfigRoot
	rec.GatewayURL = opts.GatewayURL
	rec.TokenFile = opts.TokenFile
	rec.AMGBinary = opts.AMGBinary

	for _, file := range files {
		if err := applyOwnedFile(integ, opts, report, rec, file.path, file.content, file.mode); err != nil {
			return report, err
		}
	}

	mcpBlock := blockContent("mcp", fmt.Sprintf(`[mcp_servers.amg]
command = "python3"
args = [%s]
startup_timeout_sec = 120
startup_readiness = "catalog"`, tomlQuote(bridgePath)))
	if err := applyTextBlock(integ, opts, report, rec, configPath, "mcp", mcpBlock, 0o644); err != nil {
		return report, err
	}
	if !opts.NoPrompt {
		skillBlock := blockContent("skill", fmt.Sprintf(`[[skills.config]]
path = %s
enabled = true`, tomlQuote(skillPath)))
		if err := applyTextBlock(integ, opts, report, rec, configPath, "skill", skillBlock, 0o644); err != nil {
			return report, err
		}
	}
	hookCommand, _ := json.Marshal("bash " + shQuote(startPath))
	hookItem := fmt.Sprintf(`{"hooks":[{"type":"command","command":%s,"timeout":30}]}`, hookCommand)
	if err := applyJSONArrayItem(integ, opts, report, rec, hooksPath, []string{"hooks", "SessionStart"}, []byte(hookItem), 0o600); err != nil {
		return report, err
	}
	if report.Status == "" {
		report.Status = "unchanged"
	}
	report.Steps = append(report.Steps,
		"Approve the AMG SessionStart hook once in Codex; AMG never bypasses hook trust.",
		"Restart Codex so it loads the amg MCP server, hook, and skill.",
		"Call amg_apps in a Codex session to verify the gateway tool path.",
	)
	report.Notes = append(report.Notes,
		"Codex notification injection remains manual; the bridge supports pull-based tools and turn metadata only.",
		"The bridge identifies a call only by Codex's own turn metadata; it never reuses a shared session id across sessions.",
	)
	if opts.TokenFile == "" {
		report.Notes = append(report.Notes, "No --token-file recorded: the Codex bridge and hook send no Authorization header.")
	}
	return report, nil
}

func unsetupCodex(integ harness.Integration, opts Options, report *Report) (*Report, error) {
	if err := removeRecordedFiles(integ, opts, report); err != nil {
		return report, err
	}
	if report.Status == "" {
		report.Status = "removed"
	}
	if opts.DryRun || len(report.Conflicts) > 0 {
		return report, nil
	}
	pruneEmptyDirs(filepath.Join(opts.ConfigRoot, "amg"))
	report.Steps = append(report.Steps, "Restart Codex so it stops loading the removed amg server, hook, and skill.")
	return report, nil
}

func codexSessionStartScript(opts Options) string {
	var b strings.Builder
	b.WriteString("#!/bin/bash\n")
	b.WriteString("# Generated by `amg setup`. Owned by AMG; edits are reported and preserved.\n")
	b.WriteString("# Registers this session with the gateway. It writes no shared session id:\n")
	b.WriteString("# the bridge identifies each call from Codex's own turn metadata.\n")
	b.WriteString("set -u\n")
	fmt.Fprintf(&b, "export AMG_HOOK_URL=%s\n", shQuote(opts.GatewayURL))
	fmt.Fprintf(&b, "export AMG_HOOK_TOKEN_FILE=%s\n", shQuote(opts.TokenFile))
	b.WriteString(`payload=$(cat)
if [ -z "$payload" ]; then
  echo "amg codex session_start: no hook payload on stdin" >&2
  exit 1
fi
exec python3 - "$payload" <<'AMG_PY'
import json
import os
import sys
import urllib.request

payload = json.loads(sys.argv[1])
session_id = payload.get("session_id") or ""
workspace = payload.get("cwd") or ""
if not session_id:
    sys.stderr.write("amg codex session_start: payload carries no session_id\n")
    sys.exit(1)
if not workspace:
    sys.stderr.write("amg codex session_start: payload carries no cwd\n")
    sys.exit(1)

body = {
    "id": session_id,
    "kind": "session",
    "title": "Codex Session %s" % session_id[:8],
    "harness": "codex",
    "workspace": workspace,
    "status": "active",
    "connected": True,
    "launch_settings": {"harness": "codex", "workspace": workspace},
}
headers = {"Content-Type": "application/json"}
token_file = os.environ.get("AMG_HOOK_TOKEN_FILE") or ""
if token_file:
    try:
        with open(token_file, "r", encoding="utf-8") as handle:
            token = handle.read().strip()
    except OSError as exc:
        sys.stderr.write(
            "amg codex session_start: the configured AMG credential file %s could not be read (%s)\n"
            % (token_file, exc.strerror or exc.__class__.__name__)
        )
        sys.exit(1)
    if token:
        headers["Authorization"] = "Bearer " + token

request = urllib.request.Request(
    os.environ["AMG_HOOK_URL"].rstrip("/") + "/api/v1/sessions",
    data=json.dumps(body).encode("utf-8"),
    headers=headers,
    method="POST",
)
try:
    with urllib.request.urlopen(request, timeout=10) as response:
        if response.status >= 300:
            sys.stderr.write("amg codex session_start: registration HTTP %d\n" % response.status)
            sys.exit(1)
except Exception as exc:
    sys.stderr.write("amg codex session_start: registration failed: %s\n" % exc)
    sys.exit(1)
AMG_PY
`)
	return b.String()
}

func shQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\\''") + "'"
}

// tomlQuote renders one value as a TOML basic string. Only escapes TOML
// defines are emitted: Go's %q would produce \xNN, \a and \v, which TOML
// parsers reject, so a control character becomes \uXXXX.
func tomlQuote(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\b':
			b.WriteString(`\b`)
		case '\t':
			b.WriteString(`\t`)
		case '\n':
			b.WriteString(`\n`)
		case '\f':
			b.WriteString(`\f`)
		case '\r':
			b.WriteString(`\r`)
		default:
			if r < 0x20 || r == 0x7f {
				fmt.Fprintf(&b, `\u%04X`, r)
				continue
			}
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

// pythonStringContent renders one value for the inside of a double-quoted
// Python string literal. The bridge template carries the placeholders inside
// quotes, so a raw substitution let a legal path containing a quote or a
// backslash end the literal: the installed bridge then either failed to parse
// or read a different path. Every character the literal treats specially is
// escaped here; control characters become escapes so a newline cannot end the
// statement either.
func pythonStringContent(s string) string {
	var b strings.Builder
	for _, r := range s {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if r < 0x20 || r == 0x7f {
				fmt.Fprintf(&b, `\x%02x`, r)
				continue
			}
			b.WriteRune(r)
		}
	}
	return b.String()
}
