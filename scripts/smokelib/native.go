package smokelib

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// runtimeEntry is the documented RuntimeEntry a Runtime returns for the session it
// created: a command an operator attaches to, a url, and the kind that says which.
type runtimeEntry struct {
	Kind    string   `json:"kind"`
	URL     string   `json:"url,omitempty"`
	Command []string `json:"command,omitempty"`
}

// decodeRuntimeEntry decodes the user-facing entry a Runtime returned for the
// session it created.
func decodeRuntimeEntry(raw json.RawMessage) (runtimeEntry, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return runtimeEntry{}, false
	}
	var entry runtimeEntry
	if err := json.Unmarshal(raw, &entry); err != nil {
		return runtimeEntry{}, false
	}
	return entry, true
}

// nativeShape names the native command family one Runtime entry belongs to, so
// the created session's transcript is resolved from the record that family
// actually prints instead of from a guessed layout.
type nativeShape string

const (
	// nativeShapeHerdr: the entry is "<prefix> herdr --session S agent attach A",
	// and the agent's own record - the one naming its transcript - is read with
	// "agent get A" over the same prefix.
	nativeShapeHerdr nativeShape = "herdr"
	// nativeShapeTern: the entry shows the created session in the local Tern -
	// "<tern> ctl session switch <name>" - and the pane's own record - the one
	// naming its OMP transcript - is read with "tern inspect --json" on the host
	// that owns the session, named by the Runtime's own session reference.
	nativeShapeTern nativeShape = "tern"
)

// dropFlag returns argv without the given flag.
func dropFlag(argv []string, flag string) []string {
	out := make([]string, 0, len(argv))
	for _, arg := range argv {
		if arg != flag {
			out = append(out, arg)
		}
	}
	return out
}

// joinArgv concatenates string and []string segments into one argv copy.
func joinArgv(parts ...any) []string {
	out := []string{}
	for _, part := range parts {
		switch value := part.(type) {
		case string:
			out = append(out, value)
		case []string:
			out = append(out, value...)
		}
	}
	return out
}

// nativeTransportKind classifies the transport a native session's files and commands travel through.
type nativeTransportKind string

const (
	nativeTransportLocal nativeTransportKind = "local"
	nativeTransportSSH   nativeTransportKind = "ssh"
)

// nativeTransport is the typed transport that reaches one created native session:
// whether it runs on this machine or over ssh, with its exact ssh prefix and native
// executable. The transport is resolved authoritatively from the Runtime's own
// reference and entry, never guessed from executable names, and an unknown transport
// is refused rather than falling back to local files.
type nativeTransport struct {
	Kind      nativeTransportKind
	Target    string
	SSHPrefix []string
	Binary    string
}

// Command builds an execution argv for this transport with the given native subcommand.
// Remote arguments and binary are safely quoted for the remote shell.
func (t nativeTransport) Command(subcmd ...string) ([]string, error) {
	switch t.Kind {
	case nativeTransportLocal:
		if strings.TrimSpace(t.Binary) == "" {
			return nil, errors.New("refuse to build native command: local transport has no executable configured")
		}
		return append([]string{t.Binary}, subcmd...), nil
	case nativeTransportSSH:
		if len(t.SSHPrefix) == 0 {
			return nil, errors.New("refuse to build native command: ssh transport has no ssh prefix configured")
		}
		if strings.TrimSpace(t.Binary) == "" {
			return nil, errors.New("refuse to build native command: ssh transport has no remote executable configured")
		}
		remoteArgs := []string{nativeShellQuote(t.Binary)}
		for _, s := range subcmd {
			remoteArgs = append(remoteArgs, nativeShellQuote(s))
		}
		return joinArgv(t.SSHPrefix, remoteArgs), nil
	default:
		return nil, fmt.Errorf("refuse to build native command: unknown native transport %q (target=%q)", t.Kind, t.Target)
	}
}

// ReadFile reads one file over this transport: locally when the transport is local,
// and via cat over ssh when the transport is ssh. An unknown or unconfigured
// transport is refused rather than falling back to local files.
func (t nativeTransport) ReadFile(path string, timeout time.Duration) ([]byte, error) {
	switch t.Kind {
	case nativeTransportLocal:
		return os.ReadFile(path)
	case nativeTransportSSH:
		if len(t.SSHPrefix) == 0 {
			return nil, errors.New("refuse to read remote native file: ssh transport has no ssh prefix configured")
		}
		remoteCmd := joinArgv(t.SSHPrefix, "cat", nativeShellQuote(path))
		out, err := runNativeCapture(remoteCmd, timeout)
		if err != nil {
			return []byte(out), err
		}
		return []byte(out), nil
	default:
		return nil, fmt.Errorf("refuse to read native file: unknown native transport %q (target=%q)", t.Kind, t.Target)
	}
}

// ReleaseFile creates one release file over this transport: locally when the
// transport is local, and through one bounded remote shell command when it is
// ssh. It is the writing counterpart of ReadFile and follows the same refusal
// rules, so a fixture can release a gate on the very host it reads that session's
// transcript from, and an unknown or unconfigured transport is refused instead of
// silently writing on this machine.
func (t nativeTransport) ReleaseFile(path string, timeout time.Duration) error {
	if strings.TrimSpace(path) == "" {
		return errors.New("refuse to release native gate: no path was given")
	}
	switch t.Kind {
	case nativeTransportLocal:
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		return os.WriteFile(path, []byte("released\n"), 0o644)
	case nativeTransportSSH:
		if len(t.SSHPrefix) == 0 {
			return errors.New("refuse to release remote native gate: ssh transport has no ssh prefix configured")
		}
		releaseCmd := "mkdir -p " + nativeShellQuote(filepath.Dir(path)) + " && : > " + nativeShellQuote(path)
		if _, err := runNativeCapture(joinArgv(t.SSHPrefix, releaseCmd), timeout); err != nil {
			return fmt.Errorf("release native gate %s on %q: %w", path, t.Target, err)
		}
		return nil
	default:
		return fmt.Errorf("refuse to release native gate: unknown native transport %q (target=%q)", t.Kind, t.Target)
	}
}

// nativeHerdrCommands derives the Herdr agent's own read-only commands and typed
// transport from the entry and reference the Runtime returned.
func nativeHerdrCommands(entry []string, rawRef string) (readCmd, getCmd []string, agent string, transport nativeTransport, ok bool) {
	argv := dropFlag(entry, "-t")
	for i := range len(argv) - 2 {
		if argv[i] == "agent" && argv[i+1] == "attach" {
			agent = argv[i+2]
			readCmd = joinArgv(argv[:i+1], "read", agent, argv[i+3:])
			getCmd = joinArgv(argv[:i+1], "get", agent, argv[i+3:])

			target := "local"
			if strings.HasPrefix(rawRef, "herdr://") {
				trimmed := strings.TrimPrefix(rawRef, "herdr://")
				parts := strings.Split(trimmed, "/")
				if len(parts) > 0 && parts[0] != "" {
					target = parts[0]
				}
			}

			if len(argv) > 0 && argv[0] == "ssh" {
				var prefix []string
				binary := "herdr"
				for j := range i {
					if argv[j] == "--session" && j > 0 {
						binary = argv[j-1]
						prefix = argv[:j-1]
						break
					}
				}
				if len(prefix) == 0 {
					if i > 1 {
						binary = argv[i-1]
						prefix = argv[:i-1]
					} else {
						prefix = []string{"ssh"}
					}
				}
				transport = nativeTransport{
					Kind:      nativeTransportSSH,
					Target:    target,
					SSHPrefix: prefix,
					Binary:    binary,
				}
			} else {
				binary := "herdr"
				for j := range i {
					if argv[j] == "--session" && j > 0 {
						binary = argv[j-1]
						break
					}
				}
				transport = nativeTransport{
					Kind:   nativeTransportLocal,
					Target: target,
					Binary: binary,
				}
			}
			return readCmd, getCmd, agent, transport, true
		}
	}
	return nil, nil, "", nativeTransport{}, false
}

// nativeTernSessionSwitch recognises the entry Tern returns for a created
// session - "<tern> ctl session switch <name>" - and returns the native session
// name it shows and the Tern CLI that runs it. The CLI is the one this machine
// runs, so the entry opens the session on the operator's screen even when the
// session itself lives on another host.
func nativeTernSessionSwitch(entry []string) (name, binary string, ok bool) {
	if len(entry) == 0 {
		return "", "", false
	}
	for i := 1; i+3 < len(entry); i++ {
		if entry[i] == "ctl" && entry[i+1] == "session" && entry[i+2] == "switch" {
			name = strings.TrimSpace(entry[i+3])
			if name == "" {
				return "", "", false
			}
			return name, entry[0], true
		}
	}
	return "", "", false
}

// nativeEntryDisplay resolves how this machine opens one created session: the
// local program the Runtime's entry runs and the native session it shows. A Tern
// entry - "<tern> ctl session switch <name>" - is that display command: this
// machine's own Tern shows the session in the operator's window, including a
// session whose pane lives on another host, which is why the entry is local for
// every target. The command keeps its real semantics: it reaches a window and
// reports its own error when none is available, so this resolves what the entry
// names and whether this machine can run it, never that a window opened. An entry
// of another shape, or one whose program this machine cannot run, is reported as
// such instead of being assumed openable.
func nativeEntryDisplay(trigger wireTrigger) (binary, name, problem string) {
	entry, ok := decodeRuntimeEntry(trigger.Entry)
	if !ok {
		return "", "", ""
	}
	if !strings.EqualFold(strings.TrimSpace(entry.Kind), "command") || len(entry.Command) == 0 {
		return "", "", ""
	}
	name, binary, ok = nativeTernSessionSwitch(entry.Command)
	if !ok {
		return "", "", ""
	}
	program := binary
	if !strings.ContainsRune(program, os.PathSeparator) {
		resolved, err := exec.LookPath(program)
		if err != nil {
			return binary, name, fmt.Sprintf("the entry program %q is not on this machine: %v", binary, err)
		}
		program = resolved
	}
	info, err := os.Stat(program)
	if err != nil {
		return binary, name, fmt.Sprintf("the entry program %q is not on this machine: %v", binary, err)
	}
	if info.IsDir() {
		return binary, name, fmt.Sprintf("the entry program %q is a directory", binary)
	}
	if info.Mode().Perm()&0o111 == 0 {
		return binary, name, fmt.Sprintf("the entry program %q is not executable", binary)
	}
	return binary, name, ""
}

// nativeRuntimeRef is one Runtime's own reference to the session it created, as
// the provider reports it: the Runtime target id, the native session name and the
// native pane, so every later read and end is scoped to exactly this session.
type nativeRuntimeRef struct {
	Target string
	Name   string
	Pane   string
}

// parseNativeRuntimeRef reads a Runtime session reference of the form
// "tern://<runtime id>/session/<native name>/block/<native pane>". The id is kept
// exactly as the Runtime declared it - it is the durable name of an execution
// target, not a host alias - and a reference of another shape is reported as
// missing instead of being guessed at.
func parseNativeRuntimeRef(raw string) (nativeRuntimeRef, bool) {
	const scheme = "tern://"
	text := strings.TrimSpace(raw)
	if !strings.HasPrefix(text, scheme) {
		return nativeRuntimeRef{}, false
	}
	fields := strings.Split(strings.Trim(strings.TrimPrefix(text, scheme), "/"), "/")
	if len(fields) != 5 || fields[1] != "session" || fields[3] != "block" {
		return nativeRuntimeRef{}, false
	}
	ref := nativeRuntimeRef{Target: fields[0], Name: fields[2], Pane: fields[4]}
	if ref.Target == "" || ref.Name == "" || ref.Pane == "" {
		return nativeRuntimeRef{}, false
	}
	return ref, true
}

// nativeTernReach is how this machine reaches one Runtime target's native session:
// the ssh alias that reaches the host, empty for this machine, and the native CLI
// to run there.
type nativeTernReach struct {
	SSH string
	CLI string
}

// nativeTernSSHOptions are the non-interactive options every remote native command
// travels with, so a read or an end never hangs or prompts on an unreachable host.
var nativeTernSSHOptions = []string{"-o", "BatchMode=yes", "-o", "ConnectTimeout=5"}

// nativeTernTargetConfig holds the exact configuration mapping for a remote target.
type nativeTernTargetConfig struct {
	NativeHost string
	SSHHostEnv string
	DefaultSSH string
	BinEnv     string
	DefaultBin string
}

// nativeTernDeclaredTargets maps the known Tern runtime target IDs and host names to their
// explicit provider environment variable names and baseline defaults.
var nativeTernDeclaredTargets = map[string]nativeTernTargetConfig{
	"tern-host-c1": {
		NativeHost: "host-c1",
		SSHHostEnv: "AMG_TERN_SSH_HOST_C1",
		DefaultSSH: "host-c1",
		BinEnv:     "AMG_TERN_BIN_HOST_C1",
		DefaultBin: "/root/.local/bin/tern",
	},
	"tern-box-c1": {
		NativeHost: "box-c1",
		SSHHostEnv: "AMG_TERN_SSH_HOST_BOX_C1",
		DefaultSSH: "box-c1",
		BinEnv:     "AMG_TERN_BIN_BOX_C1",
		DefaultBin: "/opt/homebrew/bin/tern",
	},
	"host-c1": {
		NativeHost: "host-c1",
		SSHHostEnv: "AMG_TERN_SSH_HOST_C1",
		DefaultSSH: "host-c1",
		BinEnv:     "AMG_TERN_BIN_HOST_C1",
		DefaultBin: "/root/.local/bin/tern",
	},
	"box-c1": {
		NativeHost: "box-c1",
		SSHHostEnv: "AMG_TERN_SSH_HOST_BOX_C1",
		DefaultSSH: "box-c1",
		BinEnv:     "AMG_TERN_BIN_BOX_C1",
		DefaultBin: "/opt/homebrew/bin/tern",
	},
}

// resolveEnv resolves an environment key, preferring the provider manifest env lookup
// before falling back to ambient os.LookupEnv. Explicit declarations in manifest
// (including empty values) take precedence over ambient environment values.
func resolveEnv(lookup func(string) (string, bool), key string) string {
	if lookup != nil {
		if val, ok := lookup(key); ok {
			return strings.TrimSpace(val)
		}
	}
	return strings.TrimSpace(os.Getenv(key))
}

// nativeTernRemoteHost resolves which known host one Runtime target id reaches,
// with that host's ssh alias and native CLI. The Runtime id is not rewritten into
// the reference - the id stays the authority there - it is only matched against the
// explicit mapping table, so a provider that declares tern-host-c1 or tern-box-c1
// resolves without guesswork.
func nativeTernRemoteHost(runtimeID string, envLookup func(string) (string, bool)) (nativeTernReach, error) {
	value := strings.ToLower(strings.TrimSpace(runtimeID))
	cfg, ok := nativeTernDeclaredTargets[value]
	if !ok {
		return nativeTernReach{}, fmt.Errorf("no native host mapping is declared for Runtime target %q", runtimeID)
	}
	alias := resolveEnv(envLookup, cfg.SSHHostEnv)
	if alias == "" {
		alias = cfg.DefaultSSH
	}
	cli := resolveEnv(envLookup, cfg.BinEnv)
	if cli == "" {
		cli = cfg.DefaultBin
	}
	return nativeTernReach{SSH: alias, CLI: cli}, nil
}

// nativeSessionRefs derives this created session's native handles: the read-only
// command a human or this program uses, the metadata command that resolves the
// session's own transcript, the native handle the record is keyed by, and the
// typed transport for reads and cleanup. A Tern session is attributed through the
// Runtime's own session reference, which names the target, the native session name
// and the pane, and the entry must show that very session, so a later read or end
// can never reach another session. Nothing here inspects a shared workspace
// directory and there is no newest-file fallback: an entry or reference of another
// shape is reported as missing proof, not guessed.
func nativeSessionRefs(trigger wireTrigger, envLookup func(string) (string, bool)) (readCmd, getCmd []string, agent string, shape nativeShape, transport nativeTransport, err error) {
	entry, ok := decodeRuntimeEntry(trigger.Entry)
	if !ok {
		return nil, nil, "", "", nativeTransport{}, errors.New("the Runtime returned no entry for the created session")
	}
	if !strings.EqualFold(strings.TrimSpace(entry.Kind), "command") || len(entry.Command) == 0 {
		return nil, nil, "", "", nativeTransport{}, fmt.Errorf("the returned entry is kind %q (%q) without an attachable command", entry.Kind, entry.URL)
	}
	if readCmd, getCmd, agent, herdrTransport, ok := nativeHerdrCommands(entry.Command, trigger.RuntimeSessionRef); ok {
		return readCmd, getCmd, agent, nativeShapeHerdr, herdrTransport, nil
	}
	name, binary, ok := nativeTernSessionSwitch(entry.Command)
	if !ok {
		return nil, nil, "", "", nativeTransport{}, fmt.Errorf("the returned entry %v is not a known interactive native command", entry.Command)
	}
	ref, ok := parseNativeRuntimeRef(trigger.RuntimeSessionRef)
	if !ok {
		return nil, nil, "", "", nativeTransport{}, fmt.Errorf("the Runtime reported session reference %q, which names no native target, session and pane", trigger.RuntimeSessionRef)
	}
	if name != ref.Name {
		return nil, nil, "", "", nativeTransport{}, fmt.Errorf("the entry shows native session %q while the Runtime reference names %q", name, ref.Name)
	}
	if isLocalRuntimeID(ref.Target) {
		localBin := binary
		if override := resolveEnv(envLookup, "AMG_TERN_BIN_LOCAL"); override != "" {
			localBin = override
		}
		transport = nativeTransport{
			Kind:   nativeTransportLocal,
			Target: ref.Target,
			Binary: localBin,
		}
	} else {
		reach, err := nativeTernRemoteHost(ref.Target, envLookup)
		if err != nil {
			return nil, nil, "", "", nativeTransport{}, fmt.Errorf("resolve remote native transport for %q: %w", ref.Target, err)
		}
		transport = nativeTransport{
			Kind:      nativeTransportSSH,
			Target:    ref.Target,
			SSHPrefix: joinArgv([]string{"ssh"}, nativeTernSSHOptions, "--", reach.SSH),
			Binary:    reach.CLI,
		}
	}
	inspect, err := transport.Command("inspect", "--json")
	if err != nil {
		return nil, nil, "", "", nativeTransport{}, fmt.Errorf("derive native inspect command: %w", err)
	}
	return inspect, inspect, ref.Pane, nativeShapeTern, transport, nil
}

func (e *env) nativeSessionRefs(trigger wireTrigger) ([]string, []string, string, nativeShape, nativeTransport, error) {
	var lookup func(string) (string, bool)
	if e != nil {
		lookup = e.providerEnv
	}
	return nativeSessionRefs(trigger, lookup)
}

// runNativeCapture runs one derived native command to completion in its own
// process group with bounded WaitDelay, so child processes holding pipes open
// can never hang the verification run indefinitely.
func runNativeCapture(argv []string, timeout time.Duration) (string, error) {
	if len(argv) == 0 {
		return "", errors.New("empty native command")
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Env = os.Environ()
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.WaitDelay = 2 * time.Second
	cmd.Cancel = func() error {
		if cmd.Process != nil && cmd.Process.Pid > 0 {
			return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		}
		return nil
	}
	out, err := cmd.CombinedOutput()
	if ctx.Err() == context.DeadlineExceeded {
		return string(out), fmt.Errorf("native read timed out after %s", timeout)
	}
	if err != nil {
		return string(out), err
	}
	return string(out), nil
}

// nativeInitialInput returns the initial user entry of one native transcript: the
// input the native agent actually received. The provider hands the body to the
// agent as a file, which the agent frames as <file name="..."> ... </file>, and the
// framed entry is the delivered input, so the framing is kept rather than stripped.
// A transcript with no user entry has nothing to prove.
func nativeInitialInput(raw []byte) (string, error) {
	for _, line := range strings.Split(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var record struct {
			Type    string `json:"type"`
			Message struct {
				Role    string `json:"role"`
				Content []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			} `json:"message"`
		}
		if json.Unmarshal([]byte(line), &record) != nil || record.Type != "message" || record.Message.Role != "user" {
			continue
		}
		parts := make([]string, 0, len(record.Message.Content))
		for _, part := range record.Message.Content {
			if part.Type == "text" && part.Text != "" {
				parts = append(parts, part.Text)
			}
		}
		if body := strings.TrimSpace(strings.Join(parts, "\n")); body != "" {
			return body, nil
		}
	}
	return "", nil
}

// nativeShellQuote wraps one argument so a remote shell passes it through
// unchanged: ssh joins the remote argv with spaces, so a path with a space or a
// shell metacharacter would otherwise be re-split or re-interpreted.
func nativeShellQuote(word string) string {
	if word != "" && !strings.ContainsAny(word, " \t\n'\"\\$`&|;<>()*?[]{}!#~") {
		return word
	}
	return "'" + strings.ReplaceAll(word, "'", `'\''`) + "'"
}

// readNativeFile reads one file the native record names through its typed
// transport: a local read when the transport is local, and cat over ssh when
// the transport is ssh. An unknown or unconfigured transport is refused rather
// than falling back to local files.
func readNativeFile(transport nativeTransport, path string, timeout time.Duration) ([]byte, error) {
	return transport.ReadFile(path, timeout)
}

// nativeTranscript resolves the transcript the created session itself writes and
// reads it over the transport its own entry points at. There is deliberately no
// fallback to "the newest transcript in a shared workspace": a later attempt can
// never be credited with an earlier attempt's session.
func nativeTranscript(getCmd []string, agent string, shape nativeShape, transport nativeTransport, timeout time.Duration) (string, []byte, error) {
	out, err := runNativeCapture(getCmd, timeout)
	raw, ok := nativeJSONValue(out)
	if !ok {
		if err != nil {
			return "", nil, err
		}
		return "", nil, errors.New("the native record is not a JSON object")
	}
	path, err := nativeTranscriptPath(raw, agent, shape)
	if err != nil {
		return "", nil, err
	}
	body, err := readNativeFile(transport, path, timeout)
	if err != nil {
		return path, nil, fmt.Errorf("read the native transcript %q: %w", path, err)
	}
	return path, body, nil
}

// nativeTranscriptPath extracts the transcript path one session's own native
// record names: Herdr reports it under result.agent.agent_session.value, Tern
// reports the omp_session_file of the very pane the entry names, so two sessions
// one Runtime created are never confused for each other.
func nativeTranscriptPath(raw []byte, agent string, shape nativeShape) (string, error) {
	switch shape {
	case nativeShapeTern:
		var record struct {
			Panes []struct {
				Pane           json.Number `json:"pane"`
				OMPSessionFile string      `json:"omp_session_file"`
			} `json:"panes"`
		}
		if err := json.Unmarshal(raw, &record); err != nil {
			return "", err
		}
		for _, pane := range record.Panes {
			if !sameNativeHandle(pane.Pane.String(), agent) || strings.TrimSpace(pane.OMPSessionFile) == "" {
				continue
			}
			return strings.TrimSpace(pane.OMPSessionFile), nil
		}
		return "", fmt.Errorf("the native record names no pane %s with an OMP transcript", agent)
	default:
		var record struct {
			Result struct {
				Agent struct {
					AgentSession struct {
						Value string `json:"value"`
					} `json:"agent_session"`
				} `json:"agent"`
			} `json:"result"`
		}
		if err := json.Unmarshal(raw, &record); err != nil {
			return "", err
		}
		value := strings.TrimSpace(record.Result.Agent.AgentSession.Value)
		if value == "" {
			return "", errors.New("the native agent record names no transcript")
		}
		return value, nil
	}
}

// sameNativeHandle reports whether two native identifiers name the same handle.
// A provider may print an id it also hands back as a string, so equal numeric
// values compare equal instead of depending on one spelling.
func sameNativeHandle(a, b string) bool {
	a, b = strings.TrimSpace(a), strings.TrimSpace(b)
	if a == b {
		return true
	}
	left, leftErr := strconv.ParseUint(a, 10, 64)
	right, rightErr := strconv.ParseUint(b, 10, 64)
	return leftErr == nil && rightErr == nil && left == right
}

// nativeJSONValue decodes the first complete JSON object in one native command's
// output. A native CLI may print a single line, pretty-print the record across
// many lines, or mix warnings into the same stream, so the object is located by
// decoding rather than assumed to be one line.
func nativeJSONValue(text string) ([]byte, bool) {
	for offset := 0; offset < len(text); {
		index := strings.IndexByte(text[offset:], '{')
		if index < 0 {
			return nil, false
		}
		start := offset + index
		decoder := json.NewDecoder(strings.NewReader(text[start:]))
		decoder.UseNumber()
		var value json.RawMessage
		if err := decoder.Decode(&value); err == nil {
			return value, true
		}
		offset = start + 1
	}
	return nil, false
}
