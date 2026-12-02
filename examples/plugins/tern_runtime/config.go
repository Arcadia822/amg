package main

import (
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

// TargetConfig describes one Tern or tmux execution target: where the CLI lives
// and how this machine reaches it.
type TargetConfig struct {
	ID      string
	Name    string
	Backend string

	// SSHHost is empty for the local target, and the existing SSH config alias
	// for a remote one. Every remote native invocation travels through `ssh
	// <alias>`, never through a gateway-side runner.
	SSHHost string

	// TernPath is the native Tern CLI on the target itself.
	TernPath string

	// TmuxPath is the native tmux CLI on the target itself.
	TmuxPath string

	// OMPPath is the Harness the session launches on the target.
	OMPPath string

	// CodexPath is the local Codex CLI for the local target. It is resolved
	// from AMG_TERN_CODEX_BIN_LOCAL, PATH, or ~/.local/bin/codex.
	CodexPath string

	// AgyPath is the local Antigravity CLI for the local target. It is resolved
	// from AMG_TERN_AGY_BIN_LOCAL, ~/.local/bin/agy, or PATH.
	AgyPath string

	// GatewayURLOverride is the address THIS target can reach the gateway at. It
	// is what lets a target's own loopback (an SSH reverse mapping) be used
	// explicitly instead of being guessed.
	GatewayURLOverride string

	// ExtraEnv is operator-private process environment handed to the launched
	// Harness on this target (for example a host-local egress proxy). It is
	// appended after the AMG contract variables, and it may never redefine them.
	ExtraEnv [][2]string
}

func (t TargetConfig) isTmux() bool {
	return t.Backend == BackendTmux
}

// ProviderConfig is the plugin's whole private configuration.
type ProviderConfig struct {
	JournalPath string

	// LocalTernPath is the Tern CLI of the machine the gateway runs this plugin
	// on. Every interaction entry is a command a user runs HERE, so it is always
	// this binary, never the target's.
	LocalTernPath string

	// LocalTmuxPath is the tmux CLI of the machine the gateway runs this plugin
	// on, used for local tmux attach interaction entries.
	LocalTmuxPath string

	Targets map[string]TargetConfig
}

// Runtime ids. They are this plugin's own frozen identities: a Runtime id is a
// durable snapshot key that survives plugin removal, so two Runtime providers
// may never share one.
const (
	RuntimeIDLocal     = "tern-local"
	RuntimeIDHostC1    = "tern-host-c1"
	RuntimeIDBoxC1     = "tern-box-c1"
	RuntimeIDTmuxLocal = "tmux-local"

	BackendTern = "tern"
	BackendTmux = "tmux"
)

// RemoteDirectory is the provider-owned, session-scoped directory on a target,
// relative to that target's home directory.
const RemoteDirectory = ".amg/extensions/tern_runtime"

var envKeyRegex = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// LoadConfig reads this plugin's own configuration from the environment. It
// fails instead of substituting a default for a value the operator set but that
// cannot be used as given.
func LoadConfig() (ProviderConfig, error) {
	localTmux := defaultLocalTmux()
	localTern, err := defaultLocalTern()
	if err != nil {
		if strings.TrimSpace(os.Getenv("AMG_TERN_BIN_LOCAL")) != "" || localTmux == "" {
			return ProviderConfig{}, err
		}
		localTern = ""
	}

	journalPath := os.Getenv("AMG_TERN_JOURNAL")
	if journalPath == "" {
		// Private user config directory, never the plugin source tree.
		base, cfgErr := os.UserConfigDir()
		if cfgErr != nil || base == "" {
			base = filepath.Join(os.Getenv("HOME"), ".config")
		}
		journalPath = filepath.Join(base, "amg", "tern_runtime", "tern.journal")
	}

	localEnv, err := parseTargetEnv("AMG_TERN_TARGET_ENV_LOCAL", os.Getenv("AMG_TERN_TARGET_ENV_LOCAL"))
	if err != nil {
		return ProviderConfig{}, err
	}
	hostC1Env, err := parseTargetEnv("AMG_TERN_TARGET_ENV_HOST_C1", os.Getenv("AMG_TERN_TARGET_ENV_HOST_C1"))
	if err != nil {
		return ProviderConfig{}, err
	}
	boxC1Env, err := parseTargetEnv("AMG_TERN_TARGET_ENV_BOX_C1", os.Getenv("AMG_TERN_TARGET_ENV_BOX_C1"))
	if err != nil {
		return ProviderConfig{}, err
	}

	globalRemoteGateway := os.Getenv("AMG_REMOTE_GATEWAY_URL")

	hostC1Gateway := os.Getenv("AMG_GATEWAY_URL_HOST_C1")
	if hostC1Gateway == "" {
		hostC1Gateway = globalRemoteGateway
	}
	boxC1Gateway := os.Getenv("AMG_GATEWAY_URL_BOX_C1")
	if boxC1Gateway == "" {
		boxC1Gateway = globalRemoteGateway
	}

	hostC1SSH := os.Getenv("AMG_TERN_SSH_HOST_C1")
	if hostC1SSH == "" {
		hostC1SSH = "host-c1"
	}
	boxC1SSH := os.Getenv("AMG_TERN_SSH_HOST_BOX_C1")
	if boxC1SSH == "" {
		boxC1SSH = "box-c1"
	}

	hostC1Tern := os.Getenv("AMG_TERN_BIN_HOST_C1")
	if hostC1Tern == "" {
		hostC1Tern = "/root/.local/bin/tern"
	}
	boxC1Tern := os.Getenv("AMG_TERN_BIN_BOX_C1")
	if boxC1Tern == "" {
		boxC1Tern = "/opt/homebrew/bin/tern"
	}
	hostC1OMP := os.Getenv("AMG_TERN_OMP_BIN_HOST_C1")
	if hostC1OMP == "" {
		hostC1OMP = "/usr/local/bin/omp"
	}
	boxC1OMP := os.Getenv("AMG_TERN_OMP_BIN_BOX_C1")
	if boxC1OMP == "" {
		boxC1OMP = "/opt/homebrew/bin/omp"
	}

	localOMP := defaultLocalOMP()
	localCodex := defaultLocalCodex()
	localAgy := defaultLocalAgy()

	boxC1Local := strings.TrimSpace(os.Getenv("AMG_TERN_BOX_C1_LOCAL")) == "1"
	boxC1Target := TargetConfig{
		ID:                 RuntimeIDBoxC1,
		Name:               "box-c1 Tern",
		Backend:            BackendTern,
		SSHHost:            boxC1SSH,
		TernPath:           boxC1Tern,
		OMPPath:            boxC1OMP,
		GatewayURLOverride: boxC1Gateway,
		ExtraEnv:           boxC1Env,
	}
	if boxC1Local {
		boxC1LocalEnv := boxC1Env
		if len(boxC1LocalEnv) == 0 {
			boxC1LocalEnv = localEnv
		}
		boxC1Target = TargetConfig{
			ID:        RuntimeIDBoxC1,
			Name:      "box-c1 Tern",
			Backend:   BackendTern,
			TernPath:  localTern,
			OMPPath:   localOMP,
			CodexPath: localCodex,
			AgyPath:   localAgy,
			ExtraEnv:  boxC1LocalEnv,
		}
	}

	targets := map[string]TargetConfig{
		RuntimeIDLocal: {
			ID:        RuntimeIDLocal,
			Name:      "Local Tern",
			Backend:   BackendTern,
			TernPath:  localTern,
			OMPPath:   localOMP,
			CodexPath: localCodex,
			AgyPath:   localAgy,
			ExtraEnv:  localEnv,
		},
		RuntimeIDTmuxLocal: {
			ID:        RuntimeIDTmuxLocal,
			Name:      "Local tmux",
			Backend:   BackendTmux,
			TmuxPath:  localTmux,
			OMPPath:   localOMP,
			CodexPath: localCodex,
			AgyPath:   localAgy,
			ExtraEnv:  localEnv,
		},
		RuntimeIDHostC1: {
			ID:                 RuntimeIDHostC1,
			Name:               "host-c1 Tern",
			Backend:            BackendTern,
			SSHHost:            hostC1SSH,
			TernPath:           hostC1Tern,
			OMPPath:            hostC1OMP,
			GatewayURLOverride: hostC1Gateway,
			ExtraEnv:           hostC1Env,
		},
		RuntimeIDBoxC1: boxC1Target,
	}

	return ProviderConfig{
		JournalPath:   journalPath,
		LocalTernPath: localTern,
		LocalTmuxPath: localTmux,
		Targets:       targets,
	}, nil
}

// defaultLocalTern resolves the local Tern CLI. A macOS Tern.app install is used
// when it is actually there; otherwise the operator's PATH decides.
func defaultLocalTern() (string, error) {
	if explicit := strings.TrimSpace(os.Getenv("AMG_TERN_BIN_LOCAL")); explicit != "" {
		return explicit, nil
	}
	if path, err := exec.LookPath("tern"); err == nil {
		return path, nil
	}
	if home := os.Getenv("HOME"); home != "" {
		candidate := filepath.Join(home, ".local", "bin", "tern")
		if _, err := os.Stat(candidate); err == nil {
			return candidate, nil
		}
	}
	if _, err := os.Stat("/Applications/Tern.app/Contents/MacOS/tern"); err == nil {
		return "/Applications/Tern.app/Contents/MacOS/tern", nil
	}
	return "", fmt.Errorf("the local Tern CLI was not found; set AMG_TERN_BIN_LOCAL")
}

// defaultLocalCodex resolves the local Codex CLI for the local target.
func defaultLocalCodex() string {
	if explicit := strings.TrimSpace(os.Getenv("AMG_TERN_CODEX_BIN_LOCAL")); explicit != "" {
		return explicit
	}
	if home := os.Getenv("HOME"); home != "" {
		candidate := filepath.Join(home, ".local", "bin", "codex")
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}
	if path, err := exec.LookPath("codex"); err == nil {
		return path
	}
	return "codex"
}

// defaultLocalAgy resolves the local Antigravity CLI for the local target.
func defaultLocalAgy() string {
	if explicit := strings.TrimSpace(os.Getenv("AMG_TERN_AGY_BIN_LOCAL")); explicit != "" {
		return explicit
	}
	if home := os.Getenv("HOME"); home != "" {
		candidate := filepath.Join(home, ".local", "bin", "agy")
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}
	if path, err := exec.LookPath("agy"); err == nil {
		return path
	}
	return "agy"
}

// defaultLocalTmux resolves the local tmux CLI for the local target.
func defaultLocalTmux() string {
	for _, envKey := range []string{"AMG_TERN_TMUX_BIN_LOCAL", "AMG_TMUX_BIN_LOCAL"} {
		if explicit := strings.TrimSpace(os.Getenv(envKey)); explicit != "" {
			return explicit
		}
	}
	if path, err := exec.LookPath("tmux"); err == nil {
		return path
	}
	for _, candidate := range []string{"/opt/homebrew/bin/tmux", "/usr/local/bin/tmux"} {
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}
	return ""
}

// defaultLocalOMP resolves the Harness for the local target. Tern's own bundled
// OMP wins when present, because that is the build Tern panes run; otherwise the
// operator's PATH decides.
func defaultLocalOMP() string {
	if explicit := strings.TrimSpace(os.Getenv("AMG_TERN_OMP_BIN_LOCAL")); explicit != "" {
		return explicit
	}
	if home := os.Getenv("HOME"); home != "" {
		bundled := filepath.Join(home, "Library", "Application Support", "Tern", "omp", "bin", "omp")
		if _, err := os.Stat(bundled); err == nil {
			return bundled
		}
	}
	if path, err := exec.LookPath("omp"); err == nil {
		return path
	}
	return "omp"
}

// parseTargetEnv reads one target's extra process environment. Each entry is
// KEY=VALUE, entries are separated by newlines or semicolons.
//
// The AMG_ namespace belongs to the AMG contract this provider composes, so an
// entry that would redefine it is refused instead of silently winning. Values
// are never echoed: a malformed entry names its variable only, because an extra
// environment commonly carries a credential.
func parseTargetEnv(name, raw string) ([][2]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}

	var pairs [][2]string
	for _, entry := range strings.FieldsFunc(raw, func(r rune) bool {
		return r == '\n' || r == ';'
	}) {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		key, value, ok := strings.Cut(entry, "=")
		key = strings.TrimSpace(key)
		if !ok || !envKeyRegex.MatchString(key) {
			return nil, fmt.Errorf("%s contains an entry that is not KEY=VALUE", name)
		}
		if strings.HasPrefix(key, "AMG_") {
			return nil, fmt.Errorf("%s may not set %s: the AMG_ namespace is composed by this provider, not by target configuration", name, key)
		}
		pairs = append(pairs, [2]string{key, value})
	}
	return pairs, nil
}

func (c *ProviderConfig) ResolveTarget(targetID string) (TargetConfig, error) {
	if tc, ok := c.Targets[targetID]; ok {
		return tc, nil
	}
	return TargetConfig{}, fmt.Errorf("unknown runtime target %q (valid: %s, %s, %s, %s)",
		targetID, RuntimeIDLocal, RuntimeIDTmuxLocal, RuntimeIDHostC1, RuntimeIDBoxC1)
}

// ResolveGatewayURL determines the gateway URL the target can actually reach.
// A local target uses the request's URL. A remote target requires an explicit
// address that host can reach: its own loopback is not the gateway's, so a
// loopback URL fails closed unless an operator configured the target's own
// reachable address for it.
func (c *ProviderConfig) ResolveGatewayURL(targetID, reqGatewayURL string) (string, error) {
	tc, ok := c.Targets[targetID]
	if !ok {
		return "", fmt.Errorf("unknown runtime target %q", targetID)
	}

	if tc.SSHHost == "" {
		return reqGatewayURL, nil
	}

	if tc.GatewayURLOverride != "" {
		return tc.GatewayURLOverride, nil
	}

	parsed, err := url.Parse(reqGatewayURL)
	if err != nil {
		return "", fmt.Errorf("invalid gateway URL %q: %w", reqGatewayURL, err)
	}

	switch parsed.Hostname() {
	case "127.0.0.1", "localhost", "::1":
		return "", fmt.Errorf("remote runtime %q cannot reach loopback gateway URL %q; configure AMG_GATEWAY_URL_%s or AMG_REMOTE_GATEWAY_URL with an address reachable from that host",
			targetID, reqGatewayURL, strings.ToUpper(strings.ReplaceAll(strings.TrimPrefix(targetID, "tern-"), "-", "_")))
	}

	return reqGatewayURL, nil
}

var (
	requestIDRegex       = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,47}$`)
	ternSessionNameRegex = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	projectAbbrRegex     = regexp.MustCompile(`^[A-Z][A-Z0-9]{2,3}$`)
)

// TernSessionName derives the native Tern session name for one request.
//
// The name is the only native identifier this provider chooses: the ids Tern
// assigns come back as JSON and are never predicted. A request id that cannot
// form a safe name is refused rather than truncated, because a truncated name
// could silently collide with another request's session.
func TernSessionName(requestID string) (string, error) {
	id := strings.TrimSpace(requestID)
	if id == "" {
		return "", fmt.Errorf("request_id is required")
	}
	if !requestIDRegex.MatchString(id) {
		return "", fmt.Errorf("request_id %q cannot form a native Tern session name: it must be 1-48 characters of A-Z, a-z, 0-9, '.', '_' or '-' and start alphanumeric", id)
	}
	return "amg-" + id, nil
}

// ValidTernSessionName reports whether a name is one this provider may use as a
// native session name and as its own deployment directory name.
func ValidTernSessionName(name string) bool {
	return ternSessionNameRegex.MatchString(name)
}

const amgTernSessionFlag = "--amg-tern-session"

// extractTernSessionArg strips AMG's internal --amg-tern-session flag from
// req.Args so it never leaks to the launched harness. Supports both
// "--amg-tern-session=<NAME>" and "--amg-tern-session <NAME>".
func extractTernSessionArg(args []string) (explicit string, cleaned []string, err error) {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == amgTernSessionFlag {
			if i+1 >= len(args) {
				return "", nil, fmt.Errorf("%s requires a session name", amgTernSessionFlag)
			}
			i++
			explicit = strings.TrimSpace(args[i])
			if explicit == "" {
				return "", nil, fmt.Errorf("%s requires a non-empty session name", amgTernSessionFlag)
			}
			continue
		}
		if strings.HasPrefix(arg, amgTernSessionFlag+"=") {
			explicit = strings.TrimSpace(strings.TrimPrefix(arg, amgTernSessionFlag+"="))
			if explicit == "" {
				return "", nil, fmt.Errorf("%s requires a non-empty session name", amgTernSessionFlag)
			}
			continue
		}
		cleaned = append(cleaned, arg)
	}
	if explicit != "" && !ValidTernSessionName(explicit) {
		return "", nil, fmt.Errorf("%s value %q is not a valid Tern session name", amgTernSessionFlag, explicit)
	}
	return explicit, cleaned, nil
}

// targetSessionEnvKey returns the target-specific shared session env var name,
// e.g. tern-local -> AMG_TERN_SESSION_LOCAL, tern-box-c1 -> AMG_TERN_SESSION_BOX_C1.
func targetSessionEnvKey(runtimeID string) string {
	suffix := strings.ToUpper(strings.ReplaceAll(strings.TrimPrefix(runtimeID, "tern-"), "-", "_"))
	return "AMG_TERN_SESSION_" + suffix
}

// detectFactorySessionName inspects <workspace>/.factory/factory.yaml for a
// top-level short_name or name field and derives "<ABBR>-Tasks" (e.g.
// factory-io-mono -> FAC-Tasks). Returns "" when no Factory config is present.
func detectFactorySessionName(workspace string) string {
	if strings.TrimSpace(workspace) == "" {
		return ""
	}
	data, err := os.ReadFile(filepath.Join(workspace, ".factory", "factory.yaml"))
	if err != nil {
		return ""
	}
	var shortName, name string
	for _, rawLine := range strings.Split(string(data), "\n") {
		line := strings.TrimRight(rawLine, "\r")
		if line == "" || line[0] == ' ' || line[0] == '\t' || line[0] == '#' {
			continue
		}
		key, rest, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		if key != "short_name" && key != "name" {
			continue
		}
		val := parseSimpleYAMLScalar(rest)
		if val == "" {
			continue
		}
		if key == "short_name" {
			shortName = val
		} else if key == "name" {
			name = val
		}
	}

	var abbr string
	if shortName != "" {
		sn := strings.ToUpper(strings.TrimSpace(shortName))
		if projectAbbrRegex.MatchString(sn) {
			abbr = sn
		}
	}
	if abbr == "" && name != "" {
		abbr = deriveFactoryAbbr(name)
	}
	if abbr == "" {
		return ""
	}
	candidate := abbr + "-Tasks"
	if !ValidTernSessionName(candidate) {
		return ""
	}
	return candidate
}

func parseSimpleYAMLScalar(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if len(s) >= 2 && (s[0] == '"' || s[0] == '\'') {
		quote := s[0]
		if end := strings.IndexByte(s[1:], quote); end >= 0 {
			return strings.TrimSpace(s[1 : 1+end])
		}
	}
	if hash := strings.IndexByte(s, '#'); hash >= 0 {
		s = s[:hash]
	}
	return strings.TrimSpace(s)
}

// deriveFactoryAbbr mirrors factory-io-skillset's resolveProjectAbbr /
// deriveProjectAbbr (^[A-Z][A-Z0-9]{2,3}$):
//   - Split on non-alphanumeric delimiters.
//   - First segment 3-4 chars -> uppercased (amg->AMG, taco->TACO).
//   - First segment >4 chars -> first 3 chars uppercased (factory-io-mono->FAC, skillset->SKI).
//   - First segment <3 chars -> append following segments until len>=3, then if >4 take first 3 (io-foo->IOF, go-x-bar->GOX).
//   - If result fails ^[A-Z][A-Z0-9]{2,3}$ (e.g. 123-foo), strip leading non-letters from concatenated segments and take 3-4 chars (123-foo->FOO).
func deriveFactoryAbbr(raw string) string {
	segments := strings.FieldsFunc(strings.TrimSpace(raw), func(r rune) bool {
		return !((r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'))
	})
	if len(segments) == 0 {
		return ""
	}
	first := segments[0]
	var candidate string
	switch {
	case len(first) >= 3 && len(first) <= 4:
		candidate = strings.ToUpper(first)
	case len(first) > 4:
		candidate = strings.ToUpper(first[:3])
	default:
		acc := first
		for i := 1; i < len(segments) && len(acc) < 3; i++ {
			acc += segments[i]
		}
		if len(acc) > 4 {
			candidate = strings.ToUpper(acc[:3])
		} else {
			candidate = strings.ToUpper(acc)
		}
	}
	if !projectAbbrRegex.MatchString(candidate) {
		joined := strings.Join(segments, "")
		idx := 0
		for idx < len(joined) && !((joined[idx] >= 'A' && joined[idx] <= 'Z') || (joined[idx] >= 'a' && joined[idx] <= 'z')) {
			idx++
		}
		letters := strings.ToUpper(joined[idx:])
		if len(letters) >= 3 {
			if len(letters) <= 4 {
				candidate = letters
			} else {
				candidate = letters[:3]
			}
		}
	}
	if !projectAbbrRegex.MatchString(candidate) {
		return ""
	}
	return candidate
}

// resolveTargetSession determines the native session name for one request and
// whether that session is shared across multiple tasks.
//
// Priority order for Tern targets:
//  1. Explicit --amg-tern-session=<NAME> in req.Args (always stripped from harness args)
//  2. Target env var AMG_TERN_SESSION_<UPPER_TARGET> or AMG_TERN_SESSION
//  3. Workspace .factory/factory.yaml auto-detection -> <ABBR>-Tasks
//  4. Legacy exclusive per-request session deployKey ("amg-" + req.RequestID)
func resolveTargetSession(req RuntimeCreateRequest, target TargetConfig, deployKey string) (sessionName string, shared bool, cleanedArgs []string, err error) {
	explicit, cleanedArgs, err := extractTernSessionArg(req.Args)
	if err != nil {
		return "", false, nil, err
	}
	if target.isTmux() {
		return deployKey, false, cleanedArgs, nil
	}
	if explicit != "" {
		return explicit, true, cleanedArgs, nil
	}
	for _, envKey := range []string{targetSessionEnvKey(req.Runtime), "AMG_TERN_SESSION"} {
		if val := strings.TrimSpace(os.Getenv(envKey)); val != "" {
			if !ValidTernSessionName(val) {
				return "", false, nil, fmt.Errorf("%s value %q is not a valid Tern session name", envKey, val)
			}
			return val, true, cleanedArgs, nil
		}
	}
	if detected := detectFactorySessionName(req.Workspace); detected != "" {
		return detected, true, cleanedArgs, nil
	}
	return deployKey, false, cleanedArgs, nil
}
