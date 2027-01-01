package host

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/arcadia/amg/internal/runtime"
)

// stateFileName is this host's own identity record, written 0600 inside the
// host data dir. A host id is an ownership label, never a credential.
const stateFileName = "host.json"

// PluginEntry is one local Runtime plugin this host starts and exports.
type PluginEntry struct {
	Path    string `json:"path"`
	Enabled *bool  `json:"enabled,omitempty"`
}

// EntryTemplate is the user-side interaction entry a created session is told to
// open. It is configured per exported runtime, because a plugin's own entry
// names the machine the plugin runs on, which is not necessarily where the user
// opens the session from. {session} is replaced with the runtime's own session
// reference.
type EntryTemplate struct {
	Kind    string   `json:"kind"`
	URL     string   `json:"url,omitempty"`
	Command []string `json:"command,omitempty"`
}

// Config is one host's private configuration.
type Config struct {
	HostID string `json:"host_id,omitempty"`
	// HubURL is the address THIS host reaches the Hub at. It is never the Hub's
	// own bind address: a 127.0.0.1 or 0.0.0.0 here would make every created
	// session register against itself.
	HubURL         string                   `json:"hub_url"`
	TokenFile      string                   `json:"token_file,omitempty"`
	Plugins        []PluginEntry            `json:"plugins"`
	ExportRuntimes []string                 `json:"export_runtimes"`
	Entries        map[string]EntryTemplate `json:"entries,omitempty"`
}

// LoadConfig reads and validates one private host configuration. A file that
// carries group or world permissions is refused: it holds the launch material
// this host's targets run with.
func LoadConfig(path string) (Config, error) {
	info, err := os.Stat(path)
	if err != nil {
		return Config{}, err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return Config{}, fmt.Errorf("host configuration %s is readable by group or others (mode %04o); it is private launch material and must be 0600", path, info.Mode().Perm())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if err := d.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("parse host configuration %s: %w", path, err)
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return Config{}, fmt.Errorf("host configuration %s must contain one JSON object", path)
	}
	if err := cfg.validate(); err != nil {
		return Config{}, fmt.Errorf("host configuration %s: %w", path, err)
	}
	return cfg, nil
}

func (c Config) validate() error {
	if _, err := NormalizeHubURL(c.HubURL); err != nil {
		return err
	}
	if len(c.Plugins) == 0 {
		return errors.New("plugins must name at least one Runtime plugin to start on this host")
	}
	for _, p := range c.Plugins {
		if strings.TrimSpace(p.Path) == "" {
			return errors.New("a configured plugin entry has an empty path")
		}
	}
	// Export is explicit: a host publishes exactly the targets the operator
	// named, never everything a plugin happens to declare.
	if len(c.ExportRuntimes) == 0 {
		return errors.New("export_runtimes must name at least one runtime id")
	}
	seen := map[string]bool{}
	for _, id := range c.ExportRuntimes {
		id = strings.TrimSpace(id)
		if id == "" {
			return errors.New("export_runtimes contains an empty runtime id")
		}
		if seen[id] {
			return fmt.Errorf("export_runtimes names %q twice", id)
		}
		seen[id] = true
		if tmpl, ok := c.Entries[id]; ok {
			if err := tmpl.validate(); err != nil {
				return fmt.Errorf("entry for runtime %q: %w", id, err)
			}
		}
	}
	for id, tmpl := range c.Entries {
		if !seen[id] {
			return fmt.Errorf("entry configured for runtime %q, which is not exported", id)
		}
		if err := tmpl.validate(); err != nil {
			return fmt.Errorf("entry for runtime %q: %w", id, err)
		}
	}
	return nil
}

func (t EntryTemplate) validate() error {
	switch t.Kind {
	case "url":
		if strings.TrimSpace(t.URL) == "" {
			return errors.New("a url entry requires a url")
		}
	case "command":
		if len(t.Command) == 0 {
			return errors.New("a command entry requires non-empty argv")
		}
		for i, arg := range t.Command {
			if strings.TrimSpace(arg) == "" {
				return fmt.Errorf("command argv[%d] is empty", i)
			}
		}
	default:
		return fmt.Errorf("invalid entry kind %q, must be \"url\" or \"command\"", t.Kind)
	}
	return nil
}

// NormalizeHubURL validates the address this host reaches the Hub at. A URL
// with userinfo is refused rather than silently stripped: credentials do not
// belong in the address a session is told to register against.
func NormalizeHubURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("hub_url is required")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("hub_url %q is not a valid URL: %w", trimmed, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("hub_url %q must use http or https", trimmed)
	}
	if parsed.User != nil {
		return "", fmt.Errorf("hub_url %q must not carry userinfo", trimmed)
	}
	if parsed.Host == "" {
		return "", fmt.Errorf("hub_url %q has no host", trimmed)
	}
	return strings.TrimRight(parsed.String(), "/"), nil
}

// IsLoopbackHub reports whether a Hub URL points at the local machine. A
// loopback Hub is a real configuration for a same-machine host and a P1 note
// everywhere else, because another machine cannot reach it.
func IsLoopbackHub(hubURL string) bool {
	parsed, err := url.Parse(hubURL)
	if err != nil {
		return false
	}
	host := parsed.Hostname()
	if host == "localhost" {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

// State is the host's own identity record.
type State struct {
	HostID string `json:"host_id"`
}

// LoadState reads the persisted host identity, or mints and durably stores one
// on first use. A configured id that contradicts the persisted one is refused:
// a host may not silently re-identify itself and take over another's ids.
func LoadState(dataDir, configuredID string) (State, error) {
	if err := runtime.MkdirDurable(dataDir); err != nil {
		return State{}, fmt.Errorf("create host data dir: %w", err)
	}
	configuredID = strings.TrimSpace(configuredID)
	path := filepath.Join(dataDir, stateFileName)
	raw, err := os.ReadFile(path)
	switch {
	case err == nil:
		var st State
		if uerr := json.Unmarshal(raw, &st); uerr != nil {
			return State{}, fmt.Errorf("parse host state %s: %w", path, uerr)
		}
		if strings.TrimSpace(st.HostID) == "" {
			return State{}, fmt.Errorf("host state %s has no host_id", path)
		}
		if configuredID != "" && configuredID != st.HostID {
			return State{}, fmt.Errorf("configured host_id %q contradicts the persisted host identity %q", configuredID, st.HostID)
		}
		return st, nil
	case os.IsNotExist(err):
		id := configuredID
		if id == "" {
			generated, gerr := newHostID()
			if gerr != nil {
				return State{}, gerr
			}
			id = generated
		}
		st := State{HostID: id}
		encoded, merr := json.MarshalIndent(st, "", "  ")
		if merr != nil {
			return State{}, merr
		}
		if _, cerr := runtime.CommitFile(dataDir, stateFileName, encoded, 0o600); cerr != nil {
			return State{}, fmt.Errorf("persist host identity: %w", cerr)
		}
		return st, nil
	default:
		return State{}, fmt.Errorf("read host state %s: %w", path, err)
	}
}

func newHostID() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate host id: %w", err)
	}
	return "host_" + hex.EncodeToString(b), nil
}
