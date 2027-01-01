// Package clientconfig owns the AMG client binding: the one gateway URL (and
// optional token-file path) a CLI invocation uses when no explicit flag or
// environment value overrides it. The file never holds a token body, only a
// path to a private file.
package clientconfig

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Schema is the version of the client binding document.
const Schema = "amg.client.v1"

// Gateway is the identity the gateway reported on GET /api/v1/hello.
type Gateway struct {
	Name           string `json:"name"`
	Version        string `json:"version"`
	Protocol       string `json:"protocol"`
	Mode           string `json:"mode"`
	AuthMode       string `json:"auth_mode,omitempty"`
	TrustedNetwork string `json:"trusted_network,omitempty"`
}

type Config struct {
	Schema     string    `json:"schema"`
	GatewayURL string    `json:"url"`
	TokenFile  string    `json:"token_file,omitempty"`
	VerifiedAt time.Time `json:"verified_at"`
	Gateway    Gateway   `json:"gateway"`
}

// Path resolves the binding file. An explicit path wins, then
// AMG_CLIENT_CONFIG, then ~/.amg/client.json.
func Path(explicit string) string {
	if p := strings.TrimSpace(explicit); p != "" {
		return p
	}
	if p := strings.TrimSpace(os.Getenv("AMG_CLIENT_CONFIG")); p != "" {
		return p
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return filepath.Join(".amg", "client.json")
	}
	return filepath.Join(home, ".amg", "client.json")
}

// Load reads the binding at path. A missing file is (nil, nil), so callers can
// distinguish "not configured" from a broken document.
func Load(path string) (*Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to read client config %s: %w", path, err)
	}
	var cfg Config
	if err := json.Unmarshal(b, &cfg); err != nil {
		return nil, fmt.Errorf("client config %s is not valid JSON: %w", path, err)
	}
	if cfg.Schema != Schema {
		return nil, fmt.Errorf("client config %s has unsupported schema %q", path, cfg.Schema)
	}
	if strings.TrimSpace(cfg.GatewayURL) == "" {
		return nil, fmt.Errorf("client config %s carries no url", path)
	}
	return &cfg, nil
}

// Save writes the binding atomically with mode 0600.
func Save(path string, cfg *Config) error {
	if cfg.Schema == "" {
		cfg.Schema = Schema
	}
	if cfg.VerifiedAt.IsZero() {
		cfg.VerifiedAt = time.Now().UTC()
	}
	if existing, err := Load(path); err == nil && existing != nil &&
		existing.GatewayURL == cfg.GatewayURL && existing.TokenFile == cfg.TokenFile &&
		existing.Gateway == cfg.Gateway {
		// The same binding is already on disk. Keep its verified_at and bytes so
		// a repeated connect is idempotent at the file level.
		return nil
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("failed to create client config directory %s: %w", dir, err)
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(dir, ".client-*.tmp")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name)
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}

// ResolveURL applies the documented precedence: explicit flag, AMG_URL, the
// persisted binding, then the loopback default. The source string is one of
// flag, env, client, default.
func ResolveURL(flagValue string) (string, string, error) {
	if v := strings.TrimSpace(flagValue); v != "" {
		return v, "flag", nil
	}
	if v := strings.TrimSpace(os.Getenv("AMG_URL")); v != "" {
		return v, "env", nil
	}
	cfg, err := Load(Path(""))
	if err != nil {
		return "", "", err
	}
	if cfg != nil {
		return cfg.GatewayURL, "client", nil
	}
	return "http://127.0.0.1:17890", "default", nil
}

// ResolveTokenFor applies the token precedence: explicit flag, AMG_TOKEN_FILE,
// the persisted binding. The binding's token is inherited only when gatewayURL
// is that binding's own gateway, so a credential saved for one gateway is never
// sent to another. It returns an empty path and source "none" when no
// credential is configured.
func ResolveTokenFor(gatewayURL, flagValue string) (string, string, error) {
	if v := strings.TrimSpace(flagValue); v != "" {
		return v, "flag", nil
	}
	if v := strings.TrimSpace(os.Getenv("AMG_TOKEN_FILE")); v != "" {
		return v, "env", nil
	}
	cfg, err := Load(Path(""))
	if err != nil {
		// The caller already chose its gateway (a flag, the environment, or the
		// binding). A binding this process cannot read must not turn that choice
		// into a failure: it only means no persisted credential is available.
		// `amg doctor` reports the broken binding as client.binding_invalid.
		return "", "invalid", nil
	}
	if cfg != nil && strings.TrimSpace(cfg.TokenFile) != "" && SameGatewayURL(cfg.GatewayURL, gatewayURL) {
		return cfg.TokenFile, "client", nil
	}
	return "", "none", nil
}

// TokenPathForGateway returns the default private token file path for a
// gateway URL: <configDir>/tokens/<sanitized-host-port>.token.
func TokenPathForGateway(gatewayURL string) string {
	dir := filepath.Join(filepath.Dir(Path("")), "tokens")
	raw := strings.TrimSpace(gatewayURL)
	if raw != "" && !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	host := ""
	if u, err := url.Parse(raw); err == nil {
		host = u.Host
	}
	return filepath.Join(dir, sanitizeGatewayTokenFilename(host)+".token")
}

func sanitizeGatewayTokenFilename(host string) string {
	host = strings.ToLower(strings.TrimSpace(host))
	var b strings.Builder
	prevDash := false
	for _, r := range host {
		isSafe := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '.'
		if isSafe {
			b.WriteRune(r)
			prevDash = false
		} else if !prevDash {
			b.WriteByte('-')
			prevDash = true
		}
	}
	name := strings.Trim(b.String(), "-.")
	for strings.Contains(name, "..") {
		name = strings.ReplaceAll(name, "..", ".")
	}
	if name == "" {
		return "gateway"
	}
	return name
}

// SaveTokenFile writes a trimmed bearer token atomically with mode 0600 inside
// a 0700 parent directory.
func SaveTokenFile(path, token string) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return errors.New("token file path is empty")
	}
	trimmed := strings.TrimSpace(token)
	if trimmed == "" {
		return errors.New("token must not be empty")
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("failed to create token directory %s: %w", dir, err)
	}
	tmp, err := os.CreateTemp(dir, ".token-*.tmp")
	if err != nil {
		return fmt.Errorf("failed to create temporary token file: %w", err)
	}
	name := tmp.Name()
	defer os.Remove(name)
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.WriteString(trimmed + "\n"); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(name, path)
}

// SameGatewayURL reports whether two addresses name the same gateway. It
// tolerates the host:port spelling the serve log prints and trailing slashes,
// and refuses addresses that are not plain gateway URLs.
func SameGatewayURL(a, b string) bool {
	na, okA := normalizedGateway(a)
	nb, okB := normalizedGateway(b)
	return okA && okB && na == nb
}

func normalizedGateway(raw string) (string, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", false
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", false
	}
	return strings.ToLower(u.Scheme) + "://" + strings.ToLower(u.Host) + strings.TrimRight(u.Path, "/"), true
}
