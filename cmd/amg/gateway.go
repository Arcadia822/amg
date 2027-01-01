package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/clientconfig"
	"github.com/arcadia/amg/internal/plugin"
)

// helloProbeTimeout bounds the gateway identity probe. A remote address that
// accepts a TCP connection but never answers must fail in seconds, not hold the
// caller for the much longer tool-call timeout.
const helloProbeTimeout = 10 * time.Second

// GatewayIdentity is the part of GET /api/v1/hello this CLI relies on to prove
// the address is an AMG gateway speaking a compatible protocol before it
// registers a session or writes an MCP configuration. A Hub deployment reports
// mode "hub"; the trusted_network field carries the gateway's own warning when
// it listens beyond loopback without authentication.
type GatewayIdentity struct {
	Name           string `json:"name"`
	Version        string `json:"version"`
	Protocol       string `json:"protocol"`
	Mode           string `json:"mode"`
	AuthMode       string `json:"auth_mode,omitempty"`
	TrustedNetwork string `json:"trusted_network"`
}

// normalizeGatewayURL accepts what an operator copies from the serve log (the
// host:port form) or sets in AMG_URL and returns a canonical base URL. A missing
// scheme defaults to http because the gateway serves plain HTTP; credentials in
// a URL are rejected instead of being carried into a log or an error, since the
// supported credential path is the private token file.
func normalizeGatewayURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("gateway URL is empty")
	}
	if !strings.Contains(trimmed, "://") {
		trimmed = "http://" + trimmed
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		// url.Parse errors quote their input, so a rejection must not wrap the
		// nested error: a malformed URL may carry userinfo, a query secret or an
		// unsafe percent-escape that would otherwise reach stderr verbatim.
		return "", errors.New("invalid gateway URL: not a parseable http(s) URL (use http://host:port)")
	}
	switch parsed.Scheme {
	case "http", "https":
	default:
		return "", errors.New("invalid gateway URL: unsupported scheme (use http://host:port)")
	}
	if parsed.Host == "" {
		return "", errors.New("invalid gateway URL: missing host (use http://host:port)")
	}
	if parsed.User != nil {
		return "", errors.New("invalid gateway URL: credentials in a URL are not supported; remove the userinfo and use --token-file or AMG_TOKEN_FILE")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("invalid gateway URL: must not carry a query or fragment")
	}
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	return parsed.String(), nil
}

// gatewayURLDiagnostic describes a rejected gateway URL for a report without
// echoing the input: the parsed host when url.Parse can prove one, otherwise a
// fixed marker. Host is the component url.Parse itself splits from userinfo,
// query and fragment, so a credential cannot appear in the result — the same
// parse-boundary rule the doctor redaction helper applies to free text.
func gatewayURLDiagnostic(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "[redacted-url]"
	}
	if !strings.Contains(trimmed, "://") {
		trimmed = "http://" + trimmed
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Host == "" {
		return "[redacted-url]"
	}
	return parsed.Host
}

// resolveGatewayCredential resolves the gateway URL and its token file
// together: explicit flag, then environment, then the persisted binding. A
// lower-priority source is not read when a higher-priority value exists, so a
// broken binding never blocks an explicit --url or --token-file. A persisted
// token is returned only for the gateway it was saved for.
func resolveGatewayCredential(urlFlag, tokenFlag string) (string, string, error) {
	gateway, _, err := clientconfig.ResolveURL(urlFlag)
	if err != nil {
		return "", "", err
	}
	token, _, err := clientconfig.ResolveTokenFor(gateway, tokenFlag)
	if err != nil {
		return "", "", err
	}
	return gateway, token, nil
}

// probeGatewayHello fetches the gateway identity and validates it. It is the
// explicit network-boundary check: SSH reachability or an open TCP port proves
// nothing about AMG being there, so the caller learns exactly which layer failed.
func probeGatewayHello(ctx context.Context, client *http.Client, baseURL string) (GatewayIdentity, error) {
	var identity GatewayIdentity
	ctx, cancel := context.WithTimeout(ctx, helloProbeTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(baseURL, "/")+"/api/v1/hello", nil)
	if err != nil {
		return identity, fmt.Errorf("invalid gateway URL %q: %w", baseURL, err)
	}
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return identity, fmt.Errorf("gateway at %s did not answer /api/v1/hello: %w", baseURL, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return identity, fmt.Errorf("failed to read /api/v1/hello from %s: %w", baseURL, err)
	}
	if resp.StatusCode != http.StatusOK {
		return identity, fmt.Errorf("gateway at %s answered HTTP %d for /api/v1/hello; verify the URL points at an AMG gateway: %s", baseURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if err := json.Unmarshal(body, &identity); err != nil {
		return identity, fmt.Errorf("gateway at %s returned an invalid /api/v1/hello document: %w", baseURL, err)
	}
	if identity.Name != "amg" {
		return identity, fmt.Errorf("address %s answered /api/v1/hello as %q, not an AMG gateway", baseURL, identity.Name)
	}
	supported := fmt.Sprintf("%d", plugin.SupportedProtocolVersion)
	if identity.Protocol != supported {
		return identity, fmt.Errorf("AMG gateway at %s speaks protocol %q, this build speaks %q; upgrade the client or the gateway instead of connecting across versions", baseURL, identity.Protocol, supported)
	}
	return identity, nil
}

// gatewayWarnings turns the gateway's own hello facts into operator-facing
// warnings. They are reported, never silently dropped: Hub mode changes what the
// client may assume (no reverse execution), and an unauthenticated non-loopback
// gateway is only acceptable on a trusted private network.
func gatewayWarnings(baseURL string, identity GatewayIdentity) []string {
	warnings := []string{}
	if strings.Contains(identity.TrustedNetwork, "WARNING") {
		warnings = append(warnings, "gateway listens without authentication beyond loopback; expose it only on a trusted network boundary (e.g. Tailscale or a private LAN)")
	}
	if strings.EqualFold(identity.Mode, "hub") {
		warnings = append(warnings, "gateway runs in hub mode: this client registers an existing Harness session and exchanges messages only; the hub never executes commands on this machine")
	}
	if !strings.EqualFold(identity.Mode, "hub") && identity.Mode != "" && !gatewayURLIsLoopback(baseURL) {
		warnings = append(warnings, fmt.Sprintf("gateway reports %q mode but answers on a non-loopback address; confirm only trusted clients can reach it", identity.Mode))
	}
	return warnings
}

// gatewayURLIsLoopback reports whether a normalized gateway base URL addresses
// this machine. It reuses the same definition serve applies to --listen.
func gatewayURLIsLoopback(baseURL string) bool {
	parsed, err := url.Parse(baseURL)
	if err != nil || parsed.Host == "" {
		return false
	}
	return isLoopback(parsed.Host)
}
