package main

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
)

type TargetConfig struct {
	ID                 string
	Name               string
	SSHHost            string // empty for local
	HerdrPath          string
	RemoteExtensionDir string // absolute remote base dir, resolved at deploy time
	GatewayURLOverride string
}

type ProviderConfig struct {
	SessionName string
	JournalPath string
	Targets     map[string]TargetConfig
}

func LoadConfig() ProviderConfig {
	sessionName := os.Getenv("AMG_HERDR_SESSION")
	if sessionName == "" {
		sessionName = "amg"
	}

	journalPath := os.Getenv("AMG_HERDR_JOURNAL")
	if journalPath == "" {
		// Private user config directory, scoped by the configured native session.
		// Never the plugin source tree.
		base, err := os.UserConfigDir()
		if err != nil || base == "" {
			base = filepath.Join(os.Getenv("HOME"), ".config")
		}
		journalPath = filepath.Join(base, "amg", "herdr_runtime", sessionName+".journal")
	}

	localHerdr := os.Getenv("AMG_HERDR_BIN_LOCAL")
	if localHerdr == "" {
		if path, err := exec.LookPath("herdr"); err == nil {
			localHerdr = path
		} else if home := os.Getenv("HOME"); home != "" {
			candidate := filepath.Join(home, ".local", "bin", "herdr")
			if _, statErr := os.Stat(candidate); statErr == nil {
				localHerdr = candidate
			} else {
				localHerdr = "herdr"
			}
		} else {
			localHerdr = "herdr"
		}
	}

	hostC1Herdr := os.Getenv("AMG_HERDR_BIN_HOST_C1")
	if hostC1Herdr == "" {
		hostC1Herdr = "/usr/local/bin/herdr"
	}

	boxC1Herdr := os.Getenv("AMG_HERDR_BIN_BOX_C1")
	if boxC1Herdr == "" {
		boxC1Herdr = "/opt/homebrew/bin/herdr"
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

	targets := map[string]TargetConfig{
		"local": {
			ID:        "local",
			Name:      "Local Herdr",
			SSHHost:   "",
			HerdrPath: localHerdr,
		},
		"host-c1": {
			ID:        "host-c1",
			Name:      "host-c1 Herdr",
			SSHHost:   "host-c1",
			HerdrPath: hostC1Herdr,
			// Owned, session-scoped deployment directory on the remote host.
			RemoteExtensionDir: ".amg/extensions/herdr_runtime",
			GatewayURLOverride: hostC1Gateway,
		},
		"box-c1": {
			ID:                 "box-c1",
			Name:               "box-c1 Herdr",
			SSHHost:            "box-c1",
			HerdrPath:          boxC1Herdr,
			RemoteExtensionDir: ".amg/extensions/herdr_runtime",
			GatewayURLOverride: boxC1Gateway,
		},
	}

	return ProviderConfig{
		SessionName: sessionName,
		JournalPath: journalPath,
		Targets:     targets,
	}
}

func (c *ProviderConfig) ResolveTarget(targetID string) (TargetConfig, error) {
	tc, ok := c.Targets[targetID]
	if !ok {
		return TargetConfig{}, fmt.Errorf("unknown runtime target %q (valid: local, host-c1, box-c1)", targetID)
	}
	return tc, nil
}

// ResolveGatewayURL determines the gateway URL that the target can actually reach.
// Local targets use reqGatewayURL directly. Remote targets require an explicit
// non-loopback reachable address; a loopback URL fails closed.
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

	// Only the request's own gateway URL is checked here. An explicit per-target
	// override is taken as the address that target can actually reach, which is
	// how a target's own loopback (for example an SSH reverse mapping on [::1])
	// is configured.
	switch parsed.Hostname() {
	case "127.0.0.1", "localhost", "::1":
		return "", fmt.Errorf("remote runtime %q cannot reach loopback gateway URL %q; configure AMG_GATEWAY_URL_%s or AMG_REMOTE_GATEWAY_URL with an address reachable from that host",
			targetID, reqGatewayURL, strings.ToUpper(strings.ReplaceAll(targetID, "-", "_")))
	}

	return reqGatewayURL, nil
}

var agentNameRegex = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)

// StableAgentName derives a bounded, collision-resistant native agent name from a
// stable request id. A truncated raw id could collide; a hex digest suffix cannot.
func StableAgentName(requestID string) string {
	sum := sha256.Sum256([]byte(requestID))
	return "amg-" + hex.EncodeToString(sum[:])[:20]
}

func ValidAgentName(name string) bool {
	return agentNameRegex.MatchString(name)
}
