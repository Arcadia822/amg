package harness

import (
	"context"
	"fmt"
	"strings"
	"sync"
)

// Registry holds the authoritative definitions of harness integrations.
type Registry struct {
	mu           sync.RWMutex
	integrations []Integration
	byID         map[string]int
}

// DefaultRegistry is the default singleton registry initialized with the standard eight harnesses.
var DefaultRegistry = NewRegistry()

// NewRegistry creates and populates a new Registry with authoritative harness entries.
func NewRegistry() *Registry {
	r := &Registry{
		byID: make(map[string]int),
	}

	entries := []Integration{
		{
			ID:          "omp",
			Name:        "OMP",
			Description: "Oh My Pi coding agent with rich extension SDK and RPC modes",
			Autonomy: Autonomy{
				Level:    AutonomyAutomatic,
				Register: AutonomyAutomatic,
				Notify:   AutonomyAutomatic,
				Setup:    AutonomyAutomatic,
			},
			AccessMode: "extension",
			Capabilities: Capabilities{
				Register: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Extension session_start hook retrieves authoritative session ID from ctx.sessionManager and registers with gateway",
				},
				NotificationInject: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Extension context injection during session_start and amg_wait notifications mid-turn",
				},
				BadgePrompt: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Normal-turn unread red dot light hint (FAC-16)",
				},
				RuntimeNewSession: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Managed fresh session launch via registered Runtime plugins (Herdr/Tern with -e extension)",
				},
				SessionEndReport: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Extension session_shutdown hook reports termination via POST /api/v1/sessions/{id}/end",
				},
			},
			Detection: DetectionSpec{
				BinaryNames:  []string{"omp"},
				DefaultPaths: []string{"~/.bun/bin/omp"},
				ConfigPaths:  []string{"~/.omp/mcp.json", "~/.omp/extensions", "~/.omp/agent/sessions"},
				CheckCommand: "omp --version",
			},
			Install: InstallSpec{
				Supported:        true,
				InstallCommand:   "bun install -g @oh-my-pi/pi-coding-agent",
				UpdateCommand:    "bun update -g @oh-my-pi/pi-coding-agent",
				UninstallCommand: "bun uninstall -g @oh-my-pi/pi-coding-agent",
				RestartHint:      "Restart active terminal or run source ~/.bashrc / ~/.zshrc if PATH updated",
				Instructions:     "Install globally with Bun: bun install -g @oh-my-pi/pi-coding-agent, or with npm: npm install -g @oh-my-pi/pi-coding-agent",
			},
			Verify: VerifySpec{
				Command:     "omp --version",
				Description: "Verify OMP binary executes and outputs version",
			},
			Evidence: Evidence{
				Date:          "2026-10-16",
				Status:        "verified",
				Summary:       "Managed launch, tool calling, GUI switching, and 3-machine journeys verified (90 pass, Herdr & Tern); tool calling and deduplication verified",
				Prerequisites: "Requires Bun or Node.js runtime and registered Runtime plugin (Herdr or Tern) for headless session launch",
			},
		},
		{
			ID:          "codex",
			Name:        "Codex CLI",
			Description: "OpenAI Codex CLI and terminal assistant",
			Autonomy: Autonomy{
				Level:    AutonomyGuided,
				Register: AutonomyAutomatic,
				Notify:   AutonomyManual,
				Setup:    AutonomyGuided,
			},
			AccessMode: "mcp-config",
			Capabilities: Capabilities{
				Register: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Managed launch captures thread.started authoritative thread_id from initial exec json frame",
				},
				NotificationInject: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "codex queue --thread message help observed but mid-turn spontaneous injection not verified in live testing",
				},
				BadgePrompt: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "No native unread badge hint mechanism",
				},
				RuntimeNewSession: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Historical Core Manager.Launch verified; requires Runtime plugin adaptation (FAC-55) for production runtime",
				},
				SessionEndReport: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Process exit reported to gateway HTTP end endpoint",
				},
			},
			Detection: DetectionSpec{
				BinaryNames:  []string{"codex"},
				DefaultPaths: []string{"~/.local/bin/codex"},
				ConfigPaths:  []string{"~/.codex/config.toml"},
				CheckCommand: "codex login status",
			},
			Install: InstallSpec{
				Supported:        true,
				InstallCommand:   "npm install -g @openai/codex",
				UpdateCommand:    "npm update -g @openai/codex",
				UninstallCommand: "npm uninstall -g @openai/codex",
				Instructions:     "Install via official binary installer or npm: npm install -g @openai/codex; run codex login status to authenticate",
			},
			Verify: VerifySpec{
				Command:     "codex login status",
				Description: "Verify Codex CLI authentication status",
			},
			Evidence: Evidence{
				Date:          "2026-10-13",
				Status:        "partially_verified",
				Summary:       "Managed launch and process exit verified; in-model tool calls and queue injection unverified",
				Prerequisites: "Requires Codex login and Runtime plugin adapter supporting Codex (FAC-55)",
			},
		},
		{
			ID:          "pi",
			Name:        "pi",
			Description: "Pi coding agent with lightweight extension architecture",
			Autonomy: Autonomy{
				Level:    AutonomyGuided,
				Register: AutonomyAutomatic,
				Notify:   AutonomyGuided,
				Setup:    AutonomyGuided,
			},
			AccessMode: "extension",
			Capabilities: Capabilities{
				Register: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Extension session_start hook registers authoritative session ID (0 OMP dependency)",
				},
				NotificationInject: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "Extension context supported; manager-managed mid-turn RPC injection unverified",
				},
				BadgePrompt: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Normal-turn unread red dot light hint (FAC-16)",
				},
				RuntimeNewSession: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "pi lacks --cwd flag; requires Runtime plugin passing working directory via process cmd.Dir",
				},
				SessionEndReport: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Extension session_shutdown hook reports termination to gateway",
				},
			},
			Detection: DetectionSpec{
				BinaryNames:  []string{"pi"},
				DefaultPaths: []string{"~/.pi/agent"},
				ConfigPaths:  []string{"~/.pi/agent"},
				CheckCommand: "pi --version",
			},
			Install: InstallSpec{
				Supported:        true,
				InstallCommand:   "npm install -g @earendil-works/pi-coding-agent",
				UpdateCommand:    "npm update -g @earendil-works/pi-coding-agent",
				UninstallCommand: "npm uninstall -g @earendil-works/pi-coding-agent",
				Instructions:     "Install globally with npm: npm install -g @earendil-works/pi-coding-agent",
			},
			Verify: VerifySpec{
				Command:     "pi --version",
				Description: "Verify pi binary executes and outputs version",
			},
			Evidence: Evidence{
				Date:          "2026-10-13",
				Status:        "partially_verified",
				Summary:       "Extension proxy, authoritative session registration, amg_apps tool call and ended reporting verified; manager RPC injection unverified",
				Prerequisites: "Requires registered Runtime plugin declaring pi support",
			},
		},
		{
			ID:          "dsh",
			Name:        "DeepSeek Shell (dsh)",
			Description: "DeepSeek Shell agent with headless and web modes",
			Autonomy: Autonomy{
				Level:    AutonomyManual,
				Register: AutonomyManual,
				Notify:   AutonomyManual,
				Setup:    AutonomyManual,
			},
			AccessMode: "plugin",
			Capabilities: Capabilities{
				Register: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "Requires dsh-side AMG reporting plugin to establish authoritative session ID",
				},
				NotificationInject: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "Headless mode has no mid-turn queue or spontaneous injection mechanism",
				},
				BadgePrompt: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "No unread badge hint mechanism",
				},
				RuntimeNewSession: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "No registered DSH Runtime adapter currently available",
				},
				SessionEndReport: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "Requires dsh AMG plugin",
				},
			},
			Detection: DetectionSpec{
				BinaryNames:  []string{"dsh"},
				DefaultPaths: []string{"~/.dsh/sessions"},
				ConfigPaths:  []string{"~/.dsh/sessions"},
				CheckCommand: "dsh --version",
			},
			Install: InstallSpec{
				Supported:    false,
				Instructions: "Installed via pnpm patch layers or vendor package; requires dsh plugin add",
			},
			Verify: VerifySpec{
				Command:     "dsh --version",
				Description: "Verify dsh binary presence and version",
			},
			Evidence: Evidence{
				Date:          "2026-10-13",
				Status:        "unverified",
				Summary:       "No registered and verified DSH Runtime; missing dsh-side AMG registration plugin",
				Prerequisites: "Requires Runtime adapter and dsh-side AMG reporting plugin",
			},
		},
		{
			ID:          "claude-code",
			Name:        "Claude Code",
			Description: "Anthropic Claude Code CLI with stdio MCP support and hooks",
			Autonomy: Autonomy{
				Level:    AutonomyGuided,
				Register: AutonomyGuided,
				Notify:   AutonomyManual,
				Setup:    AutonomyGuided,
			},
			AccessMode: "stdio-mcp",
			Capabilities: Capabilities{
				Register: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Verified session binding via amg connect and stdio MCP session header",
				},
				NotificationInject: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "Stdio MCP is pull-only; Claude Code cannot be spontaneously woken or injected mid-turn without user prompt",
				},
				BadgePrompt: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "No native unread badge mechanism",
				},
				RuntimeNewSession: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "No Runtime plugin for headless session creation; operator or host launches session",
				},
				SessionEndReport: CapabilityInfo{
					Status: CapabilitySupported,
					Detail: "Process exit triggers session end or terminal close",
				},
			},
			Detection: DetectionSpec{
				BinaryNames:  []string{"claude"},
				DefaultPaths: []string{"~/.claude/projects"},
				ConfigPaths:  []string{"~/.claude/projects"},
				CheckCommand: "claude auth status",
			},
			Install: InstallSpec{
				Supported:        true,
				InstallCommand:   "npm install -g @anthropic-ai/claude-code",
				UpdateCommand:    "npm update -g @anthropic-ai/claude-code",
				UninstallCommand: "npm uninstall -g @anthropic-ai/claude-code",
				Instructions:     "Install via npm: npm install -g @anthropic-ai/claude-code, run claude to log in, and use amg connect to configure MCP",
			},
			Verify: VerifySpec{
				Command:     "claude auth status",
				Description: "Verify Claude Code CLI login status",
			},
			Evidence: Evidence{
				Date:          "2026-10-24",
				Status:        "setup_prepared",
				Summary:       "CLI online and logged in; amg connect generates standalone MCP config; stdio bridge verified; end-to-end model tool call pending integration; cannot claim prompt injection or runtime launch",
				Prerequisites: "Requires Claude Code login (claude auth status); MCP config via amg connect",
			},
		},
		{
			ID:          "cursor",
			Name:        "Cursor",
			Description: "Cursor IDE and official Cursor Agent CLI",
			Autonomy: Autonomy{
				Level:    AutonomyManual,
				Register: AutonomyManual,
				Notify:   AutonomyManual,
				Setup:    AutonomyManual,
			},
			AccessMode: "cli-hook",
			Capabilities: Capabilities{
				Register: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "Hook-based beforeSubmitPrompt / preToolUse theoretically possible but unverified",
				},
				NotificationInject: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "Hook interception theoretically possible; not verified",
				},
				BadgePrompt: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "No unread badge hint mechanism",
				},
				RuntimeNewSession: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "Official Agent CLI exists but local runtime adapter not implemented",
				},
				SessionEndReport: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "Hook-based stop event theoretically possible; unverified",
				},
			},
			Detection: DetectionSpec{
				BinaryNames:  []string{"cursor", "cursor-agent"},
				DefaultPaths: []string{"/Applications/Cursor.app", "~/.cursor"},
				ConfigPaths:  []string{"~/.cursor/mcp.json", "~/.cursor/hooks.json", "~/.cursor/extensions"},
				CheckCommand: "cursor --version",
			},
			Install: InstallSpec{
				Supported:    false,
				Instructions: "Download Cursor from https://cursor.com or install Cursor CLI per cursor.com/docs/cli; run cursor login to authenticate",
			},
			Verify: VerifySpec{
				Command:     "cursor --version",
				Description: "Verify Cursor CLI is available in PATH",
			},
			Evidence: Evidence{
				Date:          "2026-10-13",
				Status:        "unreachable",
				Summary:       "Official Agent CLI exists but not installed on local machine (PATH lacks cursor); unreachable without manual install and login",
				Prerequisites: "Install Cursor CLI and login; or configure as in-session MCP client via ~/.cursor/mcp.json",
			},
		},
		{
			ID:          "hermes",
			Name:        "Hermes Agent",
			Description: "Hermes autonomous agent runner",
			Autonomy: Autonomy{
				Level:    AutonomyManual,
				Register: AutonomyManual,
				Notify:   AutonomyManual,
				Setup:    AutonomyManual,
			},
			AccessMode: "acp",
			Capabilities: Capabilities{
				Register: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "Depends on ACP lifecycle; unverified",
				},
				NotificationInject: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "ACP theoretical; unverified",
				},
				BadgePrompt: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "No badge hint mechanism",
				},
				RuntimeNewSession: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "Wrapper script broken due to missing Python venv",
				},
				SessionEndReport: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "Unverified",
				},
			},
			Detection: DetectionSpec{
				BinaryNames:  []string{"hermes-agent", "hermes"},
				DefaultPaths: []string{"~/.local/bin/hermes-agent", "~/.hermes"},
				ConfigPaths:  []string{"~/.hermes/skills"},
				CheckCommand: "hermes-agent --version",
			},
			Install: InstallSpec{
				Supported:    false,
				Instructions: "Requires setting up Python virtual environment at ~/.hermes/hermes-agent/venv and installing hermes package",
			},
			Verify: VerifySpec{
				Command:     "hermes-agent --version",
				Description: "Verify hermes-agent executable and virtual environment",
			},
			Evidence: Evidence{
				Date:          "2026-10-13",
				Status:        "unreachable",
				Summary:       "Wrapper script ~/.local/bin/hermes-agent broken because ~/.hermes/hermes-agent/venv is missing; cannot execute",
				Prerequisites: "Restore Python virtualenv at ~/.hermes/hermes-agent/venv",
			},
		},
		{
			ID:          "openclaw",
			Name:        "OpenClaw",
			Description: "OpenClaw autonomous agent framework",
			Autonomy: Autonomy{
				Level:    AutonomyManual,
				Register: AutonomyManual,
				Notify:   AutonomyManual,
				Setup:    AutonomyManual,
			},
			AccessMode: "unknown",
			Capabilities: Capabilities{
				Register: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "No daemon or runtime installed",
				},
				NotificationInject: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "No runtime available",
				},
				BadgePrompt: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "No badge hint mechanism",
				},
				RuntimeNewSession: CapabilityInfo{
					Status: CapabilityUnsupported,
					Detail: "No binary or daemon available",
				},
				SessionEndReport: CapabilityInfo{
					Status: CapabilityUnverified,
					Detail: "Unverified",
				},
			},
			Detection: DetectionSpec{
				BinaryNames:  []string{"openclaw"},
				DefaultPaths: []string{},
				ConfigPaths:  []string{},
				CheckCommand: "openclaw --version",
			},
			Install: InstallSpec{
				Supported:    false,
				Instructions: "Install OpenClaw runtime from repository source",
			},
			Verify: VerifySpec{
				Command:     "openclaw --version",
				Description: "Verify OpenClaw binary in PATH",
			},
			Evidence: Evidence{
				Date:          "2026-10-13",
				Status:        "unreachable",
				Summary:       "Completely unreachable; PATH lacks openclaw; only third-party skills/mocks exist",
				Prerequisites: "Install OpenClaw runtime and daemon environment",
			},
		},
	}

	for _, e := range entries {
		r.byID[strings.ToLower(e.ID)] = len(r.integrations)
		r.integrations = append(r.integrations, e)
	}

	return r
}

// List returns a shallow copy of all integrations registered in the registry.
func (r *Registry) List() []Integration {
	r.mu.RLock()
	defer r.mu.RUnlock()
	res := make([]Integration, len(r.integrations))
	copy(res, r.integrations)
	return res
}

// Get finds an integration by ID (case-insensitive).
func (r *Registry) Get(id string) (Integration, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	idx, ok := r.byID[strings.ToLower(strings.TrimSpace(id))]
	if !ok {
		return Integration{}, false
	}
	return r.integrations[idx], true
}

// DetectAll probes the local environment for all registered integrations without write side effects.
func (r *Registry) DetectAll(ctx context.Context, env Detector) []Integration {
	list := r.List()
	for i := range list {
		res := Probe(ctx, list[i], env)
		list[i].Detected = &res
	}
	return list
}

// Detect probes a specific integration by ID.
func (r *Registry) Detect(ctx context.Context, id string, env Detector) (Integration, error) {
	integ, ok := r.Get(id)
	if !ok {
		return Integration{}, fmt.Errorf("unknown harness %q", id)
	}
	res := Probe(ctx, integ, env)
	integ.Detected = &res
	return integ, nil
}

// List returns all static harness integrations in canonical order.
func List() []Integration {
	return DefaultRegistry.List()
}

// Get returns a single harness integration by ID.
func Get(id string) (Integration, bool) {
	return DefaultRegistry.Get(id)
}

// DetectAll probes the environment for all harnesses using the default system detector.
func DetectAll(ctx context.Context) []Integration {
	return DefaultRegistry.DetectAll(ctx, SystemDetector{})
}

// Detect probes a specific harness using the default system detector.
func Detect(ctx context.Context, id string) (Integration, error) {
	return DefaultRegistry.Detect(ctx, id, SystemDetector{})
}
