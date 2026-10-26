package harness

// AutonomyLevel represents how autonomous setup and operation are for a harness.
type AutonomyLevel string

const (
	AutonomyAutomatic AutonomyLevel = "automatic"
	AutonomyGuided    AutonomyLevel = "guided"
	AutonomyManual    AutonomyLevel = "manual"
)

// Autonomy details the autonomy levels across setup, session registration, and notification delivery.
type Autonomy struct {
	Level    AutonomyLevel `json:"level"`
	Register AutonomyLevel `json:"register"`
	Notify   AutonomyLevel `json:"notify"`
	Setup    AutonomyLevel `json:"setup"`
}

// CapabilityStatus describes the verified support status of a specific capability.
type CapabilityStatus string

const (
	CapabilitySupported   CapabilityStatus = "supported"
	CapabilityUnverified  CapabilityStatus = "unverified"
	CapabilityUnsupported CapabilityStatus = "unsupported"
)

// CapabilityInfo pairs a support status with a concrete explanation of the mechanism or constraint.
type CapabilityInfo struct {
	Status CapabilityStatus `json:"status"`
	Detail string           `json:"detail"`
}

// Capabilities details what AMG interactions the harness actually supports.
// Having a binary installed does NOT imply runtime launch or notification injection is supported.
type Capabilities struct {
	// Register is session registration with the AMG gateway (e.g. session_start hook, POST /api/v1/sessions, amg connect).
	Register CapabilityInfo `json:"register"`

	// NotificationInject is spontaneous mid-turn or mid-session injection of notifications into model context.
	NotificationInject CapabilityInfo `json:"notification_inject"`

	// BadgePrompt is normal-turn unread red dot/badge hint (e.g. FAC-16).
	BadgePrompt CapabilityInfo `json:"badge_prompt"`

	// RuntimeNewSession is launching a fresh session via a registered Runtime plugin (e.g. runtime.create_session).
	RuntimeNewSession CapabilityInfo `json:"runtime_new_session"`

	// SessionEndReport is session termination reporting to the AMG gateway (e.g. session_shutdown hook, POST /api/v1/sessions/{id}/end).
	SessionEndReport CapabilityInfo `json:"session_end_report"`
}

// DetectionSpec defines how to detect this harness on the local system (read-only, no side effects).
type DetectionSpec struct {
	BinaryNames  []string `json:"binary_names"`
	DefaultPaths []string `json:"default_paths,omitempty"`
	ConfigPaths  []string `json:"config_paths,omitempty"`
	CheckCommand string   `json:"check_command,omitempty"`
}

// DetectionResult is the live, read-only result of probing the local system for this harness.
// When the caller's overall context ends before a check finishes, NotProbed carries the
// reason instead of Issues, which stays reserved for faults attributed to the harness itself.
type DetectionResult struct {
	Installed     bool     `json:"installed"`
	BinaryPath    string   `json:"binary_path,omitempty"`
	Version       string   `json:"version,omitempty"`
	DetectedPaths []string `json:"detected_paths,omitempty"`
	Issues        []string `json:"issues,omitempty"`
	NotProbed     string   `json:"not_probed,omitempty"`
}

// InstallSpec describes installation, update, and uninstallation commands or guidance.
// Unautomated or unsupported harnesses must NOT fabricate automatic install commands.
type InstallSpec struct {
	Supported        bool   `json:"supported"`
	InstallCommand   string `json:"install_command,omitempty"`
	UpdateCommand    string `json:"update_command,omitempty"`
	UninstallCommand string `json:"uninstall_command,omitempty"`
	RestartHint      string `json:"restart_hint,omitempty"`
	Instructions     string `json:"instructions"`
}

// VerifySpec defines how to verify that the harness is operable.
type VerifySpec struct {
	Command     string `json:"command"`
	Description string `json:"description"`
}

// Evidence captures the historical observation, verification date, and prerequisite requirements.
type Evidence struct {
	Date          string `json:"date"`
	Status        string `json:"status"` // "verified", "partially_verified", "setup_prepared", "unverified", "unreachable"
	Summary       string `json:"summary"`
	Prerequisites string `json:"prerequisites,omitempty"`
}

// Integration represents a single harness definition in the registry.
type Integration struct {
	ID           string           `json:"id"`
	Name         string           `json:"name"`
	Description  string           `json:"description"`
	Autonomy     Autonomy         `json:"autonomy"`
	AccessMode   string           `json:"access_mode"` // "extension", "mcp-config", "stdio-mcp", "cli-hook", "acp", "plugin"
	Capabilities Capabilities     `json:"capabilities"`
	Detection    DetectionSpec    `json:"detection"`
	Detected     *DetectionResult `json:"detected,omitempty"`
	Install      InstallSpec      `json:"install"`
	Verify       VerifySpec       `json:"verify"`
	Evidence     Evidence         `json:"evidence"`
}
