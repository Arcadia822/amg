package harness

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// Detector abstracts read-only file and command probing for environment detection.
type Detector interface {
	LookPath(file string) (string, error)
	Stat(path string) (os.FileInfo, error)
	Command(ctx context.Context, name string, args ...string) ([]byte, error)
	UserHomeDir() (string, error)
}

// SystemDetector implements Detector using standard OS system calls.
type SystemDetector struct{}

func (SystemDetector) LookPath(file string) (string, error) {
	return exec.LookPath(file)
}

func (SystemDetector) Stat(path string) (os.FileInfo, error) {
	return os.Stat(path)
}

func (SystemDetector) Command(ctx context.Context, name string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, name, args...)
	// Killing a wrapper leaves its children holding the output pipes; bound how
	// long CombinedOutput may wait for them once the process itself is gone.
	cmd.WaitDelay = 500 * time.Millisecond
	return cmd.CombinedOutput()
}

func (SystemDetector) UserHomeDir() (string, error) {
	return os.UserHomeDir()
}

// ExpandHome replaces a leading ~/ with the user's home directory.
func ExpandHome(path, homeDir string) string {
	if homeDir == "" || path == "" {
		return path
	}
	if path == "~" {
		return homeDir
	}
	if strings.HasPrefix(path, "~/") {
		return filepath.Join(homeDir, path[2:])
	}
	return path
}

var versionPattern = regexp.MustCompile(`(?i)(?:v|version\s*)?(\d+\.\d+(?:\.\d+)?(?:-[0-9a-z.\-]+)?)`)

// ExtractVersion extracts a version number from CLI output safely.
func ExtractVersion(output string) string {
	lines := strings.Split(output, "\n")
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if match := versionPattern.FindStringSubmatch(line); len(match) > 1 {
			return match[1]
		}
	}
	return ""
}

// notProbedReason records why a check never completed: the caller's overall
// detection context ended, so the miss is not a fault of the harness itself.
func notProbedReason(check string, err error) string {
	return fmt.Sprintf("check command %q not completed: overall detection stopped (%v)", check, err)
}

// Probe inspects the local machine for an integration without any write side effects.
func Probe(ctx context.Context, integration Integration, env Detector) DetectionResult {
	if env == nil {
		env = SystemDetector{}
	}

	homeDir, _ := env.UserHomeDir()
	result := DetectionResult{
		DetectedPaths: make([]string, 0),
		Issues:        make([]string, 0),
	}

	for _, bin := range integration.Detection.BinaryNames {
		if path, err := env.LookPath(bin); err == nil && path != "" {
			result.Installed = true
			result.BinaryPath = path
			break
		}
	}

	if !result.Installed {
		for _, defPath := range integration.Detection.DefaultPaths {
			expanded := ExpandHome(defPath, homeDir)
			if fi, err := env.Stat(expanded); err == nil && fi != nil && !fi.IsDir() {
				result.Installed = true
				result.BinaryPath = expanded
				break
			}
		}
	}

	for _, cfg := range integration.Detection.ConfigPaths {
		expanded := ExpandHome(cfg, homeDir)
		if fi, err := env.Stat(expanded); err == nil && fi != nil {
			result.DetectedPaths = append(result.DetectedPaths, expanded)
		}
	}

	if result.Installed && integration.Detection.CheckCommand != "" {
		parts := strings.Fields(integration.Detection.CheckCommand)
		if len(parts) > 0 {
			check := integration.Detection.CheckCommand
			if ctxErr := ctx.Err(); ctxErr != nil {
				result.NotProbed = notProbedReason(check, ctxErr)
			} else {
				out, err := env.Command(ctx, result.BinaryPath, parts[1:]...)
				switch {
				case err == nil:
					result.Version = ExtractVersion(string(out))
				case ctx.Err() != nil:
					result.NotProbed = notProbedReason(check, ctx.Err())
				default:
					// Record error without failing detection
					result.Issues = append(result.Issues, fmt.Sprintf("check command %q returned error: %v", check, err))
				}
			}
		}
	}

	switch integration.ID {
	case "hermes":
		// Hermes wrapper script check: ~/.hermes/hermes-agent/venv must exist
		venvPath := ExpandHome("~/.hermes/hermes-agent/venv", homeDir)
		if fi, err := env.Stat(venvPath); err != nil || fi == nil || !fi.IsDir() {
			result.Issues = append(result.Issues, fmt.Sprintf("Python virtual environment missing at %s (wrapper cannot execute)", venvPath))
		}
	case "cursor":
		if !result.Installed {
			appPath := "/Applications/Cursor.app"
			if fi, err := env.Stat(appPath); err == nil && fi != nil {
				result.DetectedPaths = append(result.DetectedPaths, appPath)
				result.Issues = append(result.Issues, "Cursor.app detected but CLI 'cursor' not found in PATH; run 'Install cursor command in PATH' from Cursor Command Palette")
			} else {
				result.Issues = append(result.Issues, "Cursor CLI not found in PATH and /Applications/Cursor.app not found")
			}
		}
	default:
		if !result.Installed && len(integration.Detection.BinaryNames) > 0 {
			result.Issues = append(result.Issues, fmt.Sprintf("executable %q not found in PATH", integration.Detection.BinaryNames[0]))
		}
	}

	return result
}
