package setup

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/arcadia/amg/internal/harness"
	"github.com/arcadia/amg/internal/version"
)

// DriftStatus is the read-only version and content-digest comparison for one
// harness integration.
type DriftStatus struct {
	Installed        bool   `json:"installed"`
	InstalledVersion string `json:"installed_version,omitempty"`
	CurrentVersion   string `json:"current_version"`
	InstalledDigest  string `json:"installed_digest,omitempty"`
	CurrentDigest    string `json:"current_digest,omitempty"`
	NeedsUpgrade     bool   `json:"needs_upgrade"`
	Reason           string `json:"reason,omitempty"`
}

// artifactItem is one canonical managed entry contributing to ArtifactDigest.
type artifactItem struct {
	Path    string
	Kind    string
	Pointer string
	Digest  string
}

func artifactDigestFromItems(items []artifactItem) string {
	if len(items) == 0 {
		return ""
	}
	ordered := make([]artifactItem, len(items))
	copy(ordered, items)
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].Path != ordered[j].Path {
			return ordered[i].Path < ordered[j].Path
		}
		if ordered[i].Kind != ordered[j].Kind {
			return ordered[i].Kind < ordered[j].Kind
		}
		if ordered[i].Pointer != ordered[j].Pointer {
			return ordered[i].Pointer < ordered[j].Pointer
		}
		return ordered[i].Digest < ordered[j].Digest
	})
	var b strings.Builder
	for _, item := range ordered {
		b.WriteString(item.Path)
		b.WriteByte(0)
		b.WriteString(item.Kind)
		b.WriteByte(0)
		b.WriteString(item.Pointer)
		b.WriteByte(0)
		b.WriteString(item.Digest)
		b.WriteByte('\n')
	}
	return digest([]byte(b.String()))
}

func computeRecordArtifactDigest(rec *Record) string {
	if rec == nil || len(rec.Files) == 0 {
		return ""
	}
	items := make([]artifactItem, 0, len(rec.Files))
	for _, fr := range rec.Files {
		for _, e := range fr.Entries {
			items = append(items, artifactItem{
				Path:    fr.Path,
				Kind:    fr.Kind,
				Pointer: strings.Join(e.Pointer, "."),
				Digest:  e.Digest,
			})
		}
	}
	return artifactDigestFromItems(items)
}

// ListInstalledRecords returns sorted harness IDs that have an ownership record
// with at least one recorded file in stateDir. It never mutates disk.
func ListInstalledRecords(stateDir string) ([]string, error) {
	if strings.TrimSpace(stateDir) == "" {
		return nil, nil
	}
	dir := filepath.Join(stateDir, recordDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var out []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		id := strings.TrimSuffix(entry.Name(), ".json")
		rec, err := loadRecord(stateDir, id)
		if err != nil {
			return nil, err
		}
		if rec != nil && len(rec.Files) > 0 {
			out = append(out, id)
		}
	}
	sort.Strings(out)
	return out, nil
}

// SyncOptionsForInstalled builds Setup options for re-applying an existing
// installation against a new gateway URL (and optional token file), preserving
// its recorded config root, ClaudeDir, binary path, and --no-prompt choice.
// Returns (opts, true, nil) when an ownership record exists.
func SyncOptionsForInstalled(integ harness.Integration, stateDir, gatewayURL, tokenFile, amgBinary, extensionSource string) (Options, bool, error) {
	rec, err := loadRecord(stateDir, integ.ID)
	if err != nil {
		return Options{}, false, err
	}
	if rec == nil || len(rec.Files) == 0 {
		return Options{}, false, nil
	}
	opts := effectiveDriftOptions(integ.ID, Options{
		Harness:         integ.ID,
		StateDir:        stateDir,
		GatewayURL:      gatewayURL,
		TokenFile:       tokenFile,
		AMGBinary:       amgBinary,
		ExtensionSource: extensionSource,
	}, rec)
	// When syncing to a new URL, replace TokenFile explicitly (even if empty,
	// so a token saved for gateway A is never carried over to gateway B).
	opts.TokenFile = strings.TrimSpace(tokenFile)
	return opts, true, nil
}

// InspectDrift reads the ownership record for integ and compares its recorded
// version, expected managed payload digest, and on-disk managed files against
// the running AMG binary without mutating disk.
func InspectDrift(integ harness.Integration, opts Options) (DriftStatus, error) {
	currentVersion := version.Get()
	status := DriftStatus{
		CurrentVersion: currentVersion,
	}
	if strings.TrimSpace(opts.StateDir) == "" {
		return status, nil
	}
	rec, err := loadRecord(opts.StateDir, integ.ID)
	if err != nil {
		return status, err
	}
	if rec == nil || len(rec.Files) == 0 {
		return status, nil
	}

	status.Installed = true
	status.InstalledVersion = rec.InstalledVersion
	status.InstalledDigest = rec.ArtifactDigest

	eff := effectiveDriftOptions(integ.ID, opts, rec)
	if items, supported, renderErr := expectedArtifacts(integ, eff); supported && renderErr == nil {
		status.CurrentDigest = artifactDigestFromItems(items)
	}

	diskDrifted := false
	for _, fr := range rec.Files {
		intact, intactErr := intentIntact(fr)
		if intactErr != nil || !intact {
			diskDrifted = true
			break
		}
	}

	switch {
	case rec.InstalledVersion == "" || rec.ArtifactDigest == "":
		status.NeedsUpgrade = true
		status.Reason = "missing_version_metadata"
	case rec.InstalledVersion != currentVersion:
		status.NeedsUpgrade = true
		status.Reason = "version_mismatch"
	case opts.GatewayURL != "" && rec.GatewayURL != "" && normalizeDriftURL(opts.GatewayURL) != normalizeDriftURL(rec.GatewayURL):
		status.NeedsUpgrade = true
		status.Reason = "gateway_url_mismatch"
	case status.CurrentDigest != "" && rec.ArtifactDigest != status.CurrentDigest:
		status.NeedsUpgrade = true
		status.Reason = "artifact_digest_mismatch"
	case diskDrifted:
		status.NeedsUpgrade = true
		status.Reason = "managed_file_modified"
	}
	return status, nil
}

func normalizeDriftURL(raw string) string {
	return strings.TrimRight(strings.ToLower(strings.TrimSpace(raw)), "/")
}

func effectiveDriftOptions(harnessID string, opts Options, rec *Record) Options {
	eff := opts
	eff.Harness = harnessID
	if eff.ConfigRoot == "" {
		eff.ConfigRoot = rec.ConfigRoot
	}
	if eff.GatewayURL == "" {
		eff.GatewayURL = rec.GatewayURL
	}
	if eff.TokenFile == "" {
		eff.TokenFile = rec.TokenFile
	}
	if eff.AMGBinary == "" {
		eff.AMGBinary = rec.AMGBinary
	}
	hasSkill := false
	skillPath := ""
	for _, fr := range rec.Files {
		if filepath.Base(fr.Path) == "SKILL.md" {
			hasSkill = true
			skillPath = fr.Path
		}
	}
	if harnessID == "claude-code" && eff.ClaudeDir == "" && skillPath != "" {
		// <claudeDir>/skills/amg-runtime/SKILL.md
		eff.ClaudeDir = filepath.Dir(filepath.Dir(filepath.Dir(skillPath)))
	}
	if !eff.NoPrompt && !hasSkill && (harnessID == "claude-code" || harnessID == "omp" || harnessID == "codex") {
		eff.NoPrompt = true
	}
	return eff
}

// expectedArtifacts renders the managed artifact descriptors in memory for the
// given harness and options. It performs no writes.
func expectedArtifacts(integ harness.Integration, opts Options) ([]artifactItem, bool, error) {
	if opts.ConfigRoot == "" || opts.GatewayURL == "" {
		return nil, false, nil
	}
	switch integ.ID {
	case "claude-code":
		file := filepath.Join(opts.ConfigRoot, ".claude.json")
		pointer := []string{"mcpServers", MCPServerName}
		value, err := mcpEntryValue(integ.ID, opts, "CLAUDE_CODE_SESSION_ID")
		if err != nil {
			return nil, true, err
		}
		items := []artifactItem{{
			Path:    file,
			Kind:    KindJSON,
			Pointer: strings.Join(pointer, "."),
			Digest:  digestOf(value),
		}}
		if !opts.NoPrompt {
			skillPath := filepath.Join(opts.claudeConfigDir(), "skills", "amg-runtime", "SKILL.md")
			items = append(items, artifactItem{
				Path:   skillPath,
				Kind:   KindFile,
				Digest: digest([]byte(amgSkill("amg-runtime"))),
			})
		}
		return items, true, nil

	case "omp", "pi":
		layout, err := layoutFor(integ.ID)
		if err != nil {
			return nil, true, err
		}
		sourceRoot, _, err := ResolveExtensionSource(opts.ExtensionSource, opts.AMGBinary)
		if err != nil {
			return nil, true, err
		}
		pkgDir := filepath.Join(opts.ConfigRoot, layout.Dir)
		manifest, err := manifestBytes(layout)
		if err != nil {
			return nil, true, err
		}
		entry, err := entryBytes(layout, opts)
		if err != nil {
			return nil, true, err
		}
		hostSource, err := fs.ReadFile(sourceRoot, layout.SourceEntry)
		if err != nil {
			return nil, true, err
		}
		sharedNames, err := extensionSharedFiles(sourceRoot)
		if err != nil {
			return nil, true, err
		}
		items := []artifactItem{
			{Path: filepath.Join(pkgDir, "package.json"), Kind: KindFile, Digest: digest(manifest)},
			{Path: filepath.Join(pkgDir, "index.ts"), Kind: KindFile, Digest: digest(entry)},
			{Path: filepath.Join(pkgDir, layout.InstalledEntry), Kind: KindFile, Digest: digest(hostSource)},
		}
		for _, name := range sharedNames {
			content, err := fs.ReadFile(sourceRoot, sharedDir+"/"+name)
			if err != nil {
				return nil, true, err
			}
			items = append(items, artifactItem{
				Path:   filepath.Join(pkgDir, "lib", "shared", name),
				Kind:   KindFile,
				Digest: digest(content),
			})
		}
		if !opts.NoPrompt && layout.SkillRoot != "" {
			items = append(items, artifactItem{
				Path:   filepath.Join(opts.ConfigRoot, layout.SkillRoot, behaviorSkillName, "SKILL.md"),
				Kind:   KindFile,
				Digest: digest([]byte(amgSkill(behaviorSkillName))),
			})
		}
		return items, true, nil

	case "codex":
		root := opts.ConfigRoot
		amgDir := filepath.Join(root, "amg")
		bridgePath := filepath.Join(amgDir, "amg_mcp_bridge.py")
		startPath := filepath.Join(amgDir, "session_start.sh")
		skillPath := filepath.Join(amgDir, "skills", "amg-runtime", "SKILL.md")
		configPath := filepath.Join(root, "config.toml")
		hooksPath := filepath.Join(root, "hooks.json")

		source, _, err := ResolveExtensionSource(opts.ExtensionSource, opts.AMGBinary)
		if err != nil {
			return nil, true, err
		}
		bridgeSource, err := fs.ReadFile(source, "codex/amg_mcp_bridge.py")
		if err != nil {
			return nil, true, err
		}
		bridge := strings.ReplaceAll(string(bridgeSource), "@AMG_URL@", pythonStringContent(opts.GatewayURL))
		bridge = strings.ReplaceAll(bridge, "@AMG_TOKEN_FILE@", pythonStringContent(opts.TokenFile))
		bridge = strings.ReplaceAll(bridge, "@AMG_SESSION_ID_FILE@", "")

		items := []artifactItem{
			{Path: bridgePath, Kind: KindFile, Digest: digest([]byte(bridge))},
			{Path: startPath, Kind: KindFile, Digest: digest([]byte(codexSessionStartScript(opts)))},
		}
		if !opts.NoPrompt {
			items = append(items, artifactItem{
				Path:   skillPath,
				Kind:   KindFile,
				Digest: digest([]byte(amgSkill("amg-runtime"))),
			})
		}
		mcpBlock := blockContent("mcp", fmt.Sprintf(`[mcp_servers.amg]
command = "python3"
args = [%s]
startup_timeout_sec = 120
startup_readiness = "catalog"`, tomlQuote(bridgePath)))
		items = append(items, artifactItem{
			Path:    configPath,
			Kind:    KindTextBlock,
			Pointer: "mcp",
			Digest:  digest(mcpBlock),
		})
		if !opts.NoPrompt {
			skillBlock := blockContent("skill", fmt.Sprintf(`[[skills.config]]
path = %s
enabled = true`, tomlQuote(skillPath)))
			items = append(items, artifactItem{
				Path:    configPath,
				Kind:    KindTextBlock,
				Pointer: "skill",
				Digest:  digest(skillBlock),
			})
		}
		hookCommand, _ := json.Marshal("bash " + shQuote(startPath))
		hookItem := fmt.Sprintf(`{"hooks":[{"type":"command","command":%s,"timeout":30}]}`, hookCommand)
		items = append(items, artifactItem{
			Path:    hooksPath,
			Kind:    KindJSONArrayItem,
			Pointer: "hooks.SessionStart",
			Digest:  digestOf([]byte(hookItem)),
		})
		return items, true, nil

	default:
		return nil, false, nil
	}
}

// stampRecordMetadata updates InstalledVersion and ArtifactDigest on the saved
// ownership record after a successful non-dry-run setup. It never creates a
// record for unowned content and avoids rewriting unchanged metadata.
func stampRecordMetadata(harnessID string, opts Options, report *Report) error {
	if strings.TrimSpace(opts.StateDir) == "" {
		return nil
	}
	release, err := acquireWriterLock(opts.StateDir)
	if err != nil {
		return err
	}
	defer release()

	rec, err := loadRecord(opts.StateDir, harnessID)
	if err != nil {
		return err
	}
	if rec == nil || len(rec.Files) == 0 {
		return nil
	}
	if !rec.RootIdentity.sameAs(opts.ConfigRoot) {
		return nil
	}
	currentVersion := version.Get()
	currentDigest := computeRecordArtifactDigest(rec)
	if rec.InstalledVersion == currentVersion && rec.ArtifactDigest == currentDigest {
		return nil
	}
	rec.InstalledVersion = currentVersion
	rec.ArtifactDigest = currentDigest
	if err := saveRecord(opts.StateDir, rec); err != nil {
		return err
	}
	report.Record = recordPath(opts.StateDir, harnessID)
	return nil
}
