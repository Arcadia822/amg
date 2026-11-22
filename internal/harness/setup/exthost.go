package setup

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	extensionassets "github.com/arcadia/amg/extensions"
	"github.com/arcadia/amg/internal/harness"
)

// Extension hosts install the shipped in-process extension into the directory
// that host already discovers. Each installed file is owned as a whole file, so
// unsetup removes it only while its bytes still match what AMG wrote.
const (
	// Version is stamped into the installed package manifest.
	Version = "0.1.0"

	ompSourceEntry = "omp/index.ts"
	piSourceEntry  = "pi/index.ts"
	sharedDir      = "shared"
)

// extensionLayout describes one host's on-disk extension package.
type extensionLayout struct {
	// Dir is the package directory relative to the config root.
	Dir string
	// ManifestField is the package.json key the host reads ("omp" or "pi").
	ManifestField string
	// SourceEntry is the shipped extension file relative to the source root.
	SourceEntry string
	// InstalledEntry is the copied extension path inside the package.
	InstalledEntry string
	// SessionEnv names the environment variable the host exports with its
	// authoritative session id, when it has one.
	SessionEnv string
	// SkillRoot is the host's own user-level skill directory relative to the
	// config root. The behavior skill is installed there, not inside the
	// extension package, because that is the directory the host actually scans.
	// Empty means the host has no managed skill surface.
	SkillRoot string
}

func layoutFor(harnessID string) (extensionLayout, error) {
	switch harnessID {
	case "omp":
		return extensionLayout{
			Dir:            filepath.Join(".omp", "agent", "extensions", "amg"),
			ManifestField:  "omp",
			SourceEntry:    ompSourceEntry,
			InstalledEntry: filepath.Join("lib", "omp", "index.ts"),
			// OMP scans user skills from <agentDir>/skills.
			SkillRoot: filepath.Join(".omp", "agent", "skills"),
		}, nil
	case "pi":
		return extensionLayout{
			Dir:            filepath.Join(".pi", "agent", "extensions", "amg"),
			ManifestField:  "pi",
			SourceEntry:    piSourceEntry,
			InstalledEntry: filepath.Join("lib", "pi", "index.ts"),
		}, nil
	default:
		return extensionLayout{}, fmt.Errorf("harness %q does not use an in-process extension", harnessID)
	}
}

// behaviorSkillName is the directory and frontmatter name of the installed
// behavior skill, so unsetup removes exactly the directory AMG created.
const behaviorSkillName = "amg"

// ResolveExtensionSource finds the shipped extension sources. An explicit
// directory (flag or AMG_EXTENSION_SOURCE) must be usable: a typo never falls
// through to another tree. With no explicit source, a release binary may fall
// back to directories beside its own executable and then to the embedded tree.
// The working directory is deliberately not a candidate: running `amg setup`
// inside an unrelated checkout must never install that checkout's code.
func ResolveExtensionSource(explicit, executable string) (fs.FS, string, error) {
	if dir := strings.TrimSpace(explicit); dir != "" {
		return extensionSourceDir(dir, "--extension-source")
	}
	if dir := strings.TrimSpace(os.Getenv("AMG_EXTENSION_SOURCE")); dir != "" {
		return extensionSourceDir(dir, "AMG_EXTENSION_SOURCE")
	}
	candidates := []string{}
	if executable != "" {
		dir := filepath.Dir(executable)
		candidates = append(candidates,
			filepath.Join(dir, "extensions"),
			filepath.Join(dir, "..", "extensions"),
		)
	}
	tried := []string{}
	for _, candidate := range candidates {
		abs, err := filepath.Abs(candidate)
		if err != nil {
			continue
		}
		root := os.DirFS(abs)
		if hasExtensionSources(root) {
			return root, abs, nil
		}
		tried = append(tried, abs)
	}
	if hasExtensionSources(extensionassets.Assets) {
		return extensionassets.Assets, "embedded", nil
	}
	detail := ""
	if len(tried) > 0 {
		detail = " (also looked in " + strings.Join(tried, ", ") + ")"
	}
	return nil, "", fmt.Errorf("AMG extension sources not found in the embedded binary%s; pass --extension-source DIR or set AMG_EXTENSION_SOURCE", detail)
}

// extensionSourceDir opens one explicit source directory, refusing a directory
// that does not carry the whole shipped tree.
func extensionSourceDir(dir, source string) (fs.FS, string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, "", fmt.Errorf("failed to resolve %s %q: %w", source, dir, err)
	}
	root := os.DirFS(abs)
	if !hasExtensionSources(root) {
		return nil, "", fmt.Errorf("%s points at %s, which does not contain omp/index.ts, pi/index.ts and shared/{hints,endpoint,sse,tool_specs,turn_hold}.ts; fix or unset it", source, abs)
	}
	return root, abs, nil
}

func hasExtensionSources(root fs.FS) bool {
	for _, rel := range []string{ompSourceEntry, piSourceEntry, "shared/hints.ts", "shared/endpoint.ts", "shared/sse.ts", "shared/tool_specs.ts", "shared/turn_hold.ts"} {
		info, err := fs.Stat(root, rel)
		if err != nil || info.IsDir() {
			return false
		}
	}
	return true
}

// extensionSharedFiles lists every shipped shared module. Tests are skipped:
// they are repository material, not installable host code. A new module added
// by another branch is copied automatically.
func extensionSharedFiles(root fs.FS) ([]string, error) {
	entries, err := fs.ReadDir(root, sharedDir)
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".ts") || strings.HasSuffix(name, ".test.ts") || strings.HasSuffix(name, "_test.ts") {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	if len(names) == 0 {
		return nil, fmt.Errorf("embedded extension tree has no shared modules")
	}
	return names, nil
}

func setupExtensionHost(integ harness.Integration, opts Options, report *Report) (*Report, error) {
	layout, err := layoutFor(integ.ID)
	if err != nil {
		return report, err
	}
	sourceRoot, sourceLabel, err := ResolveExtensionSource(opts.ExtensionSource, opts.AMGBinary)
	if err != nil {
		return report, err
	}
	pkgDir := filepath.Join(opts.ConfigRoot, layout.Dir)

	manifest, err := manifestBytes(layout)
	if err != nil {
		return report, err
	}
	entry, err := entryBytes(layout, opts)
	if err != nil {
		return report, err
	}
	hostSource, err := fs.ReadFile(sourceRoot, layout.SourceEntry)
	if err != nil {
		return report, fmt.Errorf("failed to read %s: %w", layout.SourceEntry, err)
	}
	sharedNames, err := extensionSharedFiles(sourceRoot)
	if err != nil {
		return report, err
	}

	files := []struct {
		path    string
		content []byte
		mode    os.FileMode
	}{
		{filepath.Join(pkgDir, "package.json"), manifest, 0o644},
		{filepath.Join(pkgDir, "index.ts"), entry, 0o644},
		{filepath.Join(pkgDir, layout.InstalledEntry), hostSource, 0o644},
	}
	for _, name := range sharedNames {
		content, err := fs.ReadFile(sourceRoot, sharedDir+"/"+name)
		if err != nil {
			return report, fmt.Errorf("failed to read shared/%s: %w", name, err)
		}
		files = append(files, struct {
			path    string
			content []byte
			mode    os.FileMode
		}{filepath.Join(pkgDir, "lib", "shared", name), content, 0o644})
	}
	// OMP's extension package is not a registered extension root, so its own
	// skills/ directory is never scanned. Install the behavior skill in the
	// user-level directory the host does scan, exactly once.
	if !opts.NoPrompt && layout.SkillRoot != "" {
		files = append(files, struct {
			path    string
			content []byte
			mode    os.FileMode
		}{filepath.Join(opts.ConfigRoot, layout.SkillRoot, behaviorSkillName, "SKILL.md"), []byte(amgSkill(behaviorSkillName)), 0o644})
	}
	report.Notes = append(report.Notes, "extension sources: "+sourceLabel)

	if !opts.DryRun {
		release, err := acquireWriterLock(opts.StateDir)
		if err != nil {
			return report, err
		}
		defer release()
	}
	// The record is read only once the writer lock is held, so a run that
	// waited for another AMG process sees that process's ownership.
	rec, err := loadRecord(opts.StateDir, integ.ID)
	if err != nil {
		return report, err
	}
	if !checkRecordRoot(rec, opts, report) {
		return report, nil
	}
	if rec == nil {
		rec = &Record{Harness: integ.ID}
	}
	rec.ConfigRoot = opts.ConfigRoot
	rec.GatewayURL = opts.GatewayURL
	rec.TokenFile = opts.TokenFile
	rec.AMGBinary = opts.AMGBinary
	for _, file := range files {
		if err := applyOwnedFile(integ, opts, report, rec, file.path, file.content, file.mode); err != nil {
			return report, err
		}
	}
	if report.Status == "" {
		report.Status = "unchanged"
	}
	report.Steps = append(report.Steps,
		fmt.Sprintf("Start a new %s session; the extension registers it with %s.", integ.Name, opts.GatewayURL),
		"Confirm the session appears in the AMG UI or via amg integrations --json.",
	)
	if layout.SessionEnv == "" {
		report.Notes = append(report.Notes, "This host exports no session-id environment variable, so the extension relies on its own authoritative session id.")
	}
	return report, nil
}

func unsetupExtensionHost(integ harness.Integration, opts Options, report *Report) (*Report, error) {
	layout, err := layoutFor(integ.ID)
	if err != nil {
		return report, err
	}
	if err := removeRecordedFiles(integ, opts, report); err != nil {
		return report, err
	}
	if report.Status == "" {
		report.Status = "removed"
	}
	if opts.DryRun || len(report.Conflicts) > 0 {
		return report, nil
	}
	pruneEmptyDirs(filepath.Join(opts.ConfigRoot, layout.Dir))
	if layout.SkillRoot != "" {
		skillRoot := filepath.Join(opts.ConfigRoot, layout.SkillRoot)
		_ = os.Remove(filepath.Join(skillRoot, behaviorSkillName))
		_ = os.Remove(skillRoot)
	}
	report.Steps = append(report.Steps, "Restart the harness so it stops loading the removed extension.")
	return report, nil
}

// pruneEmptyDirs removes the installed package tree bottom-up, stopping at the
// first directory that still holds anything.
func pruneEmptyDirs(root string) {
	dirs := []string{}
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return nil
		}
		dirs = append(dirs, path)
		return nil
	})
	sort.SliceStable(dirs, func(i, j int) bool { return len(dirs[i]) > len(dirs[j]) })
	for _, dir := range dirs {
		_ = os.Remove(dir)
	}
}

func manifestBytes(layout extensionLayout) ([]byte, error) {
	manifest := fmt.Sprintf("{\n  \"name\": \"amg\",\n  \"version\": %q,\n  %q: {\n    \"extensions\": [\"./index.ts\"]\n  }\n}\n",
		Version, layout.ManifestField)
	return []byte(manifest), nil
}

// entryBytes generates the AMG-owned entry file: it pins the configured gateway
// (unless the operator's environment already sets one) and delegates to the
// shipped extension without modifying it.
//
// The persisted credential is bound to the gateway it was saved for. Losing
// that pairing was a real defect: an operator who only pointed AMG_URL at another
// gateway kept the installed token path, so the extension then sent the first
// gateway's bearer to the second. The guard below repeats the CLI's own rule
// (same scheme-insensitive host:port and path, trailing slashes ignored) at
// runtime, where the override actually happens.
func entryBytes(layout extensionLayout, opts Options) ([]byte, error) {
	var b strings.Builder
	b.WriteString("// Generated by `amg setup`. Owned by AMG; edits are reported and preserved.\n")
	if opts.TokenFile == "" {
		fmt.Fprintf(&b, "process.env.AMG_URL ||= %q;\n", opts.GatewayURL)
	} else {
		abs, err := filepath.Abs(opts.TokenFile)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve token file path: %w", err)
		}
		b.WriteString("const __amgGatewayKey = value => {\n")
		b.WriteString("  let key = String(value ?? \"\").trim().toLowerCase().replace(/\\/+$/, \"\");\n")
		b.WriteString("  return key && !key.includes(\"://\") ? `http://${key}` : key;\n")
		b.WriteString("};\n")
		fmt.Fprintf(&b, "process.env.AMG_URL ||= %q;\n", opts.GatewayURL)
		fmt.Fprintf(&b, "if (!process.env.AMG_TOKEN_FILE && __amgGatewayKey(process.env.AMG_URL) === __amgGatewayKey(%q)) {\n", opts.GatewayURL)
		fmt.Fprintf(&b, "  process.env.AMG_TOKEN_FILE = %q;\n", abs)
		b.WriteString("}\n")
	}
	fmt.Fprintf(&b, "export { default } from %q;\n", "./"+filepath.ToSlash(layout.InstalledEntry))
	return []byte(b.String()), nil
}

// applyOwnedFile writes one wholly owned file, preserving any file AMG did not
// write or that has drifted since.
func applyOwnedFile(integ harness.Integration, opts Options, report *Report, rec *Record, path string, content []byte, mode os.FileMode) error {
	existing, readErr := os.ReadFile(path)
	exists := readErr == nil
	if readErr != nil && !errors.Is(readErr, fs.ErrNotExist) {
		return fmt.Errorf("failed to read %s: %w", path, readErr)
	}
	newDigest := digest(content)
	ownedDigests := map[string]bool{}
	if fr, ok := rec.file(path); ok {
		for _, e := range fr.Entries {
			ownedDigests[e.Digest] = true
		}
	}
	isOwned := func(cur []byte) bool { return ownedDigests[digest(cur)] }

	action := "create"
	switch {
	case !exists:
	case bytesEqual(existing, content):
		action = "unchanged"
	case !isOwned(existing):
		return keepContent(report, path, "file", "file exists and was not written by AMG; preserved untouched")
	default:
		action = "update"
	}

	report.Changes = append(report.Changes, Change{Action: action, Path: path, Pointer: "file", Bytes: len(content), SHA256: newDigest})
	if action == "unchanged" {
		if isOwned(existing) {
			return persistOwnedFile(opts, report, rec, integ, path, writeRecord{Digest: newDigest, Size: len(content)})
		}
		previous, found, proven, err := intentFileRecord(opts.StateDir, integ.ID, opts.ConfigRoot, path, newDigest)
		if err != nil {
			return err
		}
		if found && !proven {
			return keepContent(report, path, "file", fmt.Sprintf("an unfinished AMG write for %s cannot be verified against the target; ownership was not recorded and the write intent was kept at %s", path, intentPath(opts.StateDir, integ.ID)))
		}
		if !found {
			report.Notes = append(report.Notes, fmt.Sprintf("%s already matches the AMG extension file but AMG has no record of writing it; nothing is recorded, so unsetup will leave it alone.", path))
			return nil
		}
		report.Notes = append(report.Notes, fmt.Sprintf("%s was written by an earlier AMG install whose record never landed; ownership was adopted from its write intent.", path))
		adopted := writeRecord{Digest: newDigest, Size: len(content), FileCreated: previous.FileCreated, Identity: previous.Identity}
		if err := persistOwnedFile(opts, report, rec, integ, path, adopted); err != nil {
			return err
		}
		if opts.DryRun {
			return nil
		}
		return clearIntentFile(opts.StateDir, integ.ID, path)
	}
	if opts.DryRun {
		report.Status = "dry-run"
		return nil
	}
	// A new write would replace the evidence an unfinished install left for this
	// file; that is only allowed while the target still proves it.
	present, verified, err := pendingEvidence(opts.StateDir, integ.ID, opts.ConfigRoot, path)
	if err != nil {
		return err
	}
	if present && !verified {
		return keepContent(report, path, "file", fmt.Sprintf("an unfinished AMG write for %s cannot be verified against the target, so nothing was written and its write intent was kept at %s for manual review", path, intentPath(opts.StateDir, integ.ID)))
	}
	if exists {
		backup, err := backupFile(opts.StateDir, integ.ID, path)
		if err != nil {
			return err
		}
		if backup != "" {
			report.Backups = append(report.Backups, backup)
		}
	}
	pending := FileRecord{
		Path:        path,
		Kind:        KindFile,
		FileCreated: !exists,
		Entries:     []Entry{{Digest: newDigest, Bytes: len(content)}},
	}
	staged, prevCaptured := false, false
	var prevIntent *Intent
	stage := func(ident FileIdentity, _ []string) error {
		pending.Identity = &ident
		prev, err := recordWriteIntent(opts, integ.ID, pending)
		if !prevCaptured {
			prevIntent, prevCaptured = prev, true
		}
		if err != nil {
			return err
		}
		staged = true
		return nil
	}
	edit := func(cur []byte) ([]byte, []string, error) {
		switch {
		case cur == nil:
			return content, nil, nil
		case bytesEqual(cur, content):
			return cur, nil, nil
		case !isOwned(cur):
			return nil, nil, errConcurrentChange
		default:
			return content, nil, nil
		}
	}
	expected := existing
	if !exists {
		expected = nil
	}
	outcome, err := commitAtomic(path, expected, content, nil, fileMode(path, mode), edit, stage)
	if outcome.Status != commitInstalled {
		if outcome.Status == commitUnknown {
			// Nothing is claimed, nothing is rolled back, and the staged intent
			// stays visible for the operator.
			return keepContent(report, path, "file", fmt.Sprintf("AMG's write to %s could not be verified at the target, so ownership was not recorded; the write intent was kept at %s for manual inspection", path, intentPath(opts.StateDir, integ.ID)))
		}
		if staged {
			if restoreErr := restoreIntent(opts.StateDir, integ.ID, prevIntent); restoreErr != nil {
				return restoreErr
			}
		}
		switch {
		case errors.Is(err, errConcurrentChange):
			return keepContent(report, path, "file", "the file changed while AMG was preparing its write; the newer content is preserved untouched")
		case err != nil:
			return err
		}
		// The target already held the AMG extension file and AMG did not write
		// it in this run.
		report.Changes[len(report.Changes)-1].Action = "unchanged"
		report.Status = "unchanged"
		if !isOwned(existing) {
			report.Notes = append(report.Notes, fmt.Sprintf("%s already held the AMG extension file when AMG was ready to commit, so nothing was written and no ownership was recorded; unsetup will leave it alone.", path))
		}
		return nil
	}
	if outcome.FileCreated != pending.FileCreated {
		pending.FileCreated = outcome.FileCreated
		if _, err := recordWriteIntent(opts, integ.ID, pending); err != nil {
			return err
		}
	}
	report.Status = "installed"
	written := writeRecord{Digest: newDigest, Size: len(content), FileCreated: outcome.FileCreated, Identity: &outcome.Identity}
	if err := persistOwnedFile(opts, report, rec, integ, path, written); err != nil {
		return err
	}
	return clearIntentFile(opts.StateDir, integ.ID, path)
}

func persistOwnedFile(opts Options, report *Report, rec *Record, integ harness.Integration, path string, written writeRecord) error {
	if opts.DryRun {
		return nil
	}
	fr, ok := rec.file(path)
	if !ok {
		fr = FileRecord{Path: path, Kind: KindFile}
	}
	if written.Identity != nil {
		fr.Identity = written.Identity
	}
	fr.Kind = KindFile
	fr.FileCreated = fr.FileCreated || written.FileCreated
	fr.Entries = []Entry{{Digest: written.Digest, Bytes: written.Size}}
	rec.setFile(fr)
	if err := saveRecord(opts.StateDir, rec); err != nil {
		return err
	}
	report.Record = recordPath(opts.StateDir, integ.ID)
	return nil
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
