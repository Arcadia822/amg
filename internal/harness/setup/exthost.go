package setup

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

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
	sharedSource   = "shared/hints.ts"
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
}

func layoutFor(harnessID string) (extensionLayout, error) {
	switch harnessID {
	case "omp":
		return extensionLayout{
			Dir:            filepath.Join(".omp", "agent", "extensions", "amg"),
			ManifestField:  "omp",
			SourceEntry:    ompSourceEntry,
			InstalledEntry: filepath.Join("lib", "omp", "index.ts"),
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

// ResolveExtensionSource finds the shipped extension sources. There is no
// embedded fallback: a missing source is an explicit failure naming the
// prerequisite, never a fabricated or partial install.
func ResolveExtensionSource(explicit, executable string) (string, error) {
	candidates := []string{}
	if strings.TrimSpace(explicit) != "" {
		candidates = append(candidates, explicit)
	}
	if env := strings.TrimSpace(os.Getenv("AMG_EXTENSION_SOURCE")); env != "" {
		candidates = append(candidates, env)
	}
	if executable != "" {
		dir := filepath.Dir(executable)
		candidates = append(candidates,
			filepath.Join(dir, "extensions"),
			filepath.Join(dir, "..", "extensions"),
		)
	}
	if wd, err := os.Getwd(); err == nil {
		candidates = append(candidates, filepath.Join(wd, "extensions"))
	}
	tried := []string{}
	for _, candidate := range candidates {
		abs, err := filepath.Abs(candidate)
		if err != nil {
			continue
		}
		if hasExtensionSources(abs) {
			return abs, nil
		}
		tried = append(tried, abs)
	}
	return "", fmt.Errorf("AMG extension sources not found (looked for omp/index.ts, pi/index.ts and shared/hints.ts in %s); pass --extension-source DIR",
		strings.Join(tried, ", "))
}

func hasExtensionSources(root string) bool {
	for _, rel := range []string{ompSourceEntry, piSourceEntry, sharedSource} {
		info, err := os.Stat(filepath.Join(root, rel))
		if err != nil || info.IsDir() {
			return false
		}
	}
	return true
}

func setupExtensionHost(integ harness.Integration, opts Options, report *Report) (*Report, error) {
	layout, err := layoutFor(integ.ID)
	if err != nil {
		return report, err
	}
	sourceRoot, err := ResolveExtensionSource(opts.ExtensionSource, opts.AMGBinary)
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
	hostSource, err := os.ReadFile(filepath.Join(sourceRoot, layout.SourceEntry))
	if err != nil {
		return report, fmt.Errorf("failed to read %s: %w", layout.SourceEntry, err)
	}
	sharedSource, err := os.ReadFile(filepath.Join(sourceRoot, sharedSource))
	if err != nil {
		return report, fmt.Errorf("failed to read %s: %w", sharedSource, err)
	}

	files := []struct {
		path    string
		content []byte
		mode    os.FileMode
	}{
		{filepath.Join(pkgDir, "package.json"), manifest, 0o644},
		{filepath.Join(pkgDir, "index.ts"), entry, 0o644},
		{filepath.Join(pkgDir, layout.InstalledEntry), hostSource, 0o644},
		{filepath.Join(pkgDir, "lib", "shared", "hints.ts"), sharedSource, 0o644},
	}

	rec, err := loadRecord(opts.StateDir, integ.ID)
	if err != nil {
		return report, err
	}
	if !checkRecordRoot(rec, opts, report) {
		return report, nil
	}
	if !opts.DryRun {
		release, err := acquireWriterLock(opts.StateDir)
		if err != nil {
			return report, err
		}
		defer release()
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
func entryBytes(layout extensionLayout, opts Options) ([]byte, error) {
	var b strings.Builder
	b.WriteString("// Generated by `amg setup`. Owned by AMG; edits are reported and preserved.\n")
	fmt.Fprintf(&b, "process.env.AMG_URL ||= %q;\n", opts.GatewayURL)
	if opts.TokenFile != "" {
		abs, err := filepath.Abs(opts.TokenFile)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve token file path: %w", err)
		}
		fmt.Fprintf(&b, "process.env.AMG_TOKEN_FILE ||= %q;\n", abs)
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
			return persistOwnedFile(opts, report, rec, integ, path, newDigest, len(content), false)
		}
		previous, proven, err := intentFileRecord(opts.StateDir, integ.ID, opts.ConfigRoot, path, newDigest)
		if err != nil {
			return err
		}
		if !proven {
			report.Notes = append(report.Notes, fmt.Sprintf("%s already matches the AMG extension file but AMG has no record of writing it; nothing is recorded, so unsetup will leave it alone.", path))
			return nil
		}
		report.Notes = append(report.Notes, fmt.Sprintf("%s was written by an earlier AMG install whose record never landed; ownership was adopted from its write intent.", path))
		if err := persistOwnedFile(opts, report, rec, integ, path, newDigest, len(content), previous.FileCreated); err != nil {
			return err
		}
		if opts.DryRun {
			return nil
		}
		return clearIntent(opts.StateDir, integ.ID)
	}
	if opts.DryRun {
		report.Status = "dry-run"
		return nil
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
	if err := recordWriteIntent(opts, integ.ID, pending); err != nil {
		return err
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
	outcome, err := commitAtomic(path, expected, content, nil, fileMode(path, mode), edit)
	if err != nil {
		if errors.Is(err, errConcurrentChange) {
			return keepContent(report, path, "file", "the file changed while AMG was preparing its write; the newer content is preserved untouched")
		}
		return err
	}
	if outcome.FileCreated != pending.FileCreated {
		pending.FileCreated = outcome.FileCreated
		if err := recordWriteIntent(opts, integ.ID, pending); err != nil {
			return err
		}
	}
	report.Status = "installed"
	if err := persistOwnedFile(opts, report, rec, integ, path, newDigest, len(content), outcome.FileCreated); err != nil {
		return err
	}
	return clearIntent(opts.StateDir, integ.ID)
}

func persistOwnedFile(opts Options, report *Report, rec *Record, integ harness.Integration, path, digestValue string, size int, created bool) error {
	if opts.DryRun {
		return nil
	}
	fr, ok := rec.file(path)
	if !ok {
		fr = FileRecord{Path: path, Kind: KindFile}
	}
	fr.Kind = KindFile
	fr.FileCreated = fr.FileCreated || created
	fr.Entries = []Entry{{Digest: digestValue, Bytes: size}}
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
