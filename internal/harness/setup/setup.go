package setup

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/arcadia/amg/internal/harness"

	"github.com/pelletier/go-toml/v2"
)

// Options are the inputs shared by setup and unsetup.
type Options struct {
	Harness    string
	ConfigRoot string
	// ClaudeDir is the directory Claude Code reads its user configuration
	// from. It is not always a subdirectory of ConfigRoot: CLAUDE_CONFIG_DIR
	// may name it directly. Empty means ConfigRoot/.claude.
	ClaudeDir       string
	StateDir        string
	GatewayURL      string
	TokenFile       string
	AMGBinary       string
	ExtensionSource string
	NoPrompt        bool
	DryRun          bool
}

// claudeConfigDir is where Claude Code reads settings and skills from.
func (o Options) claudeConfigDir() string {
	if o.ClaudeDir != "" {
		return o.ClaudeDir
	}
	return filepath.Join(o.ConfigRoot, ".claude")
}

// Change is one file-level outcome of a command.
type Change struct {
	Action  string `json:"action"` // create, update, remove, keep, unchanged
	Path    string `json:"path"`
	Pointer string `json:"pointer,omitempty"`
	Bytes   int    `json:"bytes,omitempty"`
	SHA256  string `json:"sha256,omitempty"`
}

// Conflict is state AMG refuses to touch because someone other than AMG changed
// it, or because AMG cannot prove it owns it.
type Conflict struct {
	Path    string `json:"path"`
	Pointer string `json:"pointer,omitempty"`
	Reason  string `json:"reason"`
}

// Report is the stable machine-readable result of setup or unsetup.
type Report struct {
	Schema     string     `json:"schema"`
	Command    string     `json:"command"`
	Harness    string     `json:"harness"`
	Autonomy   string     `json:"autonomy"`
	Status     string     `json:"status"` // installed, unchanged, removed, noop, dry-run, conflict, manual
	DryRun     bool       `json:"dry_run"`
	ConfigRoot string     `json:"config_root,omitempty"`
	GatewayURL string     `json:"gateway_url,omitempty"`
	AMGBinary  string     `json:"amg_binary,omitempty"`
	Record     string     `json:"record,omitempty"`
	Changes    []Change   `json:"changes"`
	Conflicts  []Conflict `json:"conflicts"`
	Backups    []string   `json:"backups,omitempty"`
	Steps      []string   `json:"steps,omitempty"`
	Notes      []string   `json:"notes,omitempty"`
}

// Exit codes returned by the setup commands.
const (
	ExitOK        = 0
	ExitError     = 1
	ExitUsage     = 2
	ExitConflict  = 3
	ExitManual    = 4
	MCPServerName = "amg"
)

// ExitCode maps a report to the documented process exit code.
func (r *Report) ExitCode() int {
	if len(r.Conflicts) > 0 {
		return ExitConflict
	}
	if r.Status == "manual" {
		return ExitManual
	}
	return ExitOK
}

func newReport(command string, integ harness.Integration, opts Options) *Report {
	return &Report{
		Schema:     ReportSchema,
		Command:    command,
		Harness:    integ.ID,
		Autonomy:   string(integ.Autonomy.Setup),
		DryRun:     opts.DryRun,
		ConfigRoot: opts.ConfigRoot,
		GatewayURL: opts.GatewayURL,
		AMGBinary:  opts.AMGBinary,
		Changes:    []Change{},
		Conflicts:  []Conflict{},
	}
}

// Setup installs AMG into the harness's own configuration extension point.
func Setup(integ harness.Integration, opts Options) (*Report, error) {
	report := newReport("setup", integ, opts)
	var err error
	switch integ.ID {
	case "claude-code":
		report, err = setupClaudeCode(integ, opts, report)
	case "omp", "pi":
		report, err = setupExtensionHost(integ, opts, report)
	case "codex":
		report, err = setupCodex(integ, opts, report)
	default:
		return manualReport(integ, opts, report)
	}
	if err != nil {
		return report, err
	}
	if len(report.Conflicts) == 0 && !opts.DryRun {
		if stampErr := stampRecordMetadata(integ.ID, opts, report); stampErr != nil {
			return report, stampErr
		}
	}
	return report, nil
}

// Unsetup removes exactly the entries AMG recorded as its own and still
// verifies byte-for-byte, preserving everything else.
func Unsetup(integ harness.Integration, opts Options) (*Report, error) {
	report := newReport("unsetup", integ, opts)
	switch integ.ID {
	case "claude-code":
		return unsetupClaudeCode(integ, opts, report)
	case "omp", "pi":
		return unsetupExtensionHost(integ, opts, report)
	case "codex":
		return unsetupCodex(integ, opts, report)
	default:
		return manualReport(integ, opts, report)
	}
}

// manualReport states the honest path for a harness AMG cannot write itself.
func manualReport(integ harness.Integration, opts Options, report *Report) (*Report, error) {
	report.Status = "manual"
	report.ConfigRoot = ""
	report.Steps = append(report.Steps,
		fmt.Sprintf("%s: AMG has no verified write path for this harness; nothing was written.", integ.Name),
	)
	if integ.ID == "codex" {
		report.Steps = append(report.Steps,
			"Run: codex mcp add amg -- "+opts.AMGBinary+" mcp --url "+opts.GatewayURL+" --harness codex --session-env CODEX_SESSION_ID",
			"Verify: codex mcp list",
		)
	}
	if integ.Install.Instructions != "" {
		report.Steps = append(report.Steps, "Install: "+integ.Install.Instructions)
	}
	if integ.Verify.Command != "" {
		report.Steps = append(report.Steps, "Verify: "+integ.Verify.Command+" ("+integ.Verify.Description+")")
	}
	report.Steps = append(report.Steps,
		"After the harness runs, register the session with: amg connect --harness "+integ.ID+" --session <real-session-id> --workspace <path> --output <mcp-config.json>",
	)
	report.Notes = append(report.Notes, "access_mode="+integ.AccessMode+" setup_autonomy="+string(integ.Autonomy.Setup))
	return report, nil
}

// MCPEntry is the stdio MCP server entry AMG installs. Field order matches what
// the hosts themselves write, so a diff of the file reads the same either way.
type MCPEntry struct {
	Type    string            `json:"type"`
	Command string            `json:"command"`
	Args    []string          `json:"args"`
	Env     map[string]string `json:"env"`
}

// mcpEntryValue is the JSON value AMG installs for the amg MCP server.
func mcpEntryValue(harnessID string, opts Options, sessionEnv string) ([]byte, error) {
	args := []string{"mcp", "--url", opts.GatewayURL, "--harness", harnessID}
	if sessionEnv != "" {
		args = append(args, "--session-env", sessionEnv)
	}
	if opts.TokenFile != "" {
		abs, err := filepath.Abs(opts.TokenFile)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve token file path: %w", err)
		}
		args = append(args, "--token-file", abs)
	}
	value := MCPEntry{
		Type:    "stdio",
		Command: opts.AMGBinary,
		Args:    args,
		Env:     map[string]string{},
	}
	return json.Marshal(value)
}

func setupClaudeCode(integ harness.Integration, opts Options, report *Report) (*Report, error) {
	file := filepath.Join(opts.ConfigRoot, ".claude.json")
	pointer := []string{"mcpServers", MCPServerName}
	value, err := mcpEntryValue(integ.ID, opts, "CLAUDE_CODE_SESSION_ID")
	if err != nil {
		return report, err
	}
	if !opts.DryRun {
		release, err := acquireWriterLock(opts.StateDir)
		if err != nil {
			return report, err
		}
		defer release()
	}
	// The record is read only once the writer lock is held: a run that waited
	// for another AMG process must see that process's ownership, not a stale
	// snapshot taken before the wait.
	rec, err := loadRecord(opts.StateDir, integ.ID)
	if err != nil {
		return report, err
	}
	if !checkRecordRoot(rec, opts, report) {
		return report, nil
	}
	if err := applyJSONMember(integ, opts, report, rec, file, pointer, value, 0o600); err != nil {
		return report, err
	}
	if rec == nil {
		loaded, loadErr := loadRecord(opts.StateDir, integ.ID)
		if loadErr != nil {
			return report, loadErr
		}
		rec = loaded
	}
	if rec == nil {
		rec = &Record{Harness: integ.ID}
	}
	// An identical foreign entry is never adopted, so no persistRecord call runs
	// before the skill file below. The record therefore has to carry its root
	// identity here: a record saved with an empty ConfigRoot resolves to "."
	// and every later setup or unsetup of this root reports a conflict.
	rec.ConfigRoot = opts.ConfigRoot
	rec.GatewayURL = opts.GatewayURL
	rec.TokenFile = opts.TokenFile
	rec.AMGBinary = opts.AMGBinary
	if len(report.Conflicts) == 0 && !opts.NoPrompt {
		// Claude Code discovers skills under its own configuration directory,
		// which CLAUDE_CONFIG_DIR may place outside the home-like root.
		skillPath := filepath.Join(opts.claudeConfigDir(), "skills", "amg-runtime", "SKILL.md")
		if err := applyOwnedFile(integ, opts, report, rec, skillPath, []byte(amgSkill("amg-runtime")), 0o600); err != nil {
			return report, err
		}
	}
	if report.Status == "" {
		report.Status = "unchanged"
	}
	report.Steps = append(report.Steps,
		"Restart Claude Code (or run /mcp) so it loads the amg MCP server.",
		"Approve the amg server once in Claude Code; AMG never grants tool permissions for you.",
		"Inside the session call amg_apps to confirm the gateway answers.",
	)
	if opts.TokenFile == "" {
		report.Notes = append(report.Notes, "No --token-file recorded: the entry carries no credential argument. Pass --token-file to reference a private token file.")
	}
	return report, nil
}

func unsetupClaudeCode(integ harness.Integration, opts Options, report *Report) (*Report, error) {
	if err := removeRecordedFiles(integ, opts, report); err != nil {
		return report, err
	}
	if report.Status == "" {
		report.Status = "removed"
	}
	if report.Record != "" {
		report.Steps = append(report.Steps, "Restart Claude Code so it stops loading the removed amg MCP server.")
	}
	return report, nil
}

// applyJSONMember inserts or updates one owned JSON member.
func applyJSONMember(integ harness.Integration, opts Options, report *Report, rec *Record, file string, pointer []string, value []byte, mode os.FileMode) error {
	orig, readErr := os.ReadFile(file)
	existed := readErr == nil
	if readErr != nil && !errors.Is(readErr, fs.ErrNotExist) {
		return fmt.Errorf("failed to read %s: %w", file, readErr)
	}
	// A link is the user's indirection, not AMG's file: renaming over it would
	// silently fork the config from the copy it points at.
	if linked, err := isSymlink(file); err != nil {
		return err
	} else if linked {
		return keepContent(report, file, strings.Join(pointer, "."), "the target is a symbolic link; AMG edits the file itself and will not replace the link, so it was preserved untouched")
	}
	if existed && !json.Valid(orig) {
		return fmt.Errorf("%s is not valid JSON; refusing to rewrite a file AMG cannot parse", file)
	}
	src := orig
	if !existed {
		src = []byte("{}\n")
	}

	current, present, err := pathValue(src, pointer)
	if err != nil && !errors.Is(err, errMissing) {
		return fmt.Errorf("failed to inspect %s: %w", file, err)
	}
	desired, err := canonicalJSON(value)
	if err != nil {
		return err
	}

	ownedDigest := ""
	if rec != nil {
		if fr, ok := rec.file(file); ok {
			for _, e := range fr.Entries {
				if equalPointer(e.Pointer, pointer) {
					ownedDigest = e.Digest
				}
			}
		}
	}

	pointerName := strings.Join(pointer, ".")
	digestValue := digest(desired)
	// edit is both the first computation and the bounded retry: it re-decides
	// insert, keep or replace against whatever bytes it is handed, and refuses
	// to replace content AMG does not own.
	edit := func(cur []byte) ([]byte, []string, error) {
		if cur == nil {
			cur = []byte("{}\n")
		}
		curValue, curPresent, err := pathValue(cur, pointer)
		if err != nil && !errors.Is(err, errMissing) {
			return nil, nil, err
		}
		switch {
		case !curPresent:
			return insertPath(cur, pointer, value)
		case digestOf(curValue) == digestValue:
			return cur, nil, nil
		case ownedDigest == "" || digestOf(curValue) != ownedDigest:
			return nil, nil, errConcurrentChange
		default:
			updated, err := replaceMember(cur, pointer[:len(pointer)-1], pointer[len(pointer)-1], value)
			return updated, nil, err
		}
	}

	action := "create"
	next := src
	createdContainers := []string{}
	switch {
	case !present:
		next, createdContainers, err = edit(src)
		if err != nil {
			return fmt.Errorf("failed to insert %s into %s: %w", pointerName, file, err)
		}
	case digestOf(current) == digestValue:
		action = "unchanged"
	default:
		if ownedDigest == "" || digestOf(current) != ownedDigest {
			return keepContent(report, file, pointerName, "an amg entry already exists with different content and is not owned by AMG; preserved untouched")
		}
		next, err = replaceMember(src, pointer[:len(pointer)-1], pointer[len(pointer)-1], value)
		if err != nil {
			return fmt.Errorf("failed to update %s in %s: %w", pointerName, file, err)
		}
		action = "update"
	}

	report.Changes = append(report.Changes, Change{
		Action:  action,
		Path:    file,
		Pointer: pointerName,
		Bytes:   len(desired),
		SHA256:  digestValue,
	})
	if action == "unchanged" {
		switch {
		case ownedDigest == digestValue:
			return persistRecord(opts, integ, report, rec, file, pointer, writeRecord{Digest: digestValue, Size: len(desired)})
		default:
			previous, found, proven, err := intentMemberRecord(opts.StateDir, integ.ID, opts.ConfigRoot, file, pointer, digestValue)
			if err != nil {
				return err
			}
			if found && !proven {
				return keepContent(report, file, pointerName, fmt.Sprintf("an unfinished AMG write for %s cannot be verified against the target; ownership was not recorded and the write intent was kept at %s", file, intentPath(opts.StateDir, integ.ID)))
			}
			if !found {
				report.Notes = append(report.Notes, fmt.Sprintf("%s already holds the amg entry but AMG has no record of writing it; nothing is recorded, so unsetup will leave it alone.", file))
				return nil
			}
			report.Notes = append(report.Notes, fmt.Sprintf("%s was written by an earlier AMG install whose record never landed; ownership was adopted from its write intent.", file))
			adopted := writeRecord{Digest: digestValue, Size: len(desired), FileCreated: previous.FileCreated, Containers: previous.CreatedContainers, Identity: previous.Identity}
			if err := persistRecord(opts, integ, report, rec, file, pointer, adopted); err != nil {
				return err
			}
			if opts.DryRun {
				return nil
			}
			return clearIntentFile(opts.StateDir, integ.ID, file)
		}
	}
	if opts.DryRun {
		report.Status = "dry-run"
		return nil
	}
	// A new write would replace the evidence an unfinished install left for this
	// file. That is only allowed while the target still proves it; otherwise the
	// old attempt is unresolved and must stay visible for the operator.
	present, verified, err := pendingEvidence(opts.StateDir, integ.ID, opts.ConfigRoot, file)
	if err != nil {
		return err
	}
	if present && !verified {
		return keepContent(report, file, pointerName, fmt.Sprintf("an unfinished AMG write for %s cannot be verified against the target, so nothing was written and its write intent was kept at %s for manual review", file, intentPath(opts.StateDir, integ.ID)))
	}
	if existed {
		backup, err := backupFile(opts.StateDir, integ.ID, file)
		if err != nil {
			return err
		}
		if backup != "" {
			report.Backups = append(report.Backups, backup)
		}
	}
	pending := FileRecord{
		Path:              file,
		Kind:              KindJSON,
		FileCreated:       !existed,
		CreatedContainers: createdContainers,
		Entries:           []Entry{{Pointer: pointer, Digest: digestValue, Bytes: len(desired)}},
	}
	// The stage closure records the intent twice at most: the first staged
	// identity, and a retry's, which replaces it along with the containers that
	// retry's edit actually created. Whatever the last one is, a commit that
	// does not land rewinds to the intent from before the step.
	staged, prevCaptured := false, false
	var prevIntent *Intent
	stage := func(ident FileIdentity, containers []string) error {
		pending.Identity = &ident
		pending.CreatedContainers = containers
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
	expected := orig
	if !existed {
		expected = nil
	}
	outcome, err := commitAtomic(file, expected, next, createdContainers, fileMode(file, mode), edit, stage)
	if outcome.Status != commitInstalled {
		if outcome.Status == commitUnknown {
			// Conservative: nothing is claimed, nothing is rolled back, and the
			// staged intent stays visible for the operator.
			return keepContent(report, file, pointerName, fmt.Sprintf("AMG's write to %s could not be verified at the target, so ownership was not recorded; the write intent was kept at %s for manual inspection", file, intentPath(opts.StateDir, integ.ID)))
		}
		if staged {
			if restoreErr := restoreIntent(opts.StateDir, integ.ID, prevIntent); restoreErr != nil {
				return restoreErr
			}
		}
		switch {
		case errors.Is(err, errConcurrentChange):
			return keepContent(report, file, pointerName, "the file changed while AMG was preparing its write; the newer content is preserved untouched")
		case err != nil:
			return err
		}
		// The target already held the wanted bytes and AMG did not write them.
		report.Changes[len(report.Changes)-1].Action = "unchanged"
		report.Status = "unchanged"
		if ownedDigest != digestValue {
			report.Notes = append(report.Notes, fmt.Sprintf("%s already held the amg entry when AMG was ready to commit, so nothing was written and no ownership was recorded; unsetup will leave it alone.", file))
		}
		return nil
	}
	// The stage already holds this edit's containers; only a target that turned
	// out to exist (or not) still corrects the intent.
	if outcome.FileCreated != pending.FileCreated {
		pending.FileCreated = outcome.FileCreated
		if _, err := recordWriteIntent(opts, integ.ID, pending); err != nil {
			return err
		}
	}
	report.Status = "installed"
	written := writeRecord{Digest: digestValue, Size: len(desired), FileCreated: outcome.FileCreated, Containers: outcome.Created, Identity: &outcome.Identity}
	if err := persistRecord(opts, integ, report, rec, file, pointer, written); err != nil {
		return err
	}
	return clearIntentFile(opts.StateDir, integ.ID, file)
}

// keepContent records that a target holds content AMG must not replace, and
// leaves every byte of it in place.
func keepContent(report *Report, file, pointerName, reason string) error {
	report.Conflicts = append(report.Conflicts, Conflict{Path: file, Pointer: pointerName, Reason: reason})
	report.Status = "conflict"
	report.Changes = append(report.Changes, Change{Action: "keep", Path: file, Pointer: pointerName})
	return nil
}

// writeRecord is the verified result of one committed write: the digests
// unsetup later compares, and the file identity the commit proved. Identity nil
// means the record already carries the identity and this save must not
// re-associate it.
type writeRecord struct {
	Digest      string
	Size        int
	FileCreated bool
	Containers  []string
	Identity    *FileIdentity
}

// persistRecord records ownership of the member just written.
func persistRecord(opts Options, integ harness.Integration, report *Report, rec *Record, file string, pointer []string, written writeRecord) error {
	if opts.DryRun {
		return nil
	}
	if rec == nil {
		rec = &Record{Harness: integ.ID}
	}
	rec.ConfigRoot = opts.ConfigRoot
	rec.GatewayURL = opts.GatewayURL
	rec.TokenFile = opts.TokenFile
	rec.AMGBinary = opts.AMGBinary
	fr, ok := rec.file(file)
	if !ok {
		fr = FileRecord{Path: file, Kind: KindJSON}
	}
	if written.Identity != nil {
		fr.Identity = written.Identity
	}
	fr.FileCreated = fr.FileCreated || written.FileCreated
	fr.CreatedContainers = mergeContainers(fr.CreatedContainers, written.Containers)
	updated := false
	for i, e := range fr.Entries {
		if equalPointer(e.Pointer, pointer) {
			fr.Entries[i] = Entry{Pointer: pointer, Digest: written.Digest, Bytes: written.Size}
			updated = true
		}
	}
	if !updated {
		fr.Entries = append(fr.Entries, Entry{Pointer: pointer, Digest: written.Digest, Bytes: written.Size})
	}
	rec.setFile(fr)
	if err := saveRecord(opts.StateDir, rec); err != nil {
		return err
	}
	report.Record = recordPath(opts.StateDir, integ.ID)
	return nil
}

func mergeContainers(existing, added []string) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, list := range [][]string{existing, added} {
		for _, item := range list {
			if item == "" || seen[item] {
				continue
			}
			seen[item] = true
			out = append(out, item)
		}
	}
	sort.Strings(out)
	return out
}

// removeRecordedFiles deletes every recorded entry whose bytes AMG still owns.
// It acts only for the config root the record was written for, and it can also
// finish an install whose ownership record never landed by trusting the write
// intent that preceded that install's target commit — but only where the target
// still proves that write landed.
func removeRecordedFiles(integ harness.Integration, opts Options, report *Report) error {
	if !opts.DryRun {
		release, err := acquireWriterLock(opts.StateDir)
		if err != nil {
			return err
		}
		defer release()
	}
	rec, err := loadRecord(opts.StateDir, integ.ID)
	if err != nil {
		return err
	}
	intent, err := pendingIntent(opts.StateDir, integ.ID, opts.ConfigRoot)
	if err != nil {
		return err
	}
	report.Record = recordPath(opts.StateDir, integ.ID)
	if rec == nil {
		if intent == nil {
			report.Status = "noop"
			report.Record = ""
			other, err := loadIntent(opts.StateDir, integ.ID)
			if err != nil {
				return err
			}
			if other != nil {
				report.Notes = append(report.Notes, fmt.Sprintf("An unfinished install is recorded at %s but does not belong to this config root (or the root cannot be verified); it was left untouched for manual review.", intentPath(opts.StateDir, integ.ID)))
			} else {
				report.Notes = append(report.Notes, "No ownership record for this harness; nothing to remove.")
			}
			return nil
		}
		report.Record = intentPath(opts.StateDir, integ.ID)
		report.Notes = append(report.Notes, "Finishing an interrupted AMG install: its write intent names exactly the bytes this command removes.")
		rec = &Record{Harness: integ.ID, ConfigRoot: intent.ConfigRoot, RootIdentity: intent.RootIdentity}
	}
	if !checkRecordRoot(rec, opts, report) {
		return nil
	}
	if intent != nil {
		if err := mergeIntentFiles(rec, intent, opts, report); err != nil {
			return err
		}
	}
	// Shared configuration is removed first and wholly owned files last: a
	// script must never disappear while a live hook or server entry still names
	// it, so each owned file is checked against what the shared files still say
	// once their own removal has been dealt with.
	shared, owned := splitRecordedFiles(rec.Files)
	for _, fr := range shared {
		if err := removeOneFile(integ, opts, report, fr); err != nil {
			return err
		}
	}
	for _, fr := range owned {
		if refs := sharedReferences(shared, report, opts.DryRun, fr.Path); len(refs) > 0 {
			report.Conflicts = append(report.Conflicts, Conflict{
				Path:   fr.Path,
				Reason: fmt.Sprintf("%s still references this file after AMG's own entries were dealt with, so it was preserved; clean that reference and run unsetup again", strings.Join(refs, ", ")),
			})
			report.Changes = append(report.Changes, Change{Action: "keep", Path: fr.Path, Pointer: "file"})
			report.Status = "conflict"
			continue
		}
		if err := removeOneFile(integ, opts, report, fr); err != nil {
			return err
		}
	}
	if opts.DryRun {
		report.Status = "dry-run"
		return nil
	}
	if len(report.Conflicts) > 0 {
		report.Status = "conflict"
		return nil
	}
	if err := deleteRecord(opts.StateDir, integ.ID); err != nil {
		return err
	}
	// Only this root's intent is cleared; another root's evidence stays.
	if intent != nil {
		if err := clearIntent(opts.StateDir, integ.ID); err != nil {
			return err
		}
	}
	report.Record = ""
	return nil
}

// splitRecordedFiles separates the files AMG shares with the host or the user
// from the files AMG owns outright, keeping the record's order inside each.
func splitRecordedFiles(files []FileRecord) (shared, owned []FileRecord) {
	for _, fr := range files {
		if fr.Kind == KindFile {
			owned = append(owned, fr)
			continue
		}
		shared = append(shared, fr)
	}
	return shared, owned
}

// sharedReferences lists the recorded shared files that still mention target
// after their own removal step. A real run leaves the answer in the bytes on
// disk; a dry run has not written them yet, so a file whose entries were all
// planned for removal is treated as cleaned.
func sharedReferences(shared []FileRecord, report *Report, dryRun bool, target string) []string {
	refs := []string{}
	for _, fr := range shared {
		if dryRun && entriesPlannedForRemoval(report, fr.Path) {
			continue
		}
		raw, err := os.ReadFile(fr.Path)
		if err != nil || !mentionsPath(fr.Path, raw, target) {
			continue
		}
		refs = append(refs, fr.Path)
	}
	return refs
}

// mentionsPath reports whether a shared configuration file still names target.
// A raw byte search alone is not enough: JSON and TOML store the same absolute
// path escaped (\" and \\), so a configuration root containing a quote or a
// backslash matched nothing — and the script it still referenced was deleted
// while the entry stayed behind. The decoded document is the authoritative
// answer; the byte search stays as a cheap first pass for other formats.
func mentionsPath(file string, raw []byte, target string) bool {
	if bytes.Contains(raw, []byte(target)) {
		return true
	}
	switch strings.ToLower(filepath.Ext(file)) {
	case ".json":
		var document any
		if json.Unmarshal(raw, &document) == nil {
			return valueMentionsPath(document, target)
		}
	case ".toml":
		var document map[string]any
		if toml.Unmarshal(raw, &document) == nil {
			return valueMentionsPath(document, target)
		}
	}
	return false
}

func valueMentionsPath(value any, target string) bool {
	switch typed := value.(type) {
	case string:
		return strings.Contains(typed, target)
	case []any:
		for _, item := range typed {
			if valueMentionsPath(item, target) {
				return true
			}
		}
	case map[string]any:
		for key, item := range typed {
			if valueMentionsPath(key, target) || valueMentionsPath(item, target) {
				return true
			}
		}
	}
	return false
}

// entriesPlannedForRemoval reports whether a file's recorded entries were all
// planned for removal, with none kept.
func entriesPlannedForRemoval(report *Report, path string) bool {
	removed := false
	for _, change := range report.Changes {
		if change.Path != path {
			continue
		}
		switch change.Action {
		case "remove":
			removed = true
		case "keep":
			return false
		}
	}
	return removed
}

// mergeIntentFiles folds an unfinished install's evidence into the record, but
// only where the target still proves it: the intent names the file AMG staged
// and the target still carries that file's identity and staged digests. An
// entry that cannot be proven is reported as a conflict and left on disk; it
// never authorizes a removal.
func mergeIntentFiles(rec *Record, intent *Intent, opts Options, report *Report) error {
	conflict := func(fr FileRecord, reason string) {
		report.Conflicts = append(report.Conflicts, Conflict{
			Path:   fr.Path,
			Reason: fmt.Sprintf("%s; the write intent was kept at %s for manual review", reason, intentPath(opts.StateDir, intent.Harness)),
		})
		report.Status = "conflict"
	}
	for _, fr := range intent.Files {
		owned, recorded := rec.file(fr.Path)
		current, statErr := fileIdentity(fr.Path)
		missing := errors.Is(statErr, fs.ErrNotExist)
		if statErr != nil && !missing {
			return statErr
		}
		stagedHere := !missing && fr.Identity != nil && current == *fr.Identity
		switch {
		case stagedHere:
		case recorded && !missing && owned.Identity != nil && current == *owned.Identity:
			// The target still is the file the record installed, so this
			// intent's write never landed and proves nothing here.
			continue
		case recorded && missing:
			// The record covers the path; its own check reports the state.
			continue
		case missing:
			conflict(fr, "an unfinished AMG write names a file that no longer exists, so the write cannot be verified")
			continue
		default:
			conflict(fr, "an unfinished AMG write does not match the file now at the target, so ownership cannot be proven")
			continue
		}
		intact, err := intentIntact(fr)
		if err != nil {
			return err
		}
		if !intact {
			conflict(fr, "the file changed after the unfinished AMG write, so ownership cannot be proven")
			continue
		}
		mergeIntentFile(rec, fr)
	}
	return nil
}

// mergeIntentFile folds one proven intent entry into the record, keeping every
// ownership the record already holds for the same path.
func mergeIntentFile(rec *Record, fr FileRecord) {
	owned, ok := rec.file(fr.Path)
	if !ok {
		rec.Files = append(rec.Files, fr)
		return
	}
	owned.Identity = fr.Identity
	owned.FileCreated = owned.FileCreated || fr.FileCreated
	owned.CreatedContainers = mergeContainers(owned.CreatedContainers, fr.CreatedContainers)
	for _, e := range fr.Entries {
		replaced := false
		for i := range owned.Entries {
			if equalPointer(owned.Entries[i].Pointer, e.Pointer) {
				owned.Entries[i] = e
				replaced = true
			}
		}
		if !replaced {
			owned.Entries = append(owned.Entries, e)
		}
	}
	rec.setFile(owned)
}

// intentIntact reports whether the target still holds every value the intent's
// file record staged for it.
func intentIntact(fr FileRecord) (bool, error) {
	raw, err := os.ReadFile(fr.Path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if fr.Kind == KindFile {
		return len(fr.Entries) == 1 && digest(raw) == fr.Entries[0].Digest, nil
	}
	if fr.Kind == KindTextBlock {
		for _, e := range fr.Entries {
			start, end, present, err := findBlock(raw, strings.Join(e.Pointer, "."))
			if err != nil {
				return false, err
			}
			if !present || digest(raw[start:end]) != e.Digest {
				return false, nil
			}
		}
		return true, nil
	}
	if fr.Kind == KindJSONArrayItem {
		var root map[string]any
		if err := json.Unmarshal(raw, &root); err != nil {
			return false, nil
		}
		for _, e := range fr.Entries {
			items, present, _ := arrayAt(root, e.Pointer)
			if !present {
				return false, nil
			}
			found := false
			for _, item := range items {
				got, err := itemDigest(item)
				if err != nil {
					return false, err
				}
				if got == e.Digest {
					found = true
					break
				}
			}
			if !found {
				return false, nil
			}
		}
		return true, nil
	}
	if !json.Valid(raw) {
		return false, nil
	}
	for _, e := range fr.Entries {
		current, present, err := pathValue(raw, e.Pointer)
		if err != nil && !errors.Is(err, errMissing) {
			return false, err
		}
		if !present || digestOf(current) != e.Digest {
			return false, nil
		}
	}
	return true, nil
}

// checkRecordRoot refuses to act on a record written for another config root:
// one state directory may serve several roots, and only the root a record was
// created for may be uninstalled from it. The root is compared by the directory
// it resolved to, so a symlink that now points elsewhere is a different root
// even though its spelling never changed.
func checkRecordRoot(rec *Record, opts Options, report *Report) bool {
	if rec == nil {
		return true
	}
	if rec.RootIdentity.sameAs(opts.ConfigRoot) {
		return true
	}
	recorded := "an identity this build does not record"
	if rec.RootIdentity != nil {
		recorded = rec.RootIdentity.Resolved
	}
	report.Conflicts = append(report.Conflicts, Conflict{
		Path:   recordPath(opts.StateDir, rec.Harness),
		Reason: fmt.Sprintf("ownership record belongs to config root %s (resolved %s), which is not the directory %s resolves to now; nothing was touched", rec.ConfigRoot, recorded, opts.ConfigRoot),
	})
	report.Status = "conflict"
	return false
}

func removeOneFile(integ harness.Integration, opts Options, report *Report, fr FileRecord) error {
	file := fr.Path
	// A link is the user's indirection, not the file AMG recorded: writing
	// through it or renaming over it would act on something AMG never verified.
	if linked, err := isSymlink(file); err != nil {
		return err
	} else if linked {
		return keepContent(report, file, "file", "the target is a symbolic link; AMG edits the file itself and will not replace the link, so it was preserved untouched")
	}
	src, readErr := os.ReadFile(file)
	if readErr != nil {
		if errors.Is(readErr, fs.ErrNotExist) {
			report.Changes = append(report.Changes, Change{Action: "unchanged", Path: file, Pointer: "file"})
			return nil
		}
		return readErr
	}
	if fr.Identity == nil {
		return keepContent(report, file, "file", "the ownership record carries no installed file identity; AMG cannot prove it wrote this file, so it was preserved untouched")
	}
	if fr.Kind == KindTextBlock || fr.Kind == KindJSONArrayItem || fr.Kind == KindJSON {
		// Shared files may be atomically rewritten around AMG's owned regions.
		// Region digests decide removal; file identity decides whole-file deletion.
		if fr.FileCreated {
			owned, err := stillInstalled(file, fr)
			if err != nil {
				return err
			}
			if !owned {
				report.Notes = append(report.Notes, fmt.Sprintf("%s was created by AMG but another writer replaced it since; AMG's own entries are removed and the file itself is left in place.", file))
				fr.FileCreated = false
			}
		}
		if fr.Kind == KindTextBlock {
			return removeTextBlockFile(integ, opts, report, fr, src)
		}
		if fr.Kind == KindJSONArrayItem {
			return removeJSONArrayItemFile(integ, opts, report, fr, src)
		}
	}
	if fr.Kind == KindFile {
		installed, err := stillInstalled(file, fr)
		if err != nil {
			return err
		}
		if !installed {
			return keepContent(report, file, "file", "the file was replaced by another writer after AMG installed it (its identity changed); preserved untouched")
		}
		return removeOwnedFile(opts, report, fr, src)
	}
	if !json.Valid(src) {
		report.Conflicts = append(report.Conflicts, Conflict{Path: file, Reason: "file is no longer valid JSON; preserved untouched"})
		report.Status = "conflict"
		return nil
	}
	planned := []string{}
	conflicted := false
	for _, e := range fr.Entries {
		name := strings.Join(e.Pointer, ".")
		current, present, err := pathValue(src, e.Pointer)
		if err != nil && !errors.Is(err, errMissing) {
			return fmt.Errorf("failed to inspect %s: %w", file, err)
		}
		if !present {
			report.Changes = append(report.Changes, Change{Action: "unchanged", Path: file, Pointer: name})
			continue
		}
		if digestOf(current) != e.Digest {
			report.Conflicts = append(report.Conflicts, Conflict{
				Path:    file,
				Pointer: name,
				Reason:  "entry was modified after AMG wrote it; preserved untouched",
			})
			report.Changes = append(report.Changes, Change{Action: "keep", Path: file, Pointer: name})
			conflicted = true
			continue
		}
		planned = append(planned, name)
	}
	if conflicted {
		report.Status = "conflict"
		return nil
	}
	// edit recomputes the whole removal against the bytes it is handed, so a
	// concurrent writer makes the commit fail instead of being overwritten.
	edit := func(cur []byte) ([]byte, []string, error) {
		if cur == nil {
			return nil, nil, nil
		}
		if !json.Valid(cur) {
			return nil, nil, errConcurrentChange
		}
		next := cur
		for _, e := range fr.Entries {
			current, present, err := pathValue(next, e.Pointer)
			if err != nil && !errors.Is(err, errMissing) {
				return nil, nil, err
			}
			if !present {
				continue
			}
			if digestOf(current) != e.Digest {
				return nil, nil, errConcurrentChange
			}
			updated, derr := deleteMember(next, e.Pointer[:len(e.Pointer)-1], e.Pointer[len(e.Pointer)-1])
			if derr != nil && !errors.Is(derr, errMissing) {
				return nil, nil, derr
			}
			next = updated
		}
		next, pruned := pruneContainers(next, fr.CreatedContainers)
		return next, pruned, nil
	}
	next, pruned, err := edit(src)
	if err != nil {
		return err
	}
	if bytes.Equal(next, src) {
		return nil
	}
	recordRemovals := func(containers []string) {
		for _, e := range fr.Entries {
			name := strings.Join(e.Pointer, ".")
			if slices.Contains(planned, name) {
				report.Changes = append(report.Changes, Change{Action: "remove", Path: file, Pointer: name, Bytes: e.Bytes, SHA256: e.Digest})
			}
		}
		for _, container := range containers {
			report.Changes = append(report.Changes, Change{Action: "remove", Path: file, Pointer: container})
		}
	}
	if opts.DryRun {
		recordRemovals(pruned)
		report.Status = "dry-run"
		return nil
	}
	backup, err := backupFile(opts.StateDir, integ.ID, file)
	if err != nil {
		return err
	}
	if backup != "" {
		report.Backups = append(report.Backups, backup)
	}
	if fr.FileCreated && emptyDocument(next) {
		if err := removeChecked(file, src); err != nil {
			if errors.Is(err, errConcurrentChange) {
				return keepContent(report, file, "file", "the file changed while AMG was preparing its removal; the newer content is preserved untouched")
			}
			return err
		}
		recordRemovals(pruned)
		report.Changes = append(report.Changes, Change{Action: "remove", Path: file, Pointer: "file"})
		report.Status = "removed"
		return nil
	}
	outcome, err := commitAtomic(file, src, next, pruned, fileMode(file, 0o600), edit, nil)
	if outcome.Status == commitUnknown {
		return keepContent(report, file, "file", "AMG's removal could not be verified at the target; the ownership record was kept so a later run can retry")
	}
	if err != nil {
		if errors.Is(err, errConcurrentChange) {
			return keepContent(report, file, "file", "the file changed while AMG was preparing its removal; the newer content is preserved untouched")
		}
		return err
	}
	recordRemovals(outcome.Created)
	report.Status = "removed"
	return nil
}

// pruneContainers removes the containers AMG created, deepest first, once they
// are empty, and reports which containers it removed. Only recorded paths are
// candidates, so a container of someone else's — even an empty one — stays.
func pruneContainers(doc []byte, containers []string) ([]byte, []string) {
	ordered := append([]string(nil), containers...)
	sort.SliceStable(ordered, func(i, j int) bool {
		return strings.Count(ordered[i], ".") > strings.Count(ordered[j], ".")
	})
	removed := []string{}
	next := doc
	for _, container := range ordered {
		path := strings.Split(container, ".")
		value, present, err := pathValue(next, path)
		if err != nil || !present {
			continue
		}
		trimmed := bytes.TrimSpace(value)
		empty := len(trimmed) == 2 &&
			(trimmed[0] == '{' && trimmed[1] == '}' || trimmed[0] == '[' && trimmed[1] == ']')
		if !empty {
			continue
		}
		updated, derr := deleteMember(next, path[:len(path)-1], path[len(path)-1])
		if derr != nil {
			continue
		}
		next = updated
		removed = append(removed, container)
	}
	return next, removed
}

func removeOwnedFile(opts Options, report *Report, fr FileRecord, src []byte) error {
	if len(fr.Entries) == 0 || digest(src) != fr.Entries[0].Digest {
		report.Conflicts = append(report.Conflicts, Conflict{
			Path:   fr.Path,
			Reason: "file was modified after AMG wrote it; preserved untouched",
		})
		report.Changes = append(report.Changes, Change{Action: "keep", Path: fr.Path, Pointer: "file"})
		report.Status = "conflict"
		return nil
	}
	report.Changes = append(report.Changes, Change{Action: "remove", Path: fr.Path, Pointer: "file", Bytes: len(src), SHA256: fr.Entries[0].Digest})
	if opts.DryRun {
		report.Status = "dry-run"
		return nil
	}
	if err := removeChecked(fr.Path, src); err != nil {
		if errors.Is(err, errConcurrentChange) {
			return keepContent(report, fr.Path, "file", "the file changed while AMG was preparing its removal; the newer content is preserved untouched")
		}
		return err
	}
	report.Status = "removed"
	return nil
}

// digestOf canonicalizes raw JSON before hashing, so two spellings of the same
// value compare equal. Unparseable input hashes its own bytes, which never
// matches a recorded digest.
func digestOf(raw []byte) string {
	canonical, err := canonicalJSON(raw)
	if err != nil {
		return digest(raw)
	}
	return digest(canonical)
}

func emptyDocument(doc []byte) bool {
	members, _, _, err := rootMembers(doc)
	return err == nil && len(members) == 0
}

func equalPointer(a, b []string) bool {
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

func (r *Record) file(path string) (FileRecord, bool) {
	return findFileRecord(r.Files, path)
}

func findFileRecord(files []FileRecord, path string) (FileRecord, bool) {
	for _, fr := range files {
		if fr.Path == path {
			return fr, true
		}
	}
	return FileRecord{}, false
}

func (r *Record) setFile(fr FileRecord) {
	for i := range r.Files {
		if r.Files[i].Path == fr.Path {
			r.Files[i] = fr
			return
		}
	}
	r.Files = append(r.Files, fr)
}

// insertPath inserts value at pointer, creating missing intermediate objects and
// reporting which ones it created.
func insertPath(src []byte, pointer []string, value []byte) ([]byte, []string, error) {
	created := []string{}
	next := src
	for i := range len(pointer) - 1 {
		path := pointer[:i+1]
		_, present, err := pathValue(next, path)
		if err != nil && !errors.Is(err, errMissing) {
			return nil, nil, err
		}
		if present {
			continue
		}
		next, err = insertMember(next, pointer[:i], pointer[i], []byte("{}"))
		if err != nil {
			return nil, nil, err
		}
		created = append(created, strings.Join(path, "."))
	}
	next, err := insertMember(next, pointer[:len(pointer)-1], pointer[len(pointer)-1], value)
	if err != nil {
		return nil, nil, err
	}
	return next, created, nil
}
