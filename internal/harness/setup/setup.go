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
)

// Options are the inputs shared by setup and unsetup.
type Options struct {
	Harness         string
	ConfigRoot      string
	StateDir        string
	GatewayURL      string
	TokenFile       string
	AMGBinary       string
	ExtensionSource string
	DryRun          bool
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
	switch integ.ID {
	case "claude-code":
		return setupClaudeCode(integ, opts, report)
	case "omp", "pi":
		return setupExtensionHost(integ, opts, report)
	default:
		return manualReport(integ, opts, report)
	}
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
	if err := applyJSONMember(integ, opts, report, rec, file, pointer, value, 0o600); err != nil {
		return report, err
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
			return persistRecord(opts, integ, report, rec, file, pointer, digestValue, len(desired), false, nil)
		default:
			previous, proven, err := intentMemberRecord(opts.StateDir, integ.ID, opts.ConfigRoot, file, pointer, digestValue)
			if err != nil {
				return err
			}
			if !proven {
				report.Notes = append(report.Notes, fmt.Sprintf("%s already holds the amg entry but AMG has no record of writing it; nothing is recorded, so unsetup will leave it alone.", file))
				return nil
			}
			report.Notes = append(report.Notes, fmt.Sprintf("%s was written by an earlier AMG install whose record never landed; ownership was adopted from its write intent.", file))
			if err := persistRecord(opts, integ, report, rec, file, pointer, digestValue, len(desired), previous.FileCreated, previous.CreatedContainers); err != nil {
				return err
			}
			if opts.DryRun {
				return nil
			}
			return clearIntent(opts.StateDir, integ.ID)
		}
	}
	if opts.DryRun {
		report.Status = "dry-run"
		return nil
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
	if err := recordWriteIntent(opts, integ.ID, pending); err != nil {
		return err
	}
	expected := orig
	if !existed {
		expected = nil
	}
	outcome, err := commitAtomic(file, expected, next, createdContainers, fileMode(file, mode), edit)
	if errors.Is(err, errConcurrentChange) {
		return keepContent(report, file, pointerName, "the file changed while AMG was preparing its write; the newer content is preserved untouched")
	}
	if err != nil {
		return err
	}
	if outcome.FileCreated != pending.FileCreated {
		pending.FileCreated = outcome.FileCreated
		pending.CreatedContainers = outcome.Created
		if err := recordWriteIntent(opts, integ.ID, pending); err != nil {
			return err
		}
	}
	report.Status = "installed"
	if err := persistRecord(opts, integ, report, rec, file, pointer, digestValue, len(desired), outcome.FileCreated, outcome.Created); err != nil {
		return err
	}
	return clearIntent(opts.StateDir, integ.ID)
}

// keepContent records that a target holds content AMG must not replace, and
// leaves every byte of it in place.
func keepContent(report *Report, file, pointerName, reason string) error {
	report.Conflicts = append(report.Conflicts, Conflict{Path: file, Pointer: pointerName, Reason: reason})
	report.Status = "conflict"
	report.Changes = append(report.Changes, Change{Action: "keep", Path: file, Pointer: pointerName})
	return nil
}

// persistRecord records ownership of the member just written.
func persistRecord(opts Options, integ harness.Integration, report *Report, rec *Record, file string, pointer []string, digestValue string, size int, fileCreated bool, createdContainers []string) error {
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
	fr.FileCreated = fr.FileCreated || fileCreated
	fr.CreatedContainers = mergeContainers(fr.CreatedContainers, createdContainers)
	updated := false
	for i, e := range fr.Entries {
		if equalPointer(e.Pointer, pointer) {
			fr.Entries[i] = Entry{Pointer: pointer, Digest: digestValue, Bytes: size}
			updated = true
		}
	}
	if !updated {
		fr.Entries = append(fr.Entries, Entry{Pointer: pointer, Digest: digestValue, Bytes: size})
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
// intent that preceded that install's target commit.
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
			report.Notes = append(report.Notes, "No ownership record for this harness; nothing to remove.")
			return nil
		}
		report.Record = intentPath(opts.StateDir, integ.ID)
		report.Notes = append(report.Notes, "Finishing an interrupted AMG install: its write intent names exactly the bytes this command removes.")
		rec = &Record{Harness: integ.ID, ConfigRoot: intent.ConfigRoot, Files: intent.Files}
	}
	if !checkRecordRoot(rec, opts, report) {
		return nil
	}
	if intent != nil {
		for _, fr := range intent.Files {
			if _, ok := rec.file(fr.Path); !ok {
				rec.Files = append(rec.Files, fr)
			}
		}
	}
	for _, fr := range rec.Files {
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
	if err := clearIntent(opts.StateDir, integ.ID); err != nil {
		return err
	}
	report.Record = ""
	return nil
}

// checkRecordRoot refuses to act on a record written for another config root:
// one state directory may serve several roots, and only the root a record was
// created for may be uninstalled from it.
func checkRecordRoot(rec *Record, opts Options, report *Report) bool {
	if rec == nil || sameRoot(rec.ConfigRoot, opts.ConfigRoot) {
		return true
	}
	report.Conflicts = append(report.Conflicts, Conflict{
		Path:   recordPath(opts.StateDir, rec.Harness),
		Reason: fmt.Sprintf("ownership record belongs to config root %s, not %s; nothing was touched", rec.ConfigRoot, opts.ConfigRoot),
	})
	report.Status = "conflict"
	return false
}

func removeOneFile(integ harness.Integration, opts Options, report *Report, fr FileRecord) error {
	file := fr.Path
	src, readErr := os.ReadFile(file)
	if readErr != nil {
		if errors.Is(readErr, fs.ErrNotExist) {
			report.Changes = append(report.Changes, Change{Action: "unchanged", Path: file, Pointer: "file"})
			return nil
		}
		return readErr
	}
	if fr.Kind == KindFile {
		return removeOwnedFile(opts, report, fr, src)
	}
	if !json.Valid(src) {
		report.Conflicts = append(report.Conflicts, Conflict{Path: file, Reason: "file is no longer valid JSON; preserved untouched"})
		report.Status = "conflict"
		return nil
	}
	planned := []string{}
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
			continue
		}
		planned = append(planned, name)
	}
	if len(report.Conflicts) > 0 {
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
	outcome, err := commitAtomic(file, src, next, pruned, fileMode(file, 0o600), edit)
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

// pruneContainers removes objects AMG created, deepest first, once they are
// empty, and reports which containers it removed.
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
		if trimmed := bytes.TrimSpace(value); len(trimmed) != 2 || trimmed[0] != '{' || trimmed[1] != '}' {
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
