package setup

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/arcadia/amg/internal/harness"
	"github.com/pelletier/go-toml/v2"
)

// KindTextBlock is a delimited region AMG owns inside a file shared with the
// host or the user. The delimiter makes the owned bytes visible; the recorded
// digest covers the whole region, including both markers.
const KindTextBlock = "text-block"

func blockBegin(id string) string { return "# amg:begin " + id }
func blockEnd(id string) string   { return "# amg:end " + id }

// blockContent renders the exact owned region for an id.
func blockContent(id string, body string) []byte {
	body = strings.TrimRight(body, "\n")
	return []byte(blockBegin(id) + "\n" + body + "\n" + blockEnd(id) + "\n")
}

// tomlSingleTables names the text-block ids whose content defines exactly one
// TOML table. TOML allows a table to be defined once, so a foreign definition
// of the same table anywhere in the document makes AMG's appended header
// invalid; the install is refused instead of producing a file the host cannot
// parse.
var tomlSingleTables = map[string][]string{
	"mcp": {"mcp_servers", "amg"},
}

// blockTOMLTable is the table a text block defines, when the block is a TOML
// table in a .toml file. Every other block keeps plain append semantics.
func blockTOMLTable(file, id string) []string {
	if !strings.EqualFold(filepath.Ext(file), ".toml") {
		return nil
	}
	return tomlSingleTables[id]
}

// tomlDefinesTable reports whether the document already defines table through
// any syntax TOML allows: an explicit header, dotted keys, or an inline table
// under a parent header. The document is parsed rather than searched, so a
// comment or a string that happens to spell the header is not a definition and
// a definition written in another form is not missed.
func tomlDefinesTable(src []byte, table []string) (bool, error) {
	if len(bytes.TrimSpace(src)) == 0 {
		return false, nil
	}
	var document map[string]any
	if err := toml.Unmarshal(src, &document); err != nil {
		return false, err
	}
	current := any(document)
	for _, key := range table {
		object, ok := current.(map[string]any)
		if !ok {
			return false, nil
		}
		next, ok := object[key]
		if !ok {
			return false, nil
		}
		current = next
	}
	return true, nil
}

// foreignTableConflict is the reason a TOML block must not be appended, or ""
// when the document has room for it.
func foreignTableConflict(src []byte, table []string) string {
	if len(table) == 0 {
		return ""
	}
	defined, err := tomlDefinesTable(src, table)
	if err != nil {
		return fmt.Sprintf("the file is not valid TOML, so AMG cannot verify its [%s] table is absent; preserved untouched", strings.Join(table, "."))
	}
	if defined {
		return fmt.Sprintf("a foreign [%s] table is already defined in another form; AMG will not define it a second time, so the file was preserved untouched", strings.Join(table, "."))
	}
	return ""
}

// tomlDocumentInvalid reports why the document AMG is about to write is not
// valid TOML, or "" when the host can load it. Checking the merged bytes is the
// only guard that covers every syntax TOML allows: an inline table cannot be
// extended with a header, and a statically defined array cannot be redefined as
// a table array, so a structurally sensible-looking append can still produce a
// file the host refuses at startup.
func tomlDocumentInvalid(document []byte, file string) string {
	if !strings.EqualFold(filepath.Ext(file), ".toml") {
		return ""
	}
	if len(bytes.TrimSpace(document)) == 0 {
		return ""
	}
	var parsed map[string]any
	if err := toml.Unmarshal(document, &parsed); err != nil {
		detail := strings.TrimSpace(strings.SplitN(err.Error(), "\n", 2)[0])
		if len(detail) > 160 {
			detail = detail[:160] + "…"
		}
		return fmt.Sprintf("writing AMG's block would leave %s invalid TOML that the host cannot load (%s); the file was preserved untouched", file, detail)
	}
	return ""
}

// findBlock returns the byte range covering both marker lines, including the
// trailing newline of the end marker. A partially present marker is an error:
// AMG must never guess which half belongs to it.
func findBlock(src []byte, id string) (start, end int, ok bool, err error) {
	begin := blockBegin(id)
	endMark := blockEnd(id)
	beginAt := bytes.Index(src, []byte(begin))
	endAt := bytes.Index(src, []byte(endMark))
	switch {
	case beginAt < 0 && endAt < 0:
		return 0, 0, false, nil
	case beginAt < 0 || endAt < 0:
		return 0, 0, false, fmt.Errorf("only one %q marker is present", id)
	case endAt < beginAt:
		return 0, 0, false, fmt.Errorf("the %q end marker precedes its begin marker", id)
	}
	start = beginAt
	// Include the whole end-marker line and its newline when present.
	end = endAt + len(endMark)
	if end < len(src) && src[end] == '\n' {
		end++
	}
	return start, end, true, nil
}

// applyTextBlock inserts or updates one owned region in a shared text file.
func applyTextBlock(integ harness.Integration, opts Options, report *Report, rec *Record, file, id string, content []byte, mode os.FileMode) error {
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
		return keepContent(report, file, id, "the target is a symbolic link; AMG edits the file itself and will not replace the link, so it was preserved untouched")
	}
	src := orig
	if !existed {
		src = nil
	}
	start, end, present, err := findBlock(src, id)
	if err != nil {
		return keepContent(report, file, id, err.Error())
	}
	table := blockTOMLTable(file, id)
	newDigest := digest(content)
	ownedDigest := ""
	ownedNewline := false
	if rec != nil {
		if fr, ok := rec.file(file); ok {
			for _, entry := range fr.Entries {
				if equalPointer(entry.Pointer, []string{id}) {
					ownedDigest = entry.Digest
					ownedNewline = entry.OwnedNewline
				}
			}
		}
	}

	action := "create"
	next := src
	addedNewline := false
	switch {
	case !present:
		// A table with the same identity would make a second definition
		// invalid or ambiguous. Refuse instead of duplicating it.
		if reason := foreignTableConflict(src, table); reason != "" {
			return keepContent(report, file, id, reason)
		}
		next, addedNewline = appendBlock(src, content)
	case bytes.Equal(src[start:end], content):
		action = "unchanged"
	case ownedDigest == "" || digest(src[start:end]) != ownedDigest:
		return keepContent(report, file, id, "the AMG block was modified by another writer; preserved untouched")
	default:
		next = replaceRange(src, start, end, content)
		action = "update"
	}
	if action != "unchanged" {
		if reason := tomlDocumentInvalid(next, file); reason != "" {
			return keepContent(report, file, id, reason)
		}
	}
	entry := Entry{Pointer: []string{id}, Digest: newDigest, Bytes: len(content), OwnedNewline: addedNewline || ownedNewline}

	report.Changes = append(report.Changes, Change{
		Action:  action,
		Path:    file,
		Pointer: id,
		Bytes:   len(content),
		SHA256:  newDigest,
	})
	if action == "unchanged" {
		if ownedDigest == newDigest {
			return persistTextBlock(opts, report, rec, integ, file, entry, false, nil)
		}
		previous, found, proven, err := intentMemberRecord(opts.StateDir, integ.ID, opts.ConfigRoot, file, entry.Pointer, newDigest)
		if err != nil {
			return err
		}
		if found && !proven {
			return keepContent(report, file, id, fmt.Sprintf("an unfinished AMG write for %s cannot be verified against the target; ownership was not recorded and the write intent was kept at %s", file, intentPath(opts.StateDir, integ.ID)))
		}
		if !found {
			report.Notes = append(report.Notes, fmt.Sprintf("%s already holds the AMG block but AMG has no record of writing it; nothing was recorded, so unsetup will leave it alone.", file))
			return nil
		}
		report.Notes = append(report.Notes, fmt.Sprintf("%s was written by an earlier AMG install whose record never landed; ownership was adopted from its write intent.", file))
		return persistTextBlock(opts, report, rec, integ, file, entry, previous.FileCreated, previous.Identity)
	}
	if opts.DryRun {
		report.Status = "dry-run"
		return nil
	}
	// A new write would replace the evidence an unfinished install left for this
	// file; that is only allowed while the target still proves it.
	present, verified, err := pendingEvidence(opts.StateDir, integ.ID, opts.ConfigRoot, file)
	if err != nil {
		return err
	}
	if present && !verified {
		return keepContent(report, file, id, fmt.Sprintf("an unfinished AMG write for %s cannot be verified against the target, so nothing was written and its write intent was kept at %s for manual review", file, intentPath(opts.StateDir, integ.ID)))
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
		Path:        file,
		Kind:        KindTextBlock,
		FileCreated: !existed,
		Entries:     []Entry{entry},
	}
	staged := false
	var prevIntent *Intent
	stage := func(ident FileIdentity, _ []string) error {
		pending.Identity = &ident
		pending.Entries[0] = entry
		prev, err := recordWriteIntent(opts, integ.ID, pending)
		if prevIntent == nil {
			prevIntent = prev
		}
		if err != nil {
			return err
		}
		staged = true
		return nil
	}
	edit := func(cur []byte) ([]byte, []string, error) {
		s, e, ok, err := findBlock(cur, id)
		if err != nil {
			return nil, nil, errConcurrentChange
		}
		if !ok {
			if foreignTableConflict(cur, table) != "" {
				return nil, nil, errConcurrentChange
			}
			appended, newline := appendBlock(cur, content)
			if reason := tomlDocumentInvalid(appended, file); reason != "" {
				return nil, nil, errConcurrentChange
			}
			entry.OwnedNewline = newline || ownedNewline
			return appended, nil, nil
		}
		if bytes.Equal(cur[s:e], content) {
			return cur, nil, nil
		}
		if ownedDigest == "" || digest(cur[s:e]) != ownedDigest {
			return nil, nil, errConcurrentChange
		}
		replaced := replaceRange(cur, s, e, content)
		if reason := tomlDocumentInvalid(replaced, file); reason != "" {
			return nil, nil, errConcurrentChange
		}
		return replaced, nil, nil
	}
	var expected []byte
	if existed {
		expected = orig
	}
	outcome, err := commitAtomic(file, expected, next, nil, fileMode(file, mode), edit, stage)
	if outcome.Status != commitInstalled {
		if outcome.Status == commitUnknown {
			return keepContent(report, file, id, fmt.Sprintf("AMG's write to %s could not be verified at the target; the write intent was kept at %s for manual inspection", file, intentPath(opts.StateDir, integ.ID)))
		}
		if staged {
			if restoreErr := restoreIntent(opts.StateDir, integ.ID, prevIntent); restoreErr != nil {
				return restoreErr
			}
		}
		if errors.Is(err, errConcurrentChange) {
			return keepContent(report, file, id, "the file changed while AMG was preparing its write; the newer content is preserved untouched")
		}
		if err != nil {
			return err
		}
		report.Changes[len(report.Changes)-1].Action = "unchanged"
		report.Status = "unchanged"
		return nil
	}
	if outcome.FileCreated != pending.FileCreated {
		pending.FileCreated = outcome.FileCreated
		if _, err := recordWriteIntent(opts, integ.ID, pending); err != nil {
			return err
		}
	}
	report.Status = "installed"
	if err := persistTextBlock(opts, report, rec, integ, file, entry, outcome.FileCreated, &outcome.Identity); err != nil {
		return err
	}
	return clearIntentFile(opts.StateDir, integ.ID, file)
}

func persistTextBlock(opts Options, report *Report, rec *Record, integ harness.Integration, file string, entry Entry, created bool, identity *FileIdentity) error {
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
		fr = FileRecord{Path: file, Kind: KindTextBlock}
	}
	if identity != nil {
		fr.Identity = identity
	}
	fr.Kind = KindTextBlock
	fr.FileCreated = fr.FileCreated || created
	updated := false
	for i := range fr.Entries {
		if equalPointer(fr.Entries[i].Pointer, entry.Pointer) {
			fr.Entries[i] = entry
			updated = true
		}
	}
	if !updated {
		fr.Entries = append(fr.Entries, entry)
	}
	rec.setFile(fr)
	if err := saveRecord(opts.StateDir, rec); err != nil {
		return err
	}
	report.Record = recordPath(opts.StateDir, integ.ID)
	return nil
}

// appendBlock adds an owned region at the end of a shared file. It adds only
// the newline the previous last line needs and reports whether it did, so
// removal can drop that byte again and return the file to its original bytes.
func appendBlock(src, content []byte) (next []byte, addedNewline bool) {
	if len(src) == 0 {
		return append([]byte(nil), content...), false
	}
	out := append([]byte(nil), src...)
	if out[len(out)-1] != '\n' {
		out = append(out, '\n')
		addedNewline = true
	}
	return append(out, content...), addedNewline
}

func removeTextBlockFile(integ harness.Integration, opts Options, report *Report, fr FileRecord, src []byte) error {
	next := src
	removed := []string{}
	conflicted := false
	// Blocks are removed last first, so the block that ends the file is gone
	// before the one that may own the newline in front of it is considered.
	for i := len(fr.Entries) - 1; i >= 0; i-- {
		entry := fr.Entries[i]
		id := strings.Join(entry.Pointer, ".")
		s, e, present, err := findBlock(next, id)
		if err != nil {
			report.Conflicts = append(report.Conflicts, Conflict{Path: fr.Path, Pointer: id, Reason: err.Error()})
			report.Changes = append(report.Changes, Change{Action: "keep", Path: fr.Path, Pointer: id})
			conflicted = true
			continue
		}
		if !present {
			report.Changes = append(report.Changes, Change{Action: "unchanged", Path: fr.Path, Pointer: id})
			continue
		}
		if digest(next[s:e]) != entry.Digest {
			report.Conflicts = append(report.Conflicts, Conflict{Path: fr.Path, Pointer: id, Reason: "the AMG block was modified after AMG wrote it; preserved untouched"})
			report.Changes = append(report.Changes, Change{Action: "keep", Path: fr.Path, Pointer: id})
			conflicted = true
			continue
		}
		wasLast := e == len(next)
		next = replaceRange(next, s, e, nil)
		// The newline before a block that now ends the file may be the one
		// appending it added; dropping it restores the original final byte.
		if entry.OwnedNewline && wasLast && s > 0 && next[s-1] == '\n' {
			next = next[:s-1]
		}
		removed = append(removed, id)
	}
	if conflicted {
		report.Status = "conflict"
		return nil
	}
	if bytes.Equal(next, src) {
		return nil
	}
	if opts.DryRun {
		for _, id := range removed {
			report.Changes = append(report.Changes, Change{Action: "remove", Path: fr.Path, Pointer: id})
		}
		report.Status = "dry-run"
		return nil
	}
	backup, err := backupFile(opts.StateDir, integ.ID, fr.Path)
	if err != nil {
		return err
	}
	if backup != "" {
		report.Backups = append(report.Backups, backup)
	}
	if fr.FileCreated && len(bytes.TrimSpace(next)) == 0 {
		if err := removeChecked(fr.Path, src); err != nil {
			if errors.Is(err, errConcurrentChange) {
				return keepContent(report, fr.Path, "file", "the file changed while AMG was preparing its removal; the newer content is preserved untouched")
			}
			return err
		}
		report.Changes = append(report.Changes, Change{Action: "remove", Path: fr.Path, Pointer: "file"})
		report.Status = "removed"
		return nil
	}
	edit := func(cur []byte) ([]byte, []string, error) {
		if !bytes.Equal(cur, src) {
			return nil, nil, errConcurrentChange
		}
		return next, nil, nil
	}
	outcome, err := commitAtomic(fr.Path, src, next, nil, fileMode(fr.Path, 0o644), edit, nil)
	if err != nil {
		if errors.Is(err, errConcurrentChange) {
			return keepContent(report, fr.Path, "file", "the file changed while AMG was preparing its removal; the newer content is preserved untouched")
		}
		return err
	}
	if outcome.Status != commitInstalled {
		return keepContent(report, fr.Path, "file", "AMG could not verify the block removal at the target; preserved untouched")
	}
	for _, id := range removed {
		report.Changes = append(report.Changes, Change{Action: "remove", Path: fr.Path, Pointer: id})
	}
	report.Status = "removed"
	return nil
}

func replaceRange(src []byte, start, end int, content []byte) []byte {
	out := make([]byte, 0, len(src)-(end-start)+len(content))
	out = append(out, src[:start]...)
	out = append(out, content...)
	out = append(out, src[end:]...)
	return out
}
