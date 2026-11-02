package setup

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"

	"github.com/arcadia/amg/internal/harness"
)

// KindJSONArrayItem owns one item appended to a JSON array in a file shared
// with the host or the user. Codex hooks.json is the first user; the item is
// identified by its canonical digest, not by its index, so a user adding
// another hook does not invalidate this ownership.
const KindJSONArrayItem = "json-array-item"

// arrayAt resolves a decoded array for read-only inspection.
func arrayAt(root map[string]any, pointer []string) ([]any, bool, map[string]any) {
	if len(pointer) == 0 {
		return nil, false, nil
	}
	parent := root
	for _, key := range pointer[:len(pointer)-1] {
		next, ok := parent[key].(map[string]any)
		if !ok {
			return nil, false, nil
		}
		parent = next
	}
	raw, exists := parent[pointer[len(pointer)-1]]
	if !exists {
		return nil, false, parent
	}
	items, ok := raw.([]any)
	return items, ok, parent
}

func itemDigest(item any) (string, error) {
	raw, err := json.Marshal(item)
	if err != nil {
		return "", err
	}
	return digestOf(raw), nil
}

// arrayElementIndex finds the element whose canonical digest matches want.
func arrayElementIndex(src []byte, loc arrayLocation, want string) int {
	for i, element := range loc.elements {
		if digestOf(src[element.start:element.end]) == want {
			return i
		}
	}
	return -1
}

func applyJSONArrayItem(integ harness.Integration, opts Options, report *Report, rec *Record, file string, pointer []string, item []byte, mode os.FileMode) error {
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
		return keepContent(report, file, joinPointer(pointer), "the target is a symbolic link; AMG edits the file itself and will not replace the link, so it was preserved untouched")
	}
	src := orig
	if !existed {
		src = []byte("{}\n")
	}
	if !json.Valid(src) {
		return fmt.Errorf("%s is not valid JSON; refusing to rewrite a file AMG cannot parse", file)
	}
	var decoded any
	if err := json.Unmarshal(item, &decoded); err != nil {
		return fmt.Errorf("failed to parse the AMG array item: %w", err)
	}
	canonicalItem, err := canonicalJSON(item)
	if err != nil {
		return err
	}
	newDigest := digest(canonicalItem)
	ownedDigest := ""
	if rec != nil {
		if fr, ok := rec.file(file); ok {
			for _, entry := range fr.Entries {
				if equalPointer(entry.Pointer, pointer) {
					ownedDigest = entry.Digest
				}
			}
		}
	}

	loc, lookupErr := arrayAtPath(src, pointer)
	action := "create"
	next := src
	created := []string{}
	switch {
	case errors.Is(lookupErr, errMissing):
		leaf := append(append([]byte{'['}, canonicalItem...), ']')
		next, created, err = insertPath(src, pointer, leaf)
		if err != nil {
			return fmt.Errorf("failed to create %s in %s: %w", joinPointer(pointer), file, err)
		}
		// The array is a container AMG created too. Recording it is what lets
		// unsetup prune the empty array, and the file above it, once the item
		// is gone.
		created = append(created, joinPointer(pointer))
	case lookupErr != nil:
		return keepContent(report, file, joinPointer(pointer), lookupErr.Error()+"; preserved untouched")
	case arrayElementIndex(src, loc, newDigest) >= 0:
		action = "unchanged"
	case ownedDigest != "":
		index := arrayElementIndex(src, loc, ownedDigest)
		if index < 0 {
			return keepContent(report, file, joinPointer(pointer), "the AMG array item was removed or replaced by another writer; preserved untouched")
		}
		next = replaceArrayElement(src, loc, index, canonicalItem)
		action = "update"
	default:
		next = insertArrayElement(src, loc, canonicalItem)
	}
	entry := Entry{Pointer: pointer, Digest: newDigest, Bytes: len(item)}
	report.Changes = append(report.Changes, Change{Action: action, Path: file, Pointer: joinPointer(pointer) + "[]", Bytes: len(item), SHA256: newDigest})
	if action == "unchanged" {
		switch {
		case ownedDigest == newDigest:
			return persistJSONArrayItem(opts, report, rec, integ, file, entry, nil, false, nil)
		default:
			previous, found, proven, err := intentMemberRecord(opts.StateDir, integ.ID, opts.ConfigRoot, file, pointer, newDigest)
			if err != nil {
				return err
			}
			if found && !proven {
				return keepContent(report, file, joinPointer(pointer), fmt.Sprintf("an unfinished AMG write for %s cannot be verified against the target; ownership was not recorded and the write intent was kept at %s", file, intentPath(opts.StateDir, integ.ID)))
			}
			if !found {
				report.Notes = append(report.Notes, fmt.Sprintf("%s already holds the AMG array item but AMG has no record of writing it; nothing was recorded, so unsetup will leave it alone.", file))
				return nil
			}
			report.Notes = append(report.Notes, fmt.Sprintf("%s was written by an earlier AMG install whose record never landed; ownership was adopted from its write intent.", file))
			if err := persistJSONArrayItem(opts, report, rec, integ, file, entry, previous.CreatedContainers, previous.FileCreated, previous.Identity); err != nil {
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
	// A new write would replace the evidence an unfinished install left for
	// this file; that is only allowed while the target still proves it.
	present, verified, err := pendingEvidence(opts.StateDir, integ.ID, opts.ConfigRoot, file)
	if err != nil {
		return err
	}
	if present && !verified {
		return keepContent(report, file, joinPointer(pointer), fmt.Sprintf("an unfinished AMG write for %s cannot be verified against the target, so nothing was written and its write intent was kept at %s for manual review", file, intentPath(opts.StateDir, integ.ID)))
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
		Kind:              KindJSONArrayItem,
		FileCreated:       !existed,
		CreatedContainers: created,
		Entries:           []Entry{entry},
	}
	// The stage closure persists this write before the rename can land, so a
	// crash between the commit and the ownership record leaves evidence a later
	// run can verify instead of a hook AMG cannot name.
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
	edit := func(cur []byte) ([]byte, []string, error) {
		if !bytes.Equal(cur, src) {
			return nil, nil, errConcurrentChange
		}
		return next, created, nil
	}
	var expected []byte
	if existed {
		expected = orig
	}
	outcome, err := commitAtomic(file, expected, next, created, fileMode(file, mode), edit, stage)
	if outcome.Status != commitInstalled {
		if outcome.Status == commitUnknown {
			return keepContent(report, file, joinPointer(pointer), fmt.Sprintf("AMG's write to %s could not be verified at the target, so ownership was not recorded; the write intent was kept at %s for manual inspection", file, intentPath(opts.StateDir, integ.ID)))
		}
		if staged {
			if restoreErr := restoreIntent(opts.StateDir, integ.ID, prevIntent); restoreErr != nil {
				return restoreErr
			}
		}
		if errors.Is(err, errConcurrentChange) {
			return keepContent(report, file, joinPointer(pointer), "the file changed while AMG was preparing its write; the newer content is preserved untouched")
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
	if err := persistJSONArrayItem(opts, report, rec, integ, file, entry, outcome.Created, outcome.FileCreated, &outcome.Identity); err != nil {
		return err
	}
	return clearIntentFile(opts.StateDir, integ.ID, file)
}

func persistJSONArrayItem(opts Options, report *Report, rec *Record, integ harness.Integration, file string, entry Entry, containers []string, created bool, identity *FileIdentity) error {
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
		fr = FileRecord{Path: file, Kind: KindJSONArrayItem}
	}
	if identity != nil {
		fr.Identity = identity
	}
	fr.Kind = KindJSONArrayItem
	fr.FileCreated = fr.FileCreated || created
	fr.CreatedContainers = mergeContainers(fr.CreatedContainers, containers)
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

func removeJSONArrayItemFile(integ harness.Integration, opts Options, report *Report, fr FileRecord, src []byte) error {
	if !json.Valid(src) {
		return keepContent(report, fr.Path, "json-array", "file is no longer valid JSON; preserved untouched")
	}
	next := src
	removed := []string{}
	conflicted := false
	for _, entry := range fr.Entries {
		name := joinPointer(entry.Pointer)
		loc, err := arrayAtPath(next, entry.Pointer)
		if errors.Is(err, errMissing) {
			report.Changes = append(report.Changes, Change{Action: "unchanged", Path: fr.Path, Pointer: name})
			continue
		}
		if err != nil {
			report.Conflicts = append(report.Conflicts, Conflict{Path: fr.Path, Pointer: name, Reason: err.Error() + "; preserved untouched"})
			conflicted = true
			continue
		}
		index := arrayElementIndex(next, loc, entry.Digest)
		if index < 0 {
			report.Changes = append(report.Changes, Change{Action: "unchanged", Path: fr.Path, Pointer: name})
			continue
		}
		next = deleteArrayElement(next, loc, index)
		removed = append(removed, name)
	}
	if conflicted {
		report.Status = "conflict"
		return nil
	}
	if len(removed) == 0 {
		return nil
	}
	// Only containers AMG itself created are pruned, and only while they are
	// empty: someone else's empty array or object stays where they put it.
	next, pruned := pruneContainers(next, fr.CreatedContainers)
	recordRemovals := func(containers []string) {
		for _, name := range removed {
			report.Changes = append(report.Changes, Change{Action: "remove", Path: fr.Path, Pointer: name})
		}
		for _, container := range containers {
			report.Changes = append(report.Changes, Change{Action: "remove", Path: fr.Path, Pointer: container})
		}
	}
	if opts.DryRun {
		recordRemovals(pruned)
		report.Status = "dry-run"
		return nil
	}
	if fr.FileCreated && emptyDocument(next) {
		if err := removeChecked(fr.Path, src); err != nil {
			if errors.Is(err, errConcurrentChange) {
				return keepContent(report, fr.Path, "json-array", "the file changed while AMG was preparing its removal; the newer content is preserved untouched")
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
		return next, pruned, nil
	}
	outcome, err := commitAtomic(fr.Path, src, next, pruned, fileMode(fr.Path, 0o644), edit, nil)
	if err != nil {
		if errors.Is(err, errConcurrentChange) {
			return keepContent(report, fr.Path, "json-array", "the file changed while AMG was preparing its removal; the newer content is preserved untouched")
		}
		return err
	}
	if outcome.Status != commitInstalled {
		return keepContent(report, fr.Path, "json-array", "AMG could not verify the array-item removal at the target; preserved untouched")
	}
	recordRemovals(outcome.Created)
	report.Status = "removed"
	return nil
}

func joinPointer(pointer []string) string {
	if len(pointer) == 0 {
		return ""
	}
	out := pointer[0]
	for _, part := range pointer[1:] {
		out += "." + part
	}
	return out
}
