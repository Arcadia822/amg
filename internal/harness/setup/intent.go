package setup

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"time"
)

// Intent is the durable record of a write AMG staged and has not finished
// recording. It is saved before the staged file is renamed into place, so a
// crash between the commit and the ownership record still names exactly what
// AMG wrote and which file identity it wrote it into. A later run trusts those
// bytes only while the target still carries the recorded identity and digest:
// identical content written by someone else proves nothing, and an intent that
// cannot be verified stays on disk as a conflict for the operator instead of
// authorizing a removal.
type Intent struct {
	Schema       string        `json:"schema"`
	Harness      string        `json:"harness"`
	ConfigRoot   string        `json:"config_root"`
	RootIdentity *RootIdentity `json:"root_identity,omitempty"`
	GatewayURL   string        `json:"gateway_url,omitempty"`
	StartedAt    string        `json:"started_at"`
	Files        []FileRecord  `json:"files"`
}

func intentPath(stateDir, harness string) string {
	return filepath.Join(stateDir, intentDir, harness+".json")
}

func loadIntent(stateDir, harness string) (*Intent, error) {
	path := intentPath(stateDir, harness)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var intent Intent
	if err := json.Unmarshal(data, &intent); err != nil {
		return nil, fmt.Errorf("write intent %s is not valid JSON: %w", path, err)
	}
	if intent.Schema != IntentSchema {
		return nil, fmt.Errorf("write intent %s has unsupported schema %q", path, intent.Schema)
	}
	if len(intent.Files) == 0 {
		// An intent that names no write proves nothing; treat it as absent.
		return nil, nil
	}
	return &intent, nil
}

func saveIntent(stateDir string, intent *Intent) error {
	intent.Schema = IntentSchema
	if intent.StartedAt == "" {
		intent.StartedAt = time.Now().UTC().Format(time.RFC3339)
	}
	if intent.RootIdentity == nil {
		root, err := rootIdentity(intent.ConfigRoot)
		if err != nil {
			return fmt.Errorf("failed to record the identity of config root %s: %w", intent.ConfigRoot, err)
		}
		intent.RootIdentity = &root
	}
	data, err := json.MarshalIndent(intent, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(intentPath(stateDir, intent.Harness), append(data, '\n'), 0o600)
}

func clearIntent(stateDir, harness string) error {
	err := os.Remove(intentPath(stateDir, harness))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	return nil
}

// clearIntentFile drops one path from the intent once its ownership is
// recorded, so the evidence an unfinished install left for other files
// survives.
func clearIntentFile(stateDir, harness, path string) error {
	intent, err := loadIntent(stateDir, harness)
	if err != nil || intent == nil {
		return err
	}
	kept := make([]FileRecord, 0, len(intent.Files))
	for _, fr := range intent.Files {
		if fr.Path != path {
			kept = append(kept, fr)
		}
	}
	intent.Files = kept
	if len(intent.Files) == 0 {
		return clearIntent(stateDir, harness)
	}
	return saveIntent(stateDir, intent)
}

// restoreIntent rewinds the intent to the state it had before a step whose
// commit did not land. A definite failure must not leave standing authorization
// behind.
func restoreIntent(stateDir, harness string, prev *Intent) error {
	if prev == nil || len(prev.Files) == 0 {
		return clearIntent(stateDir, harness)
	}
	return saveIntent(stateDir, prev)
}

// pendingIntent returns the unfinished-install proof for this harness, but only
// when it belongs to the requested config root: another root's intent names
// files this command must never touch. The root is compared by the directory
// identity it resolved to, so a retargeted symlink is a different root.
func pendingIntent(stateDir, harness, configRoot string) (*Intent, error) {
	intent, err := loadIntent(stateDir, harness)
	if err != nil || intent == nil {
		return nil, err
	}
	if !intent.RootIdentity.sameAs(configRoot) {
		return nil, nil
	}
	return intent, nil
}

// recordWriteIntent persists, before the target is touched, that AMG staged
// this file record and which file it staged it in. The save proves the state
// directory is writable, so a state failure happens here instead of leaving a
// committed target with no way to prove ownership. It returns the intent as it
// was before the write, so a commit that does not land can restore it.
func recordWriteIntent(opts Options, harness string, fr FileRecord) (*Intent, error) {
	intent, err := loadIntent(opts.StateDir, harness)
	if err != nil {
		return nil, err
	}
	prev := intent
	if intent == nil {
		intent = &Intent{Harness: harness}
	} else if !intent.RootIdentity.sameAs(opts.ConfigRoot) {
		return nil, fmt.Errorf("state directory %s holds an unfinished install for config root %s; finish or unsetup it there, or pass a separate --state-dir",
			opts.StateDir, intent.ConfigRoot)
	}
	intent.ConfigRoot = opts.ConfigRoot
	intent.GatewayURL = opts.GatewayURL
	intent.setFile(fr)
	if err := saveIntent(opts.StateDir, intent); err != nil {
		return prev, err
	}
	return prev, nil
}

// intentMemberRecord reports the unfinished install's evidence for this JSON
// member. present says an intent names the file; proven says the target still
// is the file AMG staged and holds the recorded digest, which is the only state
// adoption may trust.
func intentMemberRecord(stateDir, harness, configRoot, path string, pointer []string, digestValue string) (FileRecord, bool, bool, error) {
	fr, ok, err := adoptableIntent(stateDir, harness, configRoot, path)
	if err != nil || !ok {
		return FileRecord{}, false, false, err
	}
	for _, e := range fr.Entries {
		if equalPointer(e.Pointer, pointer) && e.Digest == digestValue {
			installed, err := stillInstalled(path, fr)
			return fr, true, installed, err
		}
	}
	return fr, true, false, nil
}

// intentFileRecord reports the same evidence for a wholly owned file.
func intentFileRecord(stateDir, harness, configRoot, path, digestValue string) (FileRecord, bool, bool, error) {
	fr, ok, err := adoptableIntent(stateDir, harness, configRoot, path)
	if err != nil || !ok {
		return FileRecord{}, false, false, err
	}
	for _, e := range fr.Entries {
		if e.Digest == digestValue {
			installed, err := stillInstalled(path, fr)
			return fr, true, installed, err
		}
	}
	return fr, true, false, nil
}

// pendingEvidence reports whether an unfinished install names path, and whether
// the target still proves that write. present with verified false is the state
// nothing may overwrite or discard: the old attempt is unresolved and only the
// operator can say what happened.
func pendingEvidence(stateDir, harness, configRoot, path string) (present, verified bool, err error) {
	fr, ok, err := adoptableIntent(stateDir, harness, configRoot, path)
	if err != nil || !ok {
		return false, false, err
	}
	installed, err := stillInstalled(path, fr)
	if err != nil || !installed {
		return true, false, err
	}
	intact, err := intentIntact(fr)
	return true, intact, err
}

// adoptableIntent reports the file record an interrupted install left behind
// for path, when it belongs to the requested config root.
func adoptableIntent(stateDir, harness, configRoot, path string) (FileRecord, bool, error) {
	intent, err := pendingIntent(stateDir, harness, configRoot)
	if err != nil || intent == nil {
		return FileRecord{}, false, err
	}
	fr, ok := findFileRecord(intent.Files, path)
	return fr, ok, nil
}

func (in *Intent) setFile(fr FileRecord) {
	for i := range in.Files {
		if in.Files[i].Path == fr.Path {
			in.Files[i] = fr
			return
		}
	}
	in.Files = append(in.Files, fr)
}
