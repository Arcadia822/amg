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

// Intent is the durable record of a write AMG started and has not finished
// recording. It is saved before the target changes, so a crash between the
// target commit and the ownership record still leaves proof of exactly what AMG
// wrote. A later run adopts those bytes from it; it never covers content AMG
// did not write, which is why an identical foreign file stays unowned.
type Intent struct {
	Schema     string       `json:"schema"`
	Harness    string       `json:"harness"`
	ConfigRoot string       `json:"config_root"`
	GatewayURL string       `json:"gateway_url,omitempty"`
	StartedAt  string       `json:"started_at"`
	Files      []FileRecord `json:"files"`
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
	return &intent, nil
}

func saveIntent(stateDir string, intent *Intent) error {
	intent.Schema = IntentSchema
	if intent.StartedAt == "" {
		intent.StartedAt = time.Now().UTC().Format(time.RFC3339)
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

// pendingIntent returns the unfinished-install proof for this harness, but only
// when it belongs to the requested config root: another root's intent names
// files this command must never touch.
func pendingIntent(stateDir, harness, configRoot string) (*Intent, error) {
	intent, err := loadIntent(stateDir, harness)
	if err != nil || intent == nil {
		return nil, err
	}
	if !sameRoot(intent.ConfigRoot, configRoot) {
		return nil, nil
	}
	return intent, nil
}

func sameRoot(a, b string) bool {
	if a == "" || b == "" {
		return true
	}
	return filepath.Clean(a) == filepath.Clean(b)
}

// recordWriteIntent persists, before the target is touched, that AMG is about
// to write this file record. The save proves the state directory is writable,
// so a state failure happens here instead of leaving a committed target with no
// way to prove ownership. A failed save leaves the target byte-identical.
func recordWriteIntent(opts Options, harness string, fr FileRecord) error {
	intent, err := loadIntent(opts.StateDir, harness)
	if err != nil {
		return err
	}
	if intent == nil {
		intent = &Intent{Harness: harness}
	} else if !sameRoot(intent.ConfigRoot, opts.ConfigRoot) {
		return fmt.Errorf("state directory %s holds an unfinished install for config root %s; finish or unsetup it there, or pass a separate --state-dir",
			opts.StateDir, intent.ConfigRoot)
	}
	intent.ConfigRoot = opts.ConfigRoot
	intent.GatewayURL = opts.GatewayURL
	intent.setFile(fr)
	return saveIntent(opts.StateDir, intent)
}

// intentMemberRecord returns the file record an unfinished AMG install left for
// this exact JSON member and digest, so its ownership flags can be adopted too.
func intentMemberRecord(stateDir, harness, configRoot, path string, pointer []string, digestValue string) (FileRecord, bool, error) {
	fr, ok, err := adoptableIntent(stateDir, harness, configRoot, path)
	if err != nil || !ok {
		return FileRecord{}, false, err
	}
	for _, e := range fr.Entries {
		if equalPointer(e.Pointer, pointer) && e.Digest == digestValue {
			return fr, true, nil
		}
	}
	return FileRecord{}, false, nil
}

// intentFileRecord returns the file record an unfinished AMG install left for
// this whole file and digest.
func intentFileRecord(stateDir, harness, configRoot, path, digestValue string) (FileRecord, bool, error) {
	fr, ok, err := adoptableIntent(stateDir, harness, configRoot, path)
	if err != nil || !ok {
		return FileRecord{}, false, err
	}
	if len(fr.Entries) > 0 && fr.Entries[0].Digest == digestValue {
		return fr, true, nil
	}
	return FileRecord{}, false, nil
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
