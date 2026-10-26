package setup

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"time"
)

const (
	// RecordSchema versions the on-disk ownership record.
	RecordSchema = "amg.setup.record.v1"
	// IntentSchema versions the pending-write intent.
	IntentSchema = "amg.setup.intent.v1"
	// ReportSchema versions the machine-readable command report.
	ReportSchema = "amg.setup.v1"

	recordDir      = "records"
	backupDir      = "backups"
	intentDir      = "intents"
	writerLockFile = "writer.lock"

	// KindJSON is a member of a JSON document shared with the harness and its user.
	KindJSON = "json-member"
	// KindFile is a file AMG created and owns entirely.
	KindFile = "file"
)

// Entry is one owned change. Digest is the sha256 of what AMG wrote for that
// member: the canonical JSON encoding of the value, not the bytes surrounding
// it. Host or user reformatting therefore never looks like drift, while any
// semantic edit does. Whole-file entries hash the file's own bytes.
type Entry struct {
	Pointer []string `json:"pointer,omitempty"`
	Digest  string   `json:"digest"`
	Bytes   int      `json:"bytes"`
}

// FileRecord is the ownership state for one file.
type FileRecord struct {
	Path string `json:"path"`
	Kind string `json:"kind"`
	// FileCreated is true when AMG created the file itself, so unsetup removes
	// it once every owned member is gone.
	FileCreated bool `json:"file_created,omitempty"`
	// CreatedContainers lists, deepest last, the dotted object paths AMG created
	// while inserting a member (for example "mcpServers").
	CreatedContainers []string `json:"created_containers,omitempty"`
	Backup            string   `json:"backup,omitempty"`
	Entries           []Entry  `json:"entries"`
}

// Record is the ownership manifest for one harness. It is the only source of
// truth for what AMG may remove.
type Record struct {
	Schema     string       `json:"schema"`
	Harness    string       `json:"harness"`
	ConfigRoot string       `json:"config_root"`
	GatewayURL string       `json:"gateway_url"`
	TokenFile  string       `json:"token_file,omitempty"`
	AMGBinary  string       `json:"amg_binary"`
	CreatedAt  string       `json:"created_at"`
	UpdatedAt  string       `json:"updated_at"`
	Files      []FileRecord `json:"files"`
}

func digest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func recordPath(stateDir, harness string) string {
	return filepath.Join(stateDir, recordDir, harness+".json")
}

func loadRecord(stateDir, harness string) (*Record, error) {
	path := recordPath(stateDir, harness)
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var rec Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return nil, fmt.Errorf("ownership record %s is not valid JSON: %w", path, err)
	}
	if rec.Schema != RecordSchema {
		return nil, fmt.Errorf("ownership record %s has unsupported schema %q", path, rec.Schema)
	}
	return &rec, nil
}

func saveRecord(stateDir string, rec *Record) error {
	rec.Schema = RecordSchema
	if rec.CreatedAt == "" {
		rec.CreatedAt = time.Now().UTC().Format(time.RFC3339)
	}
	rec.UpdatedAt = time.Now().UTC().Format(time.RFC3339)
	sort.SliceStable(rec.Files, func(i, j int) bool { return rec.Files[i].Path < rec.Files[j].Path })
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic(recordPath(stateDir, rec.Harness), append(data, '\n'), 0o600)
}

func deleteRecord(stateDir, harness string) error {
	err := os.Remove(recordPath(stateDir, harness))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	return err
}

// backupFile copies an existing file into the state directory under a unique
// name. An existing backup is never overwritten, and a backup is never restored
// automatically: it is a recovery aid for the operator, not a write source.
func backupFile(stateDir, harness, path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", nil
		}
		return "", err
	}
	dir := filepath.Join(stateDir, backupDir)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	name := fmt.Sprintf("%s-%s-%d.bak", harness, filepath.Base(path), time.Now().UnixNano())
	target := filepath.Join(dir, name)
	if err := writeFileAtomic(target, data, 0o600); err != nil {
		return "", err
	}
	return target, nil
}

// writeFileAtomic writes data to a temporary file beside path and renames it
// into place, so a reader never observes a partially written file. It is for
// AMG's own state files; harness configuration goes through commitAtomic, which
// verifies the target bytes at commit time.
func writeFileAtomic(path string, data []byte, mode os.FileMode) error {
	tmp, err := writeTemp(path, data, mode)
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// writeTemp writes data to a fresh temporary file beside path, synced and
// closed, and returns its name for the caller to rename or remove.
func writeTemp(path string, data []byte, mode os.FileMode) (string, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	f, err := os.CreateTemp(dir, ".amg-setup-*")
	if err != nil {
		return "", err
	}
	tmp := f.Name()
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmp)
	}
	if err := f.Chmod(mode); err != nil {
		cleanup()
		return "", err
	}
	if _, err := f.Write(data); err != nil {
		cleanup()
		return "", err
	}
	if err := f.Sync(); err != nil {
		cleanup()
		return "", err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	return tmp, nil
}

// fileMode returns the mode to write path with: the existing file's mode when
// it exists, otherwise the requested default.
func fileMode(path string, fallback os.FileMode) os.FileMode {
	info, err := os.Stat(path)
	if err != nil {
		return fallback
	}
	return info.Mode().Perm()
}
