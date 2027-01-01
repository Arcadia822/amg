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
	"syscall"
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

// FileIdentity pins the file AMG's bytes landed in. A rename or a fresh create
// installs a new device/inode pair, so a file someone else wrote never carries
// the identity of the file AMG staged, even when the bytes are identical.
type FileIdentity struct {
	Dev uint64 `json:"dev"`
	Ino uint64 `json:"ino"`
}

// RootIdentity pins the directory a config root actually resolved to. It is
// recorded once, when the root is first used, and compared against the root as
// it resolves now: a symlink keeps its spelling while pointing elsewhere, so
// only the resolved device/inode pair can tell the two roots apart.
type RootIdentity struct {
	Resolved string `json:"resolved"`
	Dev      uint64 `json:"dev"`
	Ino      uint64 `json:"ino"`
}

func fileIdentity(path string) (FileIdentity, error) {
	info, err := os.Stat(path)
	if err != nil {
		return FileIdentity{}, err
	}
	stat, ok := info.Sys().(*syscall.Stat_t)
	if !ok {
		return FileIdentity{}, fmt.Errorf("cannot read the device/inode identity of %s", path)
	}
	return FileIdentity{Dev: uint64(stat.Dev), Ino: uint64(stat.Ino)}, nil
}

func rootIdentity(path string) (RootIdentity, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return RootIdentity{}, err
	}
	ident, err := fileIdentity(resolved)
	if err != nil {
		return RootIdentity{}, err
	}
	return RootIdentity{Resolved: resolved, Dev: ident.Dev, Ino: ident.Ino}, nil
}

// sameAs reports whether the root recorded here still is the directory at
// path. The resolved spelling is informational; the device/inode pair decides.
func (r *RootIdentity) sameAs(path string) bool {
	if r == nil {
		return false
	}
	current, err := rootIdentity(path)
	if err != nil {
		return false
	}
	return current.Dev == r.Dev && current.Ino == r.Ino
}

// stillInstalled reports whether path still carries the file AMG staged: the
// same device/inode pair. Identical bytes written by someone else do not pass.
func stillInstalled(path string, fr FileRecord) (bool, error) {
	if fr.Identity == nil {
		return false, nil
	}
	ident, err := fileIdentity(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return ident == *fr.Identity, nil
}

// Entry is one owned change. Digest is the sha256 of what AMG wrote for that
// member: the canonical JSON encoding of the value, not the bytes surrounding
// it. Host or user reformatting therefore never looks like drift, while any
// semantic edit does. Whole-file entries hash the file's own bytes.
type Entry struct {
	Pointer []string `json:"pointer,omitempty"`
	Digest  string   `json:"digest"`
	Bytes   int      `json:"bytes"`
	// OwnedNewline records that appending this region also added the newline
	// the previous last line was missing. Removal drops that byte again, so a
	// file that did not end with a newline keeps not ending with one.
	OwnedNewline bool `json:"owned_newline,omitempty"`
}

// FileRecord is the ownership state for one file.
type FileRecord struct {
	Path string `json:"path"`
	Kind string `json:"kind"`
	// Identity is the file AMG's bytes landed in: the device/inode pair the
	// commit verified. It separates AMG's own file from a foreign file that
	// happens to hold identical bytes, so a removal refuses a path whose
	// identity changed.
	Identity *FileIdentity `json:"identity,omitempty"`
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
	Schema     string `json:"schema"`
	Harness    string `json:"harness"`
	ConfigRoot string `json:"config_root"`
	// RootIdentity is the config root as it resolved when the record was
	// created; every later run must still resolve to it.
	RootIdentity *RootIdentity `json:"root_identity,omitempty"`
	GatewayURL       string        `json:"gateway_url"`
	TokenFile        string        `json:"token_file,omitempty"`
	AMGBinary        string        `json:"amg_binary"`
	InstalledVersion string        `json:"installed_version,omitempty"`
	ArtifactDigest   string        `json:"artifact_digest,omitempty"`
	CreatedAt        string        `json:"created_at"`
	UpdatedAt        string        `json:"updated_at"`
	Files            []FileRecord  `json:"files"`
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
	if rec.RootIdentity == nil {
		root, err := rootIdentity(rec.ConfigRoot)
		if err != nil {
			return fmt.Errorf("failed to record the identity of config root %s: %w", rec.ConfigRoot, err)
		}
		rec.RootIdentity = &root
	}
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
