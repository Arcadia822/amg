package core

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// The vault is Core's dedicated credential store. It is deliberately not a
// DocumentStore namespace: the App storage engine hands App payloads to Apps, and an
// ordinary Read must not be able to return a secret even by mistake. A separate file
// with a separate interface makes that a type boundary instead of a convention.
const (
	vaultDirName    = "vault"
	vaultDataName   = "vault.json"
	vaultKeyName    = "vault.key"
	vaultDirPerm    = 0o700
	vaultFilePerm   = 0o600
	vaultKeyLen     = 32
	vaultNonceLen   = 12
	vaultEnvelopeV1 = 1
)

// vaultKDFName and vaultAEADName are pinned in the envelope so a future change is a
// refused version rather than a silent reinterpretation of stored records.
const (
	vaultKDFName  = "hkdf-sha256"
	vaultAEADName = "aes-256-gcm"
)

// Vault file layout. Only ciphertext and routing metadata are written: an operator
// (or a backup, or a log) can see which App holds which name and revision, never a
// value.
type vaultFile struct {
	Version int           `json:"version"`
	KDF     string        `json:"kdf"`
	AEAD    string        `json:"aead"`
	Entries []vaultRecord `json:"entries,omitempty"`
}

type vaultRecord struct {
	App        string    `json:"app"`
	Name       string    `json:"name"`
	Kind       string    `json:"kind"`
	Nonce      []byte    `json:"nonce"`
	Ciphertext []byte    `json:"ciphertext"`
	Rev        uint64    `json:"rev"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// Vault is the encrypted credential and setting store for every App of one gateway.
// All operations serialize on mu; the on-disk commit is atomic, so a crash leaves
// either the previous file or the new one. Single-writer exclusivity across
// processes comes from the App-state engine's data directory lock (FAC-56): the vault
// lives under the same data directory and does not take a second lock of its own. A
// writer that somehow bypassed that lock loses an update to the atomic rename instead
// of corrupting the file.
//
// A vault that cannot authenticate its file or its key is sealed: every read and
// write then returns the sealed error. There is no plaintext fallback, no empty
// rebuild and no .bak rescue path, because any of those would hide exactly the
// failure an operator has to see.
type Vault struct {
	mu       sync.Mutex
	dir      string
	dataPath string
	keyPath  string
	key      []byte
	file     vaultFile
	sealed   error
}

// OpenVault opens (and, on a fresh data directory, initialises) the vault below
// dataDir. A data directory whose vault cannot be trusted does not fail the process:
// the vault is returned sealed, so the rest of the gateway stays usable while every
// vault operation reports the real cause.
func OpenVault(dataDir string) (*Vault, error) {
	v := &Vault{
		dir:      filepath.Join(dataDir, vaultDirName),
		dataPath: filepath.Join(dataDir, vaultDirName, vaultDataName),
		keyPath:  filepath.Join(dataDir, vaultKeyName),
		file: vaultFile{
			Version: vaultEnvelopeV1,
			KDF:     vaultKDFName,
			AEAD:    vaultAEADName,
		},
	}
	if err := os.MkdirAll(v.dir, vaultDirPerm); err != nil {
		return nil, fmt.Errorf("create vault dir: %w", err)
	}
	// A freshly created directory is only durable once its parent is synced, the same rule
	// the file commit follows: without this, a crash right after creating the vault could
	// leave the key and the records in a directory the filesystem never recorded.
	if err := syncDir(filepath.Dir(v.dir)); err != nil {
		v.sealed = sealedf("sync data dir after creating the vault dir: %v", err)
		return v, nil
	}
	if err := restrictPath(v.dir, vaultDirPerm); err != nil {
		v.sealed = err
		return v, nil
	}
	v.sealed = v.load()
	return v, nil
}

// Vault returns the credential store this Service owns. It is a Core capability, not
// an App document namespace: an ordinary document read can never reach it.
func (s *Service) Vault() model.VaultAccess { return s.vault }

// Credential implements model.AppCredentialProvider. It answers only for the App it
// is called with and reports model.ErrVaultUnknown for a name that App never declared
// or stored, so an AppContext derived from one App has no way to name another App's
// secret. This is the read path a FAC-20/FAC-21 AppContext reuses.
func (s *Service) Credential(ctx context.Context, appID, name string) (string, error) {
	if s.vault == nil {
		return "", fmt.Errorf("%w: no vault is configured", model.ErrVaultUnknown)
	}
	return s.vault.Value(ctx, appID, name)
}

// Status reports why the vault is sealed, or nil while it is usable. The message is
// safe to show: it names files and revisions, never a value.
func (v *Vault) Status() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.sealed
}

// load reads the master key and the stored records. The order matters: whether the
// vault file exists decides if a missing key may be minted, so the file is read
// first and a missing key over existing data is refused instead of silently
// replacing the box with an empty one under a brand new key.
func (v *Vault) load() error {
	raw, dataErr := os.ReadFile(v.dataPath)
	dataExists := dataErr == nil
	if dataErr != nil && !errors.Is(dataErr, os.ErrNotExist) {
		return sealedf("read %s: %v", v.dataPath, dataErr)
	}

	key, keyErr := v.loadOrCreateKey(dataExists)
	if keyErr != nil {
		return keyErr
	}
	v.key = key

	if !dataExists {
		return nil
	}
	if err := restrictPath(v.dataPath, vaultFilePerm); err != nil {
		return err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return sealedCorruptf("%s is empty", v.dataPath)
	}
	var file vaultFile
	if err := json.Unmarshal(raw, &file); err != nil {
		return sealedCorruptf("%s is not valid JSON: %v", v.dataPath, err)
	}
	if err := validateVaultFile(&file); err != nil {
		return err
	}
	v.file = file
	return nil
}

// loadOrCreateKey returns the 32-byte master key, minting it once for a data
// directory that has never held vault data. Existing records without their key are
// sealed, never re-keyed: minting here would turn "the backup is incomplete" into
// "the gateway silently forgot every credential".
func (v *Vault) loadOrCreateKey(dataExists bool) ([]byte, error) {
	raw, err := os.ReadFile(v.keyPath)
	switch {
	case err == nil:
		if len(raw) != vaultKeyLen {
			return nil, sealedf("%s holds %d bytes, expected %d", v.keyPath, len(raw), vaultKeyLen)
		}
		if err := restrictPath(v.keyPath, vaultFilePerm); err != nil {
			return nil, err
		}
		return raw, nil
	case errors.Is(err, os.ErrNotExist):
		if dataExists {
			return nil, sealedf("%s is missing while %s exists; restore the key from the data directory backup instead of minting a new one", v.keyPath, v.dataPath)
		}
	default:
		return nil, sealedf("read %s: %v", v.keyPath, err)
	}

	key := make([]byte, vaultKeyLen)
	if _, err := rand.Read(key); err != nil {
		return nil, sealedf("generate master key: %v", err)
	}
	f, err := os.OpenFile(v.keyPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, vaultFilePerm)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			// Another opener won the race for a brand new data directory. Its key is
			// the box's key; this one is discarded.
			first, readErr := os.ReadFile(v.keyPath)
			if readErr != nil {
				return nil, sealedf("read %s: %v", v.keyPath, readErr)
			}
			if len(first) != vaultKeyLen {
				return nil, sealedf("%s holds %d bytes, expected %d", v.keyPath, len(first), vaultKeyLen)
			}
			return first, nil
		}
		return nil, sealedf("create %s: %v", v.keyPath, err)
	}
	if _, err := f.Write(key); err != nil {
		_ = f.Close()
		return nil, sealedf("write %s: %v", v.keyPath, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return nil, sealedf("sync %s: %v", v.keyPath, err)
	}
	if err := f.Close(); err != nil {
		return nil, sealedf("close %s: %v", v.keyPath, err)
	}
	if err := syncDir(filepath.Dir(v.keyPath)); err != nil {
		return nil, sealedf("sync key dir: %v", err)
	}
	return key, nil
}

// validateVaultFile refuses a file this build cannot interpret and a file whose
// routing metadata is inconsistent with itself.
func validateVaultFile(file *vaultFile) error {
	if file.Version != vaultEnvelopeV1 {
		return sealedCorruptf("unsupported vault version %d", file.Version)
	}
	if file.KDF != vaultKDFName || file.AEAD != vaultAEADName {
		return sealedCorruptf("unsupported vault crypto %s/%s", file.KDF, file.AEAD)
	}
	seen := make(map[string]bool, len(file.Entries))
	for i := range file.Entries {
		rec := &file.Entries[i]
		if strings.TrimSpace(rec.App) == "" || strings.TrimSpace(rec.Name) == "" {
			return sealedCorruptf("vault entry %d has no app or name", i)
		}
		if rec.Kind != model.VaultKindCredential && rec.Kind != model.VaultKindSetting {
			return sealedCorruptf("vault entry %s/%s has unknown kind %q", rec.App, rec.Name, rec.Kind)
		}
		if len(rec.Nonce) != vaultNonceLen || len(rec.Ciphertext) == 0 || rec.Rev == 0 {
			return sealedCorruptf("vault entry %s/%s is incomplete", rec.App, rec.Name)
		}
		key := rec.App + "\x00" + rec.Name
		if seen[key] {
			return sealedCorruptf("vault entry %s/%s is stored twice", rec.App, rec.Name)
		}
		seen[key] = true
	}
	return nil
}

// Entries lists metadata for one App. It never decrypts and never returns a value.
func (v *Vault) Entries(_ context.Context, appID string) ([]model.VaultEntry, error) {
	if strings.TrimSpace(appID) == "" {
		return nil, fmt.Errorf("%w: app is required", ErrInvalid)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.sealed != nil {
		return nil, v.sealed
	}
	out := make([]model.VaultEntry, 0, len(v.file.Entries))
	for _, rec := range v.file.Entries {
		if rec.App != appID {
			continue
		}
		out = append(out, model.VaultEntry{App: rec.App, Name: rec.Name, Kind: rec.Kind, Rev: rec.Rev, UpdatedAt: rec.UpdatedAt})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Put stores one value under the next revision, encrypting it with a fresh nonce. The
// write is a compare-and-set: expectedRev 0 means "no value is stored yet", any other
// value must match the stored revision exactly.
func (v *Vault) Put(_ context.Context, appID, name, kind, value string, expectedRev uint64) (model.VaultEntry, error) {
	if strings.TrimSpace(appID) == "" || strings.TrimSpace(name) == "" {
		return model.VaultEntry{}, fmt.Errorf("%w: app and name are required", ErrInvalid)
	}
	if kind != model.VaultKindCredential && kind != model.VaultKindSetting {
		return model.VaultEntry{}, fmt.Errorf("%w: unknown vault kind %q", ErrInvalid, kind)
	}
	if value == "" {
		return model.VaultEntry{}, fmt.Errorf("%w: value is required (revoke the entry to remove it)", ErrInvalid)
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	if v.sealed != nil {
		return model.VaultEntry{}, v.sealed
	}

	idx, actual := v.find(appID, name)
	if actual != expectedRev {
		return model.VaultEntry{}, &model.VaultConflictError{App: appID, Name: name, Expected: expectedRev, Actual: actual}
	}

	updatedAt := time.Now().UTC()
	sealedCT, nonce, err := v.encrypt(appID, name, kind, value)
	if err != nil {
		return model.VaultEntry{}, err
	}
	rec := vaultRecord{
		App:        appID,
		Name:       name,
		Kind:       kind,
		Nonce:      nonce,
		Ciphertext: sealedCT,
		Rev:        actual + 1,
		UpdatedAt:  updatedAt,
	}

	next := v.snapshot()
	if idx >= 0 {
		next[idx] = rec
	} else {
		next = append(next, rec)
	}
	if err := v.commit(next); err != nil {
		return model.VaultEntry{}, err
	}
	v.file.Entries = next
	return model.VaultEntry{App: appID, Name: name, Kind: kind, Rev: rec.Rev, UpdatedAt: updatedAt}, nil
}

// Remove revokes one stored value: the ciphertext leaves the file under the next
// revision. The caller must name the revision it saw, so revoking one value can never
// silently revoke a value someone else already replaced.
func (v *Vault) Remove(_ context.Context, appID, name string, expectedRev uint64) (model.VaultEntry, error) {
	if strings.TrimSpace(appID) == "" || strings.TrimSpace(name) == "" {
		return model.VaultEntry{}, fmt.Errorf("%w: app and name are required", ErrInvalid)
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	if v.sealed != nil {
		return model.VaultEntry{}, v.sealed
	}

	idx, actual := v.find(appID, name)
	if idx < 0 {
		return model.VaultEntry{}, fmt.Errorf("%w: %s/%s has no stored value", model.ErrVaultUnknown, appID, name)
	}
	if actual != expectedRev {
		return model.VaultEntry{}, &model.VaultConflictError{App: appID, Name: name, Expected: expectedRev, Actual: actual}
	}

	kind := v.file.Entries[idx].Kind
	next := v.snapshot()
	next = append(next[:idx], next[idx+1:]...)
	if err := v.commit(next); err != nil {
		return model.VaultEntry{}, err
	}
	v.file.Entries = next
	return model.VaultEntry{App: appID, Name: name, Kind: kind, Rev: actual + 1, UpdatedAt: time.Now().UTC()}, nil
}

// Value returns one stored value. The management reveal and an App's own credential
// read both use it; the difference between them is the authorization in front of the
// call, not the vault. An authentication failure seals the vault instead of returning
// partial plaintext.
func (v *Vault) Value(_ context.Context, appID, name string) (string, error) {
	if strings.TrimSpace(appID) == "" || strings.TrimSpace(name) == "" {
		return "", fmt.Errorf("%w: app and name are required", ErrInvalid)
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	if v.sealed != nil {
		return "", v.sealed
	}
	idx, _ := v.find(appID, name)
	if idx < 0 {
		return "", fmt.Errorf("%w: %s/%s has no stored value", model.ErrVaultUnknown, appID, name)
	}
	return v.decryptLocked(v.file.Entries[idx])
}

// ResolveSpawnValues decrypts exactly the declared names a plugin process asked for.
// It reports the refs with no stored value instead of inventing one, so the caller
// applies its own manifest defaults and its own required-by-declaration error.
func (v *Vault) ResolveSpawnValues(_ context.Context, refs []model.VaultRef) (map[string]string, []model.VaultRef, error) {
	values := make(map[string]string, len(refs))
	absent := make([]model.VaultRef, 0, len(refs))
	envs := make(map[string]bool, len(refs))
	for _, ref := range refs {
		if strings.TrimSpace(ref.Env) == "" {
			return nil, nil, fmt.Errorf("%w: declared env name is empty for %s/%s", ErrInvalid, ref.App, ref.Name)
		}
		if envs[ref.Env] {
			return nil, nil, fmt.Errorf("%w: env %q is declared twice", ErrInvalid, ref.Env)
		}
		envs[ref.Env] = true
	}

	v.mu.Lock()
	defer v.mu.Unlock()
	if v.sealed != nil {
		return nil, nil, v.sealed
	}
	for _, ref := range refs {
		idx, _ := v.find(ref.App, ref.Name)
		if idx < 0 {
			absent = append(absent, ref)
			continue
		}
		value, err := v.decryptLocked(v.file.Entries[idx])
		if err != nil {
			return nil, nil, err
		}
		values[ref.Env] = value
	}
	return values, absent, nil
}

// find returns the index and revision of one record. RevisionAbsent (0) means the
// record does not exist.
func (v *Vault) find(appID, name string) (int, uint64) {
	for i := range v.file.Entries {
		if v.file.Entries[i].App == appID && v.file.Entries[i].Name == name {
			return i, v.file.Entries[i].Rev
		}
	}
	return -1, model.VaultRevisionAbsent
}

func (v *Vault) snapshot() []vaultRecord {
	out := make([]vaultRecord, len(v.file.Entries))
	copy(out, v.file.Entries)
	return out
}

// commit writes one complete envelope through the shared atomic commit sequence. The
// in-memory state is only replaced after the file is in place, so a failed write
// leaves the vault describing exactly what is on disk.
func (v *Vault) commit(entries []vaultRecord) error {
	file := vaultFile{
		Version: v.file.Version,
		KDF:     v.file.KDF,
		AEAD:    v.file.AEAD,
		Entries: entries,
	}
	if file.Version == 0 {
		file.Version, file.KDF, file.AEAD = vaultEnvelopeV1, vaultKDFName, vaultAEADName
	}
	raw, err := json.Marshal(file)
	if err != nil {
		return fmt.Errorf("encode vault: %w", err)
	}
	installed, err := commitFile(v.dir, vaultDataName, raw, vaultFilePerm)
	if err != nil {
		if !installed {
			return fmt.Errorf("commit vault: %w", err)
		}
		// The new content is visible but its durability was not confirmed. The vault
		// keeps the previous in-memory view and reports the unknown outcome; it never
		// immediately rewrites over a commit whose fate it does not know.
		return fmt.Errorf("commit vault: new content installed but durability unconfirmed: %w", err)
	}
	return nil
}

// commitFile installs one file in dir through temp -> write -> fsync -> rename ->
// parent-dir fsync. It has the same signature and stage order as the App-state
// engine's shared helper (internal/storage CommitFile, FAC-56): when that package
// lands, this function body becomes a call to it and every vault writer inherits the
// single persistence implementation. No .bak is written and no stage is retried; a
// failure reports whether the new content became visible so a caller can treat it as
// unknown instead of overwriting blindly.
func commitFile(dir, name string, data []byte, perm os.FileMode) (bool, error) {
	if name == "" || strings.ContainsAny(name, `/\`) || name == "." || name == ".." {
		return false, fmt.Errorf("invalid file name %q", name)
	}
	tmp, err := os.CreateTemp(dir, name+".tmp-*")
	if err != nil {
		return false, err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(perm); err != nil {
		cleanup()
		return false, err
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return false, err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return false, err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return false, err
	}
	if err := os.Rename(tmpName, filepath.Join(dir, name)); err != nil {
		_ = os.Remove(tmpName)
		return false, err
	}
	if err := syncDir(dir); err != nil {
		return true, err
	}
	return true, nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	return d.Sync()
}

// restrictPath enforces the permission the vault expects. A file that is readable by
// another account was exposed for as long as it stayed that way, so it is tightened
// now and the vault is sealed if that is impossible.
func restrictPath(path string, want os.FileMode) error {
	info, err := os.Stat(path)
	if err != nil {
		return sealedf("stat %s: %v", path, err)
	}
	if info.Mode().Perm()&^want == 0 {
		return nil
	}
	if err := os.Chmod(path, want); err != nil {
		return sealedf("%s is %#o and cannot be tightened to %#o: %v", path, info.Mode().Perm(), want, err)
	}
	return nil
}

// deriveKey returns the per-App data key. AAD and key derivation both bind the App,
// so a record moved to another App, another name or another kind fails
// authentication instead of decrypting under the wrong identity.
func (v *Vault) deriveKey(appID string) ([]byte, error) {
	key, err := hkdf.Key(sha256.New, v.key, nil, "amg/vault/v"+strconv.Itoa(vaultEnvelopeV1)+"/app/"+appID, 32)
	if err != nil {
		return nil, fmt.Errorf("derive vault key: %w", err)
	}
	return key, nil
}

func vaultAAD(appID, name, kind string) []byte {
	aad := make([]byte, 0, 32+len(appID)+len(name)+len(kind))
	aad = append(aad, "amg/vault/v"...)
	aad = strconv.AppendInt(aad, vaultEnvelopeV1, 10)
	aad = append(aad, 0)
	aad = append(aad, appID...)
	aad = append(aad, 0)
	aad = append(aad, name...)
	aad = append(aad, 0)
	aad = append(aad, kind...)
	return aad
}

func (v *Vault) encrypt(appID, name, kind, value string) ([]byte, []byte, error) {
	key, err := v.deriveKey(appID)
	if err != nil {
		return nil, nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, nil, fmt.Errorf("vault cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, nil, fmt.Errorf("vault aead: %w", err)
	}
	nonce := make([]byte, vaultNonceLen)
	if _, err := io.ReadFull(rand.Reader, nonce); err != nil {
		return nil, nil, fmt.Errorf("vault nonce: %w", err)
	}
	return gcm.Seal(nil, nonce, []byte(value), vaultAAD(appID, name, kind)), nonce, nil
}

// decryptLocked authenticates and decrypts one record. Any failure seals the whole
// vault: a store with one record that does not authenticate is not a store whose
// other records may still be served.
func (v *Vault) decryptLocked(rec vaultRecord) (string, error) {
	key, err := v.deriveKey(rec.App)
	if err != nil {
		return "", err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", fmt.Errorf("vault cipher: %w", err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return "", fmt.Errorf("vault aead: %w", err)
	}
	plain, err := gcm.Open(nil, rec.Nonce, rec.Ciphertext, vaultAAD(rec.App, rec.Name, rec.Kind))
	if err != nil {
		sealed := sealedCorruptf("vault entry %s/%s failed authentication (wrong key, moved record or tampered data)", rec.App, rec.Name)
		v.sealed = sealed
		return "", sealed
	}
	return string(plain), nil
}

// sealedf marks an operational failure that leaves the vault unusable but not
// corrupt: a missing key or a permission that cannot be tightened.
func sealedf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", model.ErrVaultSealed, fmt.Sprintf(format, args...))
}

// sealedCorruptf marks unreadable or unauthenticated data. It is also a sealed vault:
// the difference only matters to the operator reading the message.
func sealedCorruptf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", model.ErrVaultCorrupt, fmt.Sprintf(format, args...))
}
