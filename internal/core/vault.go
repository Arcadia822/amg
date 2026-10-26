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
	"github.com/arcadia/amg/internal/storage"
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
	Nonce      []byte    `json:"nonce,omitempty"`
	Ciphertext []byte    `json:"ciphertext,omitempty"`
	Rev        uint64    `json:"rev"`
	UpdatedAt  time.Time `json:"updated_at"`
	// Deleted marks a tombstone: the value is revoked but the record stays so its
	// revision keeps advancing. A recreated value continues above the tombstone
	// revision, so a stale compare-and-set holding an older revision can never
	// operate on the later value (ABA). A tombstone is never served as a value.
	Deleted bool `json:"deleted,omitempty"`
}

// vaultState is the vault's whole lifecycle state machine. Every operation checks
// it before touching key material or records:
//
//	ready   — the key and every stored record authenticated at open; operations run
//	sealed  — key or data cannot be trusted; the recorded cause is what every
//	          operation returns
//	unknown — the last commit is installed on disk but its durability is not
//	          confirmed; the in-memory view is no longer the authority
//	closed  — the owner closed the capability; terminal for this process
//
// ready -> sealed and ready -> unknown each happen at most once, and both are
// terminal until a restart reloads the installed file. Any state -> closed is
// terminal and releases the key. No transition ever returns to ready inside a
// process: recovery is always a restart, never an in-place repair.
type vaultState int

const (
	vaultReady vaultState = iota
	vaultSealed
	vaultUnknown
	vaultClosed
)

// String renders the state for diagnostics. It never carries a value.
func (s vaultState) String() string {
	switch s {
	case vaultReady:
		return "ready"
	case vaultSealed:
		return "sealed"
	case vaultUnknown:
		return "unknown"
	case vaultClosed:
		return "closed"
	default:
		return "invalid"
	}
}

// Vault is the encrypted credential and setting store for every App of one gateway.
// All operations serialize on mu; the on-disk commit is atomic, so a crash leaves
// either the previous file or the new one. Single-writer exclusivity across
// processes comes from the App-state engine's data directory lock (FAC-56): the vault
// lives under the same data directory and does not take a second lock of its own. A
// writer that somehow bypassed that lock loses an update to the atomic rename instead
// of corrupting the file.
//
// A vault that cannot authenticate its key or its file is sealed, and a vault whose
// last commit has an unconfirmed on-disk outcome enters the unknown state; in both
// states every read and write returns the recorded cause. There is no plaintext
// fallback, no empty rebuild and no .bak rescue path, because any of those would hide
// exactly the failure an operator has to see.
type Vault struct {
	mu       sync.Mutex
	dir      string
	dataPath string
	keyPath  string
	key      []byte
	file     vaultFile
	state    vaultState
	// cause is the recorded reason for a non-ready state; every operation returns
	// it unchanged so the operator sees the failure that actually happened.
	cause error
	// sealHook, when set, runs exactly once after the vault leaves ready. It runs
	// without mu held: the listener (the plugin registry) stops child processes,
	// and a stop must never wait on the vault lock.
	sealHook func()
	// sealPending marks a transition out of ready whose hook has not run yet; an
	// ordinary operation never consumes the hook on its own.
	sealPending bool
	// commitFn is the shared persistence implementation. Tests replace it to
	// produce a commit whose on-disk outcome is unknown; production always uses
	// storage.CommitFile, the one atomic commit both the vault and the App-state
	// engine are written through.
	commitFn func(dir, name string, data []byte, perm os.FileMode) (bool, error)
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
		v.sealLocked(vaultSealed, sealedf("sync data dir after creating the vault dir: %v", err))
		return v, nil
	}
	if err := restrictPath(v.dir, vaultDirPerm); err != nil {
		v.sealLocked(vaultSealed, err)
		return v, nil
	}
	if err := v.load(); err != nil {
		v.sealLocked(vaultSealed, err)
	}
	return v, nil
}

// checkLocked reports the recorded cause unless the vault is ready. Caller holds mu.
func (v *Vault) checkLocked() error {
	if v.state == vaultReady {
		return nil
	}
	return v.cause
}

// sealLocked records a trust failure. It fires only on the single transition out of
// ready: a later failure never replaces the cause of the first, so the operator sees
// the original one. It only marks the transition pending; finish (or Close) consumes
// the pending hook while releasing the lock, so a listener never runs under the vault
// lock and is never invoked by an ordinary operation. Caller holds mu.
func (v *Vault) sealLocked(state vaultState, cause error) {
	if v.state != vaultReady {
		return
	}
	v.state = state
	v.cause = cause
	v.sealPending = true
	clear(v.key)
	v.key = nil
}

// finish releases the vault lock and runs the pending seal hook outside it. It is a
// no-op for a call that did not leave the ready state, so an ordinary read or write
// never stops a plugin process. Call it with mu held.
func (v *Vault) finish() {
	if !v.sealPending {
		v.mu.Unlock()
		return
	}
	v.sealPending = false
	hook := v.sealHook
	v.sealHook = nil
	v.mu.Unlock()
	if hook != nil {
		hook()
	}
}

// OnSeal registers the listener that runs once when the vault leaves the ready
// state. The plugin registry uses it to stop every process whose environment was
// resolved from a store that can no longer be trusted. Registering on a vault that
// is already non-ready runs the hook immediately: the listener must learn about a
// sealed store before anything spawns from it.
func (v *Vault) OnSeal(hook func()) {
	v.mu.Lock()
	if v.state == vaultReady {
		v.sealHook = hook
		v.mu.Unlock()
		return
	}
	v.sealPending = false
	v.sealHook = nil
	v.mu.Unlock()
	hook()
}

// Close seals the capability for the rest of the process and releases the key
// material. It is idempotent and terminal: Core closes the vault at shutdown, and a
// deferred Close on a failed startup path may call it again without changing the
// recorded cause.
func (v *Vault) Close() error {
	v.mu.Lock()
	if v.state == vaultClosed {
		v.mu.Unlock()
		return nil
	}
	if v.state == vaultReady {
		v.cause = fmt.Errorf("%w: closed by its owner at shutdown", model.ErrVaultClosed)
	}
	v.state = vaultClosed
	v.sealPending = true
	clear(v.key)
	v.key = nil
	hook := v.sealHook
	v.sealHook = nil
	v.mu.Unlock()
	if hook != nil {
		hook()
	}
	return nil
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

// Status reports why the vault is not ready (sealed, unknown or closed), or nil
// while it is usable. The message is safe to show: it names files and revisions,
// never a value.
func (v *Vault) Status() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.checkLocked()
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
	// Every stored ciphertext is authenticated here, before any of it is accepted
	// into memory. Deferring this to the first Value would let list and put serve a
	// file that is only half trusted: one record could be replaced or deleted before
	// its corruption was ever noticed, and a different record would be handed out in
	// plaintext while a bad one waited to be read. A wrong-but-well-formed key, or a
	// single tampered record, refuses the whole file once, before anything is served.
	for _, rec := range file.Entries {
		if rec.Deleted {
			continue
		}
		if _, err := v.openRecord(rec); err != nil {
			return sealedCorruptf("vault entry %s/%s failed authentication at open (wrong key, moved record or tampered data)", rec.App, rec.Name)
		}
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
		switch {
		case rec.Deleted:
			// A tombstone is a revoked value: it keeps the revision but holds no
			// ciphertext, and a record that carries both is inconsistent.
			if len(rec.Nonce) != 0 || len(rec.Ciphertext) != 0 {
				return sealedCorruptf("vault entry %s/%s is a tombstone but carries ciphertext", rec.App, rec.Name)
			}
			if rec.Rev == 0 {
				return sealedCorruptf("vault entry %s/%s is a tombstone without a revision", rec.App, rec.Name)
			}
		case len(rec.Nonce) != vaultNonceLen || len(rec.Ciphertext) == 0 || rec.Rev == 0:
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
// A revoked name is listed with Deleted set and its tombstone revision, so the
// management surface can publish the revision a re-save must be compare-and-set
// against; it is still not a stored value anywhere: Value and spawn resolution
// refuse a tombstone exactly like an absent name.
func (v *Vault) Entries(_ context.Context, appID string) ([]model.VaultEntry, error) {
	if strings.TrimSpace(appID) == "" {
		return nil, fmt.Errorf("%w: app is required", ErrInvalid)
	}
	v.mu.Lock()
	defer v.finish()
	if err := v.checkLocked(); err != nil {
		return nil, err
	}
	out := make([]model.VaultEntry, 0, len(v.file.Entries))
	for _, rec := range v.file.Entries {
		if rec.App != appID {
			continue
		}
		out = append(out, model.VaultEntry{App: rec.App, Name: rec.Name, Kind: rec.Kind, Rev: rec.Rev, UpdatedAt: rec.UpdatedAt, Deleted: rec.Deleted})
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
	defer v.finish()
	if err := v.checkLocked(); err != nil {
		return model.VaultEntry{}, err
	}

	idx, actual := v.find(appID, name)
	if actual != expectedRev {
		return model.VaultEntry{}, &model.VaultConflictError{App: appID, Name: name, Expected: expectedRev, Actual: actual}
	}
	// A live record keeps its stored kind: re-declaring the same name as another
	// kind (a credential becoming a setting, or the reverse) is refused explicitly
	// instead of silently re-encrypting the value under the other identity. After a
	// revoke the tombstone is free to be recreated under the declared kind.
	if idx >= 0 && !v.file.Entries[idx].Deleted && v.file.Entries[idx].Kind != kind {
		return model.VaultEntry{}, fmt.Errorf("%w: %s/%s is stored as %s but declared as %s; revoke the stored record before storing it under another kind", ErrInvalid, appID, name, v.file.Entries[idx].Kind, kind)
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
	defer v.finish()
	if err := v.checkLocked(); err != nil {
		return model.VaultEntry{}, err
	}

	idx, actual := v.find(appID, name)
	if idx < 0 {
		return model.VaultEntry{}, fmt.Errorf("%w: %s/%s has no stored value", model.ErrVaultUnknown, appID, name)
	}
	// A stale caller learns the record moved before it learns the value is gone: the
	// tombstone's revision is the compare-and-set boundary, exactly like a live one.
	if actual != expectedRev {
		return model.VaultEntry{}, &model.VaultConflictError{App: appID, Name: name, Expected: expectedRev, Actual: actual}
	}
	if v.file.Entries[idx].Deleted {
		return model.VaultEntry{}, fmt.Errorf("%w: %s/%s has no stored value", model.ErrVaultUnknown, appID, name)
	}

	kind := v.file.Entries[idx].Kind
	updatedAt := time.Now().UTC()
	// The record stays as a tombstone under the next revision. Dropping it would
	// restart a recreated value at revision 1, and a stale client holding the old
	// revision would then operate on the new value (ABA). The tombstone keeps the
	// revision monotonic and is never served as a value.
	tombstone := vaultRecord{App: appID, Name: name, Kind: kind, Rev: actual + 1, UpdatedAt: updatedAt, Deleted: true}
	next := v.snapshot()
	next[idx] = tombstone
	if err := v.commit(next); err != nil {
		return model.VaultEntry{}, err
	}
	v.file.Entries = next
	return model.VaultEntry{App: appID, Name: name, Kind: kind, Rev: tombstone.Rev, UpdatedAt: updatedAt}, nil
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
	defer v.finish()
	if err := v.checkLocked(); err != nil {
		return "", err
	}
	idx, _ := v.find(appID, name)
	if idx < 0 || v.file.Entries[idx].Deleted {
		return "", fmt.Errorf("%w: %s/%s has no stored value", model.ErrVaultUnknown, appID, name)
	}
	value, err := v.openRecord(v.file.Entries[idx])
	if err != nil {
		cause := sealedCorruptf("vault entry %s/%s failed authentication (wrong key, moved record or tampered data)", appID, name)
		v.sealLocked(vaultSealed, cause)
		return "", cause
	}
	return value, nil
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
	defer v.finish()
	if err := v.checkLocked(); err != nil {
		return nil, nil, err
	}
	for _, ref := range refs {
		idx, _ := v.find(ref.App, ref.Name)
		if idx < 0 || v.file.Entries[idx].Deleted {
			absent = append(absent, ref)
			continue
		}
		value, err := v.openRecord(v.file.Entries[idx])
		if err != nil {
			cause := sealedCorruptf("vault entry %s/%s failed authentication (wrong key, moved record or tampered data)", ref.App, ref.Name)
			v.sealLocked(vaultSealed, cause)
			return nil, nil, cause
		}
		values[ref.Env] = value
	}
	return values, absent, nil
}

// find returns the index and revision of one record. RevisionAbsent (0) means the
// record does not exist. A tombstone is found too, so its revision keeps gating a
// compare-and-set; callers that serve values check Deleted themselves.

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

// commit writes one complete envelope through the shared atomic commit sequence
// (internal/storage.CommitFile — the same implementation the App-state engine writes
// through). The in-memory state is only replaced after the file is in place, so a
// failed write leaves the vault describing exactly what is on disk.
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
	commitFn := v.commitFn
	if commitFn == nil {
		commitFn = storage.CommitFile
	}
	installed, err := commitFn(v.dir, vaultDataName, raw, vaultFilePerm)
	if err == nil {
		return nil
	}
	if !installed {
		// The old file is untouched and the in-memory view still describes it: an
		// ordinary failure the caller may retry, never a seal.
		return fmt.Errorf("commit vault: %w", err)
	}
	// The new file is visible on disk but its durability was not confirmed. The
	// in-memory view is no longer the authority, so the vault enters the unknown
	// state: no read and no write may serve or overwrite a snapshot whose fate is
	// unknown, and the seal listener stops any process still holding the previous
	// values. Recovery is a restart, which reloads the installed file.
	cause := fmt.Errorf("%w: new vault content is installed on disk but its durability could not be confirmed (%v); restart the gateway to reload the installed file", model.ErrVaultOutcomeUnknown, err)
	v.sealLocked(vaultUnknown, cause)
	return cause
}

// syncDir flushes a directory entry through the directory's own descriptor, so the
// mkdir that created the vault directory is durable once this returns.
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

// openRecord authenticates and decrypts one record. It never touches the vault
// state: the caller decides whether a failure is a seal (an operation over a live
// vault) or an open-time refusal (load authenticates the whole file before it
// accepts any of it).
func (v *Vault) openRecord(rec vaultRecord) (string, error) {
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
		return "", fmt.Errorf("vault entry %s/%s failed authentication: %w", rec.App, rec.Name, err)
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
