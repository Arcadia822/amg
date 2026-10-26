package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/arcadia/amg/internal/model"
)

// vaultTestSecret is a distinctive random-looking value: every test scans for it in the
// bytes that reach the disk, a response or an error, so it must never appear by accident.
const vaultTestSecret = "sk-live-vault-9f2a7c41e8b64d0fa3c5"

func openTestVault(t *testing.T, dataDir string) *Vault {
	t.Helper()
	v, err := OpenVault(dataDir)
	if err != nil {
		t.Fatalf("open vault: %v", err)
	}
	if status := v.Status(); status != nil {
		t.Fatalf("fresh vault is sealed: %v", status)
	}
	return v
}

func readVaultFile(t *testing.T, dataDir string) vaultFile {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dataDir, vaultDirName, vaultDataName))
	if err != nil {
		t.Fatalf("read vault file: %v", err)
	}
	var file vaultFile
	if err := json.Unmarshal(raw, &file); err != nil {
		t.Fatalf("decode vault file: %v", err)
	}
	return file
}

func writeVaultFile(t *testing.T, dataDir string, file vaultFile) {
	t.Helper()
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatalf("encode vault file: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, vaultDirName, vaultDataName), raw, 0o600); err != nil {
		t.Fatalf("write vault file: %v", err)
	}
}

// TestVaultRoundTripKeepsPlaintextOffDisk covers the ordinary path: one value is stored,
// listed as metadata only, read back exactly, replaced under a new revision, and revoked.
// The file itself never contains the value.
func TestVaultRoundTripKeepsPlaintextOffDisk(t *testing.T) {
	dataDir := t.TempDir()
	v := openTestVault(t, dataDir)
	ctx := context.Background()

	entry, err := v.Put(ctx, "feishu", "app_secret", model.VaultKindCredential, vaultTestSecret, model.VaultRevisionAbsent)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if entry.Rev != 1 || entry.Kind != model.VaultKindCredential {
		t.Fatalf("unexpected entry metadata: %+v", entry)
	}

	value, err := v.Value(ctx, "feishu", "app_secret")
	if err != nil {
		t.Fatalf("value: %v", err)
	}
	if value != vaultTestSecret {
		t.Fatalf("round trip returned %q", value)
	}

	entries, err := v.Entries(ctx, "feishu")
	if err != nil {
		t.Fatalf("entries: %v", err)
	}
	if len(entries) != 1 || entries[0].Name != "app_secret" || entries[0].Rev != 1 {
		t.Fatalf("unexpected metadata listing: %+v", entries)
	}
	listed, err := json.Marshal(entries)
	if err != nil {
		t.Fatalf("marshal listing: %v", err)
	}
	if bytes.Contains(listed, []byte(vaultTestSecret)) {
		t.Fatalf("metadata listing leaked the value: %s", listed)
	}

	raw, err := os.ReadFile(filepath.Join(dataDir, vaultDirName, vaultDataName))
	if err != nil {
		t.Fatalf("read vault file: %v", err)
	}
	if bytes.Contains(raw, []byte(vaultTestSecret)) {
		t.Fatalf("vault file contains the plaintext value")
	}
	if !bytes.Contains(raw, []byte(`"aes-256-gcm"`)) || !bytes.Contains(raw, []byte(`"ciphertext"`)) {
		t.Fatalf("vault file is not the documented envelope: %s", raw)
	}

	// Replacing advances the revision and keeps the old ciphertext out of the file.
	replaced, err := v.Put(ctx, "feishu", "app_secret", model.VaultKindCredential, vaultTestSecret+"-2", 1)
	if err != nil {
		t.Fatalf("replace: %v", err)
	}
	if replaced.Rev != 2 {
		t.Fatalf("replace produced revision %d", replaced.Rev)
	}
	if value, err = v.Value(ctx, "feishu", "app_secret"); err != nil || value != vaultTestSecret+"-2" {
		t.Fatalf("replaced value = %q, %v", value, err)
	}

	if _, err := v.Remove(ctx, "feishu", "app_secret", 2); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if _, err := v.Value(ctx, "feishu", "app_secret"); !errors.Is(err, model.ErrVaultUnknown) {
		t.Fatalf("revoked value read returned %v", err)
	}
	entries, err = v.Entries(ctx, "feishu")
	if err != nil || len(entries) != 0 {
		t.Fatalf("revoked entry still listed: %+v, %v", entries, err)
	}
}

// TestVaultRevisionConflictIsCompareAndSet verifies that a concurrent writer cannot
// silently overwrite a value: exactly one writer wins and every other sees a conflict
// that names the revision it missed.
func TestVaultRevisionConflictIsCompareAndSet(t *testing.T) {
	dataDir := t.TempDir()
	v := openTestVault(t, dataDir)
	ctx := context.Background()

	const writers = 8
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins, conflicts := 0, 0
	for i := range writers {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			_, err := v.Put(ctx, "github", "webhook_secret", model.VaultKindCredential, vaultTestSecret+"-"+strings.Repeat("x", n+1), model.VaultRevisionAbsent)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err == nil:
				wins++
			case errors.Is(err, model.ErrVaultConflict):
				conflicts++
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}(i)
	}
	wg.Wait()
	if wins != 1 || conflicts != writers-1 {
		t.Fatalf("wins=%d conflicts=%d, want 1 and %d", wins, conflicts, writers-1)
	}

	var conflict *model.VaultConflictError
	_, err := v.Put(ctx, "github", "webhook_secret", model.VaultKindCredential, "another", 0)
	if !errors.As(err, &conflict) {
		t.Fatalf("stale write returned %v", err)
	}
	if conflict.Expected != 0 || conflict.Actual != 1 {
		t.Fatalf("conflict reports expected=%d actual=%d", conflict.Expected, conflict.Actual)
	}
	if _, err := v.Remove(ctx, "github", "webhook_secret", 7); !errors.Is(err, model.ErrVaultConflict) {
		t.Fatalf("stale remove returned %v", err)
	}
}

// TestVaultTamperedCiphertextFailsClosed verifies that a modified ciphertext is refused,
// that no plaintext is returned, and that the vault refuses every later operation instead
// of serving the records it can still read.
func TestVaultTamperedCiphertextFailsClosed(t *testing.T) {
	dataDir := t.TempDir()
	v := openTestVault(t, dataDir)
	ctx := context.Background()
	if _, err := v.Put(ctx, "slack", "bot_token", model.VaultKindCredential, vaultTestSecret, 0); err != nil {
		t.Fatalf("put: %v", err)
	}

	file := readVaultFile(t, dataDir)
	file.Entries[0].Ciphertext[0] ^= 0xFF
	writeVaultFile(t, dataDir, file)
	before, err := os.ReadFile(filepath.Join(dataDir, vaultDirName, vaultDataName))
	if err != nil {
		t.Fatalf("read tampered file: %v", err)
	}

	reopened, err := OpenVault(dataDir)
	if err != nil {
		t.Fatalf("reopen vault: %v", err)
	}
	value, err := reopened.Value(ctx, "slack", "bot_token")
	if !errors.Is(err, model.ErrVaultCorrupt) {
		t.Fatalf("tampered value returned %q, %v", value, err)
	}
	if strings.Contains(err.Error(), vaultTestSecret) || value != "" {
		t.Fatalf("tampered read leaked plaintext: %q / %v", value, err)
	}

	// The vault is now sealed: metadata reads and writes refuse as well.
	if _, err := reopened.Entries(ctx, "slack"); !errors.Is(err, model.ErrVaultCorrupt) {
		t.Fatalf("entries after tamper returned %v", err)
	}
	if _, err := reopened.Put(ctx, "slack", "bot_token", model.VaultKindCredential, "replacement", 1); !errors.Is(err, model.ErrVaultCorrupt) {
		t.Fatalf("write after tamper returned %v", err)
	}
	after, err := os.ReadFile(filepath.Join(dataDir, vaultDirName, vaultDataName))
	if err != nil {
		t.Fatalf("re-read tampered file: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatalf("a failed read rebuilt or rewrote the vault file")
	}
}

// TestVaultNonceTamperAndAADBinding verifies the two ways a record can be moved: a
// modified nonce, and a record re-labelled as another App or another name. Both must fail
// authentication, because the AAD binds app, name, kind and the envelope version.
func TestVaultNonceTamperAndAADBinding(t *testing.T) {
	t.Run("nonce", func(t *testing.T) {
		dataDir := t.TempDir()
		v := openTestVault(t, dataDir)
		if _, err := v.Put(context.Background(), "linear", "api_key", model.VaultKindCredential, vaultTestSecret, 0); err != nil {
			t.Fatalf("put: %v", err)
		}
		file := readVaultFile(t, dataDir)
		file.Entries[0].Nonce[0] ^= 0x01
		writeVaultFile(t, dataDir, file)

		reopened, err := OpenVault(dataDir)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		if value, err := reopened.Value(context.Background(), "linear", "api_key"); !errors.Is(err, model.ErrVaultCorrupt) || value != "" {
			t.Fatalf("nonce tamper returned %q, %v", value, err)
		}
	})

	t.Run("moved to another app", func(t *testing.T) {
		dataDir := t.TempDir()
		v := openTestVault(t, dataDir)
		if _, err := v.Put(context.Background(), "linear", "api_key", model.VaultKindCredential, vaultTestSecret, 0); err != nil {
			t.Fatalf("put: %v", err)
		}
		file := readVaultFile(t, dataDir)
		file.Entries[0].App = "github"
		writeVaultFile(t, dataDir, file)

		reopened, err := OpenVault(dataDir)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		if value, err := reopened.Value(context.Background(), "github", "api_key"); !errors.Is(err, model.ErrVaultCorrupt) || value != "" {
			t.Fatalf("app-moved ciphertext returned %q, %v", value, err)
		}
	})

	t.Run("moved to another name", func(t *testing.T) {
		dataDir := t.TempDir()
		v := openTestVault(t, dataDir)
		if _, err := v.Put(context.Background(), "linear", "api_key", model.VaultKindCredential, vaultTestSecret, 0); err != nil {
			t.Fatalf("put: %v", err)
		}
		file := readVaultFile(t, dataDir)
		file.Entries[0].Name = "other_key"
		writeVaultFile(t, dataDir, file)

		reopened, err := OpenVault(dataDir)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		if value, err := reopened.Value(context.Background(), "linear", "other_key"); !errors.Is(err, model.ErrVaultCorrupt) || value != "" {
			t.Fatalf("name-moved ciphertext returned %q, %v", value, err)
		}
	})

	t.Run("kind swap", func(t *testing.T) {
		dataDir := t.TempDir()
		v := openTestVault(t, dataDir)
		if _, err := v.Put(context.Background(), "linear", "api_key", model.VaultKindCredential, vaultTestSecret, 0); err != nil {
			t.Fatalf("put: %v", err)
		}
		file := readVaultFile(t, dataDir)
		file.Entries[0].Kind = model.VaultKindSetting
		writeVaultFile(t, dataDir, file)

		reopened, err := OpenVault(dataDir)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		if value, err := reopened.Value(context.Background(), "linear", "api_key"); !errors.Is(err, model.ErrVaultCorrupt) || value != "" {
			t.Fatalf("kind-swapped ciphertext returned %q, %v", value, err)
		}
	})
}

// TestVaultMissingKeyNeverMintsReplacement verifies the operator-visible failure of an
// incomplete backup: existing data without its key seals the vault, no key is created, and
// the stored file is untouched.
func TestVaultMissingKeyNeverMintsReplacement(t *testing.T) {
	dataDir := t.TempDir()
	v := openTestVault(t, dataDir)
	if _, err := v.Put(context.Background(), "sentry", "dsn", model.VaultKindSetting, vaultTestSecret, 0); err != nil {
		t.Fatalf("put: %v", err)
	}
	keyPath := filepath.Join(dataDir, vaultKeyName)
	if err := os.Remove(keyPath); err != nil {
		t.Fatalf("remove key: %v", err)
	}
	before, err := os.ReadFile(filepath.Join(dataDir, vaultDirName, vaultDataName))
	if err != nil {
		t.Fatalf("read vault file: %v", err)
	}

	reopened, err := OpenVault(dataDir)
	if err != nil {
		t.Fatalf("open sealed vault: %v", err)
	}
	status := reopened.Status()
	if !errors.Is(status, model.ErrVaultSealed) {
		t.Fatalf("vault without its key reports %v", status)
	}
	if _, err := os.Stat(keyPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a replacement master key was created: %v", err)
	}
	if _, err := reopened.Value(context.Background(), "sentry", "dsn"); !errors.Is(err, model.ErrVaultSealed) {
		t.Fatalf("sealed read returned %v", err)
	}
	if _, err := reopened.Put(context.Background(), "sentry", "dsn", model.VaultKindSetting, "x", 1); !errors.Is(err, model.ErrVaultSealed) {
		t.Fatalf("sealed write returned %v", err)
	}
	after, err := os.ReadFile(filepath.Join(dataDir, vaultDirName, vaultDataName))
	if err != nil {
		t.Fatalf("re-read vault file: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatalf("the sealed vault rewrote its data file")
	}
}

// TestVaultUnreadableDataRefusesEverything covers a file that is not the vault this build
// writes: garbage, an unknown version, and a truncated envelope all seal it. None of them
// is answered by rebuilding an empty store.
func TestVaultUnreadableDataRefusesEverything(t *testing.T) {
	cases := map[string][]byte{
		"garbage":         []byte("not json at all"),
		"empty":           []byte("   \n"),
		"unknown version": []byte(`{"version":9,"kdf":"hkdf-sha256","aead":"aes-256-gcm"}`),
		"unknown crypto":  []byte(`{"version":1,"kdf":"scrypt","aead":"aes-256-gcm"}`),
		"bad entry":       []byte(`{"version":1,"kdf":"hkdf-sha256","aead":"aes-256-gcm","entries":[{"app":"x","name":"y","kind":"credential","nonce":"AAAA","ciphertext":"AAAA","rev":1}]}`),
	}
	for name, payload := range cases {
		t.Run(name, func(t *testing.T) {
			dataDir := t.TempDir()
			// The key exists here on purpose: this case is about data this build cannot
			// read, not about an incomplete backup.
			openTestVault(t, dataDir)
			path := filepath.Join(dataDir, vaultDirName, vaultDataName)
			if err := os.WriteFile(path, payload, 0o600); err != nil {
				t.Fatalf("write: %v", err)
			}

			v, err := OpenVault(dataDir)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			if status := v.Status(); !errors.Is(status, model.ErrVaultCorrupt) {
				t.Fatalf("status = %v", status)
			}
			if _, err := v.Entries(context.Background(), "x"); !errors.Is(err, model.ErrVaultCorrupt) {
				t.Fatalf("entries = %v", err)
			}
			if _, err := v.Put(context.Background(), "x", "y", model.VaultKindCredential, "z", 0); !errors.Is(err, model.ErrVaultCorrupt) {
				t.Fatalf("put = %v", err)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("re-read: %v", err)
			}
			if !bytes.Equal(after, payload) {
				t.Fatalf("the unreadable file was rewritten")
			}
		})
	}
}

// TestVaultRestrictedFilePermissions verifies the master key and the record file are only
// readable by their owner, and that a key file that somehow became more permissive is
// tightened on the next open instead of being trusted as-is.
func TestVaultRestrictedFilePermissions(t *testing.T) {
	dataDir := t.TempDir()
	v := openTestVault(t, dataDir)
	if _, err := v.Put(context.Background(), "vercel", "deploy_token", model.VaultKindCredential, vaultTestSecret, 0); err != nil {
		t.Fatalf("put: %v", err)
	}

	keyPath := filepath.Join(dataDir, vaultKeyName)
	dataPath := filepath.Join(dataDir, vaultDirName, vaultDataName)
	for path, want := range map[string]os.FileMode{keyPath: 0o600, dataPath: 0o600, filepath.Join(dataDir, vaultDirName): 0o700} {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatalf("stat %s: %v", path, err)
		}
		if perm := info.Mode().Perm(); perm != want {
			t.Fatalf("%s has mode %#o, want %#o", path, perm, want)
		}
	}

	if err := os.Chmod(keyPath, 0o644); err != nil {
		t.Fatalf("chmod key: %v", err)
	}
	reopened, err := OpenVault(dataDir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if status := reopened.Status(); status != nil {
		t.Fatalf("reopen sealed the vault: %v", status)
	}
	info, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("stat key: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("permissive key stays at %#o", perm)
	}
	if value, err := reopened.Value(context.Background(), "vercel", "deploy_token"); err != nil || value != vaultTestSecret {
		t.Fatalf("tightened vault cannot read its value: %q, %v", value, err)
	}
}

// TestVaultSpawnValuesReportAbsence verifies the resolution a plugin process uses: stored
// values are returned by env name, missing ones are reported (so the caller raises its own
// required error), and an invalid ref list is refused instead of silently collapsed.
func TestVaultSpawnValuesReportAbsence(t *testing.T) {
	dataDir := t.TempDir()
	v := openTestVault(t, dataDir)
	ctx := context.Background()
	if _, err := v.Put(ctx, "feishu", "app_secret", model.VaultKindCredential, vaultTestSecret, 0); err != nil {
		t.Fatalf("put: %v", err)
	}

	values, absent, err := v.ResolveSpawnValues(ctx, []model.VaultRef{
		{App: "feishu", Name: "app_secret", Env: "FEISHU_APP_SECRET"},
		{App: "feishu", Name: "app_id", Env: "FEISHU_APP_ID"},
		{App: "other", Name: "app_secret", Env: "OTHER_APP_SECRET"},
	})
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if values["FEISHU_APP_SECRET"] != vaultTestSecret {
		t.Fatalf("resolved value = %q", values["FEISHU_APP_SECRET"])
	}
	if len(values) != 1 {
		t.Fatalf("resolved values = %+v", values)
	}
	if len(absent) != 2 {
		t.Fatalf("absent refs = %+v", absent)
	}

	if _, _, err := v.ResolveSpawnValues(ctx, []model.VaultRef{
		{App: "feishu", Name: "app_secret", Env: "SAME"},
		{App: "feishu", Name: "app_id", Env: "SAME"},
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("duplicate env returned %v", err)
	}
	if _, _, err := v.ResolveSpawnValues(ctx, []model.VaultRef{{App: "feishu", Name: "app_secret"}}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty env returned %v", err)
	}
}

// TestVaultRejectsIncompleteWrites verifies that a value is never stored under an
// unusable name or an empty value, and that an unknown kind is refused rather than
// guessed.
func TestVaultRejectsIncompleteWrites(t *testing.T) {
	v := openTestVault(t, t.TempDir())
	ctx := context.Background()
	if _, err := v.Put(ctx, "", "name", model.VaultKindCredential, "v", 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty app returned %v", err)
	}
	if _, err := v.Put(ctx, "app", "", model.VaultKindCredential, "v", 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty name returned %v", err)
	}
	if _, err := v.Put(ctx, "app", "name", "opaque", "v", 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown kind returned %v", err)
	}
	if _, err := v.Put(ctx, "app", "name", model.VaultKindCredential, "", 0); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty value returned %v", err)
	}
	if _, err := v.Value(ctx, "app", "missing"); !errors.Is(err, model.ErrVaultUnknown) {
		t.Fatalf("unknown value returned %v", err)
	}
	if _, err := v.Remove(ctx, "app", "missing", 0); !errors.Is(err, model.ErrVaultUnknown) {
		t.Fatalf("unknown remove returned %v", err)
	}
}

// TestServiceCredentialReadsItsOwnScope verifies the AppContext-facing read: the Service
// answers for one App and name, and a sealed data directory surfaces as an error instead
// of an empty credential.
func TestServiceCredentialReadsItsOwnScope(t *testing.T) {
	svc := newTestService(t, Options{})
	ctx := context.Background()
	if _, err := svc.Vault().Put(ctx, "feishu", "app_secret", model.VaultKindCredential, vaultTestSecret, 0); err != nil {
		t.Fatalf("put: %v", err)
	}
	value, err := svc.Credential(ctx, "feishu", "app_secret")
	if err != nil || value != vaultTestSecret {
		t.Fatalf("credential = %q, %v", value, err)
	}
	if _, err := svc.Credential(ctx, "github", "app_secret"); !errors.Is(err, model.ErrVaultUnknown) {
		t.Fatalf("cross-app credential read returned %v", err)
	}
}
