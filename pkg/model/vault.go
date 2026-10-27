package model

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Vault record kinds. A credential is a secret that is only ever handed to the
// plugin process that declared it; a setting is a value a plugin declares with a
// non-secret default, which the operator may still override. Both are stored
// encrypted: nothing inside the vault file is readable without the master key, so
// there is no "plaintext settings" tier inside it. Values that are not secret at
// all belong to ordinary App state and never enter the vault.
const (
	VaultKindCredential = "credential"
	VaultKindSetting    = "setting"
)

// VaultRevisionAbsent is the revision a compare-and-set names when it expects no
// stored value yet. It matches the absent revision of the App storage contract, so a
// caller that already speaks "revision 0 means absent" needs no second vocabulary.
const VaultRevisionAbsent uint64 = 0

// Vault errors. The vault is fail-closed: there is no fallback path that reads a
// plaintext copy, rebuilds an empty store, or replaces an unreadable master key.
var (
	// ErrVaultUnknown reports a name the App does not declare, or one that has no
	// stored value.
	ErrVaultUnknown = errors.New("vault entry unknown")
	// ErrVaultConflict reports a revision that does not match the stored record.
	ErrVaultConflict = errors.New("vault revision conflict")
	// ErrVaultSealed reports a master key that is missing while vault data exists,
	// or one that cannot be used. Recovering this is an operator action; the vault
	// never mints a replacement key over existing data.
	ErrVaultSealed = errors.New("vault sealed")
	// ErrVaultCorrupt reports vault data that cannot be parsed or authenticated.
	// Every read and write refuses afterwards, because a partially trusted store is
	// worse than a closed one.
	ErrVaultCorrupt = errors.New("vault data unusable")
	// ErrVaultOutcomeUnknown reports a write whose new file is installed on disk
	// but whose durability could not be confirmed. The in-memory view is no longer
	// the authority, so every read and write refuses until the vault is reloaded
	// from the installed file.
	ErrVaultOutcomeUnknown = errors.New("vault commit outcome unknown")
	// ErrVaultClosed reports a capability its owner closed at shutdown. Closing is
	// terminal for the process: no operation reopens it.
	ErrVaultClosed = errors.New("vault closed")
	// ErrVaultForbidden reports a reveal outside the management boundary.
	ErrVaultForbidden = errors.New("vault action is management only")
)

// VaultConflictError is the concrete revision conflict. A caller that read rev N
// and writes against it is refused once another writer advanced the record, so two
// concurrent writers can never silently overwrite each other.
type VaultConflictError struct {
	App      string
	Name     string
	Expected uint64
	Actual   uint64
}

func (e *VaultConflictError) Error() string {
	return fmt.Sprintf("vault %s/%s changed: expected revision %d, stored revision %d", e.App, e.Name, e.Expected, e.Actual)
}

func (e *VaultConflictError) Unwrap() error { return ErrVaultConflict }

// VaultEntry is the metadata of one stored value. It never carries the value
// itself: listing exists so a human can see what is configured without revealing
// anything, and so a caller can name the exact revision it is replacing.
type VaultEntry struct {
	App  string `json:"app"`
	Name string `json:"name"`
	Kind string `json:"kind"`
	// Rev is the stored record revision. RevisionAbsent in a declaration view means
	// no value is stored; a stored record always starts at 1. A revoked record
	// keeps its revision as a tombstone and a recreated value continues above it,
	// so a stale compare-and-set can never operate on a later value.
	Rev       uint64    `json:"rev"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
	// Deleted marks a tombstone: the metadata is listed so a management surface can
	// publish the revision a re-save must match, but it is never a stored value.
	// Value and ResolveSpawnValues refuse a tombstone exactly like an absent name.
	Deleted bool `json:"deleted,omitempty"`
}

// VaultRef is one declaration resolved for a plugin process: the App that owns the
// name, the declared name, and the environment variable the value is injected as.
type VaultRef struct {
	App  string `json:"app"`
	Name string `json:"name"`
	Env  string `json:"env"`
}

// VaultDeclaration is what one App declares in its plugin manifest, merged with the
// stored record metadata. Default is the non-secret value a setting falls back to;
// it is never a credential and never read from the vault.
type VaultDeclaration struct {
	App       string    `json:"app"`
	Name      string    `json:"name"`
	Kind      string    `json:"kind"`
	Env       string    `json:"env"`
	Required  bool      `json:"required,omitempty"`
	Help      string    `json:"help,omitempty"`
	Default   string    `json:"default,omitempty"`
	Present   bool      `json:"present"`
	Rev       uint64    `json:"rev"`
	UpdatedAt time.Time `json:"updated_at,omitempty"`
	// TombstoneRev is the revision a revoked name is compare-and-set against when it
	// is stored again. Present stays false — a tombstone is not a value — but without
	// this revision a client that only ever saw the list could never re-save: the
	// CAS boundary survives while the management surface stays usable.
	TombstoneRev uint64 `json:"tombstone_rev,omitempty"`
	// KindConflict marks a stored record whose kind no longer matches the manifest
	// declaration (a credential re-declared as a setting, or the reverse). The
	// stored record keeps its stored kind; rewriting it under the other kind is
	// refused until it is revoked.
	KindConflict bool `json:"kind_conflict,omitempty"`
}

// VaultAccess is the Core-owned vault capability. It is deliberately not part of
// DocumentStore: an ordinary document read must never be able to return a secret,
// and a namespace inside the document store would make that a matter of discipline
// instead of a type boundary.
//
// Entries returns metadata only. Put and Remove are compare-and-set on the record
// revision. Value is the one path that returns a stored value: the management reveal
// and an App's own credential read both go through it, and neither can name another
// App. ResolveSpawnValues is the path a plugin process uses: it decrypts only the
// names asked for and reports the ones with no stored value so the caller can apply
// its own manifest defaults and required checks.
//
// Fail-closed is part of the contract, not a per-implementation detail: a store
// whose key or data cannot be trusted serves nothing, and a store whose last write
// has an unconfirmed on-disk outcome serves nothing either, so no caller ever acts
// on a revision the store itself does not vouch for.
type VaultAccess interface {
	Entries(ctx context.Context, appID string) ([]VaultEntry, error)
	Put(ctx context.Context, appID, name, kind, value string, expectedRev uint64) (VaultEntry, error)
	Remove(ctx context.Context, appID, name string, expectedRev uint64) (VaultEntry, error)
	Value(ctx context.Context, appID, name string) (string, error)
	ResolveSpawnValues(ctx context.Context, refs []VaultRef) (map[string]string, []VaultRef, error)
}

// AppCredentialProvider is the optional capability an AppContext uses to read one
// value it declared. The caller is bound to its own App: Core answers only for the
// App it was called with, and never exposes the master key or another App's names.
type AppCredentialProvider interface {
	Credential(ctx context.Context, appID, name string) (string, error)
}

// CredentialSpec declares one secret a plugin's App needs. The value never lives in
// the manifest: only its name, the environment variable it is injected as, and
// whether the plugin refuses to start without it.
type CredentialSpec struct {
	Name     string `json:"name"`
	Env      string `json:"env"`
	Required bool   `json:"required,omitempty"`
	Help     string `json:"help,omitempty"`
}

// SettingSpec declares one non-secret configuration value with a default the
// plugin may rely on. Default is published in the manifest, so it must never hold a
// secret; a value that must stay secret is declared as a credential instead.
type SettingSpec struct {
	Name    string `json:"name"`
	Env     string `json:"env"`
	Default string `json:"default,omitempty"`
	Help    string `json:"help,omitempty"`
}

// VaultDeclarations flattens one App's manifest declarations into the declaration
// view, in manifest order, with no stored values attached.
func (a App) VaultDeclarations() []VaultDeclaration {
	out := make([]VaultDeclaration, 0, len(a.Credentials)+len(a.Settings))
	for _, c := range a.Credentials {
		out = append(out, VaultDeclaration{
			App:      a.ID,
			Name:     c.Name,
			Kind:     VaultKindCredential,
			Env:      c.Env,
			Required: c.Required,
			Help:     c.Help,
		})
	}
	for _, s := range a.Settings {
		out = append(out, VaultDeclaration{
			App:     a.ID,
			Name:    s.Name,
			Kind:    VaultKindSetting,
			Env:     s.Env,
			Help:    s.Help,
			Default: s.Default,
		})
	}
	return out
}

// VaultDeclaration reports the declaration of one name, if the App declares it.
func (a App) VaultDeclaration(name string) (VaultDeclaration, bool) {
	for _, d := range a.VaultDeclarations() {
		if d.Name == name {
			return d, true
		}
	}
	return VaultDeclaration{}, false
}
