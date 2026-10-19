package api

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

const ManagementKeyFileName = "management.key"

// EnsureManagementKey generates or loads <dataDir>/management.key with 0600 file
// permissions, so the gateway operator credential is persisted privately and never
// exposed as an unmanaged default or tool parameter. Every path that accepts a key
// file - reused or freshly written - enforces that permission and reports a failure
// instead of leaving the operator credential readable by anyone else.
//
// One data directory holds one credential even when two initializers race - a `serve`
// that starts while `management key` runs. The candidate is staged complete, flushed
// and 0600 in the same directory and then linked onto the key name, which either
// publishes it or finds the key the other initializer already published, and every
// initializer returns the credential that is on disk. A published key is never
// overwritten, and the key file is never visible empty or half-written.
func EnsureManagementKey(dataDir string) (string, error) {
	if strings.TrimSpace(dataDir) == "" {
		return "", errors.New("data directory is required for management key")
	}
	if err := os.MkdirAll(dataDir, 0700); err != nil {
		return "", fmt.Errorf("failed to create data directory for management key: %w", err)
	}
	path := filepath.Join(dataDir, ManagementKeyFileName)

	// An existing file is repaired before it is accepted, empty or not: a
	// world-readable file must never carry, or start carrying, the credential.
	if key, err := publishedManagementKey(path); err != nil {
		return "", err
	} else if key != "" {
		return key, nil
	}

	key, err := generateManagementKey()
	if err != nil {
		return "", err
	}
	candidate, err := stageManagementKey(dataDir, key)
	if err != nil {
		return "", err
	}
	// The staged candidate is this initializer's private name for the key. It is
	// removed on every path, leaving the credential published under the key name only.
	defer func() { _ = os.Remove(candidate) }()

	return claimManagementKey(path, candidate, key)
}

// generateManagementKey returns one fresh 256-bit operator credential.
func generateManagementKey() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("failed to generate management key: %w", err)
	}
	return hex.EncodeToString(buf), nil
}

// stageManagementKey writes one complete key candidate into its own private temporary
// file in the data directory and returns that file's name. The candidate is flushed to
// disk before it is offered for publication, so a crash can lose an unpublished
// candidate but can never leave a truncated key behind.
func stageManagementKey(dataDir, key string) (string, error) {
	file, err := os.CreateTemp(dataDir, ManagementKeyFileName+".init-*")
	if err != nil {
		return "", fmt.Errorf("failed to stage management key in %s: %w", dataDir, err)
	}
	name := file.Name()
	discard := func(err error) (string, error) {
		_ = file.Close()
		_ = os.Remove(name)
		return "", err
	}
	if _, err := file.WriteString(key + "\n"); err != nil {
		return discard(fmt.Errorf("failed to write the staged management key %s: %w", name, err))
	}
	if err := file.Sync(); err != nil {
		return discard(fmt.Errorf("failed to flush the staged management key %s: %w", name, err))
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(name)
		return "", fmt.Errorf("failed to close the staged management key %s: %w", name, err)
	}
	return name, nil
}

// publishedManagementKey returns the credential stored at one key path, repairing the
// file's permission before the credential is accepted. It reports an empty string for a
// path that holds no key at all - a missing file, or the empty file the earlier
// in-place writer could leave behind - so an unusable file is replaced rather than
// accepted as a credential.
func publishedManagementKey(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return "", nil
		}
		return "", fmt.Errorf("failed to read management key %s: %w", path, err)
	}
	if err := enforcePrivateFile(path); err != nil {
		return "", err
	}
	return strings.TrimSpace(string(raw)), nil
}

// claimManagementKey publishes the staged candidate under the key name, or adopts the
// key another initializer published there first, and returns the credential this
// initializer reports. Only a link publishes a key, so the claim is atomic and a
// published key is never replaced: whoever links first wins, and every other
// initializer reads the winner's key instead of generating a second one.
//
// The one file the key name can hold without being a claim is the empty file the version
// that wrote the key in place could leave behind. It holds no key, so it is replaced by
// one rename of this candidate, which cannot leave a partial key at the key name.
// Initializers that reach it serialize on that file and re-read the key name under the
// lock, so exactly one of them publishes and the others read what was published.
func claimManagementKey(path, candidate, key string) (string, error) {
	if err := os.Link(candidate, path); err == nil {
		if err := enforcePrivateFile(path); err != nil {
			return "", err
		}
		return key, nil
	} else if !errors.Is(err, fs.ErrExist) {
		return "", fmt.Errorf("failed to publish management key %s: %w", path, err)
	}
	if published, err := publishedManagementKey(path); err != nil {
		return "", err
	} else if published != "" {
		return published, nil
	}

	leftover, err := os.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return "", fmt.Errorf("failed to open the empty management key %s: %w", path, err)
	}
	defer func() { _ = leftover.Close() }()
	unlock, err := lockManagementKeyFile(leftover)
	if err != nil {
		return "", fmt.Errorf("failed to lock the empty management key %s: %w", path, err)
	}
	defer unlock()
	if published, err := publishedManagementKey(path); err != nil {
		return "", err
	} else if published != "" {
		return published, nil
	}
	if err := os.Rename(candidate, path); err != nil {
		return "", fmt.Errorf("failed to publish management key %s: %w", path, err)
	}
	if err := enforcePrivateFile(path); err != nil {
		return "", err
	}
	return key, nil
}

// lockManagementKeyFile takes an exclusive advisory lock on one key file and returns
// its release function. A failed lock prevents replacement of the empty leftover.
func lockManagementKeyFile(file *os.File) (func(), error) {
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX); err != nil {
		return nil, err
	}
	return func() { _ = syscall.Flock(int(file.Fd()), syscall.LOCK_UN) }, nil
}

// enforcePrivateFile restricts one accepted key file to its owner and reports a
// failure rather than leaving the operator credential exposed.
func enforcePrivateFile(path string) error {
	if err := os.Chmod(path, 0600); err != nil {
		return fmt.Errorf("management key %s could not be restricted to 0600: %w", path, err)
	}
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("management key %s could not be verified: %w", path, err)
	}
	if perm := info.Mode().Perm(); perm != 0600 {
		return fmt.Errorf("management key %s is %o, want 0600", path, perm)
	}
	return nil
}

// LoadManagementKey loads <dataDir>/management.key if present and non-empty.
func LoadManagementKey(dataDir string) (string, error) {
	if strings.TrimSpace(dataDir) == "" {
		return "", errors.New("data directory is required for management key")
	}
	path := filepath.Join(dataDir, ManagementKeyFileName)
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("management key %s is unavailable: %w", path, err)
	}
	key := strings.TrimSpace(string(raw))
	if key == "" {
		return "", fmt.Errorf("management key %s is empty", path)
	}
	return key, nil
}
