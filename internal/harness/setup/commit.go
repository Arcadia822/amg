package setup

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
)

// errConcurrentChange reports that a target changed between the bytes AMG based
// its edit on and the moment it was ready to replace the file. Callers turn it
// into a conflict: the other writer's content stays untouched.
var errConcurrentChange = errors.New("target changed while AMG was preparing its write")

// acquireWriterLock serializes AMG's own setup and unsetup processes for one
// state directory, so two AMG runs never race each other over the same targets.
// It is advisory: a non-AMG writer never takes it, which is why commitAtomic
// still verifies the target bytes itself.
func acquireWriterLock(stateDir string) (func(), error) {
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return nil, fmt.Errorf("failed to create the setup state directory %s: %w", stateDir, err)
	}
	f, err := os.OpenFile(filepath.Join(stateDir, writerLockFile), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("failed to open the setup writer lock in %s: %w", stateDir, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("failed to lock the setup state directory %s: %w", stateDir, err)
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}

// targetEdit recomputes a pending change against the document it is handed. A
// nil document means the file no longer exists; the closure decides what that
// means for its edit.
type targetEdit func(src []byte) (next []byte, created []string, err error)

// commitOutcome reports what a commit actually did.
type commitOutcome struct {
	// Created lists the containers the applied edit created, deepest last.
	Created []string
	// FileCreated is true when the target did not exist at commit time, so
	// unsetup may remove it once AMG's entries are gone.
	FileCreated bool
}

// commitAtomic replaces path with data only while the file still holds
// expected; a nil expected means the file must still be absent.
//
// The replacement is prepared beside the target, the target is re-read, and
// only a matching read is renamed into place. On a mismatch edit recomputes the
// change against the fresh document and the check repeats exactly once; a
// second mismatch is errConcurrentChange and nothing is written.
//
// This narrows the read-to-rename window; it cannot close it. rename(2) swaps
// the new file in without inspecting the old one, and no filesystem available
// to AMG offers compare-and-swap rename, so a non-AMG writer landing in the
// microseconds after the final read is still lost. The AMG writer lock keeps
// AMG's own processes out of that window, and the state directory is not
// presented as a transaction log: no rollback is promised, only that a detected
// conflict preserves the other writer's bytes.
func commitAtomic(path string, expected, data []byte, created []string, mode os.FileMode, edit targetEdit) (commitOutcome, error) {
	err := writeChecked(path, expected, data, mode)
	if err == nil {
		return commitOutcome{Created: created, FileCreated: expected == nil}, nil
	}
	if !errors.Is(err, errConcurrentChange) {
		return commitOutcome{}, err
	}
	cur, readErr := os.ReadFile(path)
	if readErr != nil && !errors.Is(readErr, fs.ErrNotExist) {
		return commitOutcome{}, readErr
	}
	if errors.Is(readErr, fs.ErrNotExist) {
		cur = nil
	}
	next, created, err := edit(cur)
	if err != nil {
		return commitOutcome{}, err
	}
	outcome := commitOutcome{Created: created, FileCreated: cur == nil}
	if bytes.Equal(next, cur) {
		// Another writer already produced the state this edit wanted.
		return outcome, nil
	}
	if err := writeChecked(path, cur, next, mode); err != nil {
		return commitOutcome{}, err
	}
	return outcome, nil
}

// writeChecked writes data beside path and renames it into place only while
// path still holds expected. A mismatch removes the prepared file and reports
// errConcurrentChange, so the caller can re-read and decide again.
func writeChecked(path string, expected, data []byte, mode os.FileMode) error {
	tmp, err := writeTemp(path, data, mode)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	cur, readErr := os.ReadFile(path)
	switch {
	case readErr != nil && !errors.Is(readErr, fs.ErrNotExist):
		return readErr
	case expected == nil && errors.Is(readErr, fs.ErrNotExist):
	case expected == nil || errors.Is(readErr, fs.ErrNotExist):
		return errConcurrentChange
	case !bytes.Equal(cur, expected):
		return errConcurrentChange
	}
	return os.Rename(tmp, path)
}

// removeChecked deletes path only while it still holds expected. The same
// read-to-unlink window applies as in writeChecked: a writer landing after the
// read is not protected by anything the filesystem offers.
func removeChecked(path string, expected []byte) error {
	cur, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			// The file is already gone, which is the state the removal wants.
			return nil
		}
		return err
	}
	if !bytes.Equal(cur, expected) {
		return errConcurrentChange
	}
	return os.Remove(path)
}
