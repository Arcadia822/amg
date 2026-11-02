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

// errUnverifiedWrite reports that a rename was issued but the target does not
// verifiably carry the staged file. AMG claims nothing from this state.
var errUnverifiedWrite = errors.New("the staged file could not be verified at the target")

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

// commitStatus is what one commit attempt actually achieved. Ownership follows
// only from commitInstalled; the other two states describe a target AMG either
// did not change or cannot claim.
type commitStatus string

const (
	// commitInstalled: AMG's staged file was renamed into place and the target
	// was verified to still carry exactly that file.
	commitInstalled commitStatus = "installed"
	// commitNotWritten: AMG changed nothing — a check refused, or the target
	// already held the wanted bytes, possibly written by someone else.
	commitNotWritten commitStatus = "notWritten"
	// commitUnknown: a rename was issued but the target does not verifiably
	// carry the staged file. AMG claims nothing and rolls nothing back.
	commitUnknown commitStatus = "unknown"
)

// commitOutcome reports what a commit actually did, and which file AMG staged:
// the identity a caller may record ownership with, or compare against later.
type commitOutcome struct {
	Status commitStatus
	// Created lists the containers the applied edit created, deepest last.
	Created []string
	// FileCreated is true when the target did not exist at commit time, so
	// unsetup may remove it once AMG's entries are gone.
	FileCreated bool
	// Identity is the staged file's device/inode pair.
	Identity FileIdentity
}

// stageFunc persists the staged write before the rename can land, so an
// interrupted commit can later be told apart from a foreign file that happens
// to hold the same bytes. It is told the file identity being renamed and the
// containers the edit that produced these bytes actually created, so the
// intent never claims a container someone else made.
type stageFunc func(ident FileIdentity, containers []string) error

// commitAtomic replaces path with data only while the file still holds
// expected; a nil expected means the file must still be absent.
//
// The replacement is written and staged beside the target, the target is
// re-read, and only a matching read is renamed into place; a rename that lands
// is verified to still be the staged file. On a mismatch edit recomputes the
// change against the fresh document and the check repeats exactly once.
//
// This narrows the read-to-rename window; it cannot close it. rename(2) swaps
// the new file in without inspecting the old one, and no filesystem available
// to AMG offers compare-and-swap rename, so a non-AMG writer landing in the
// microseconds after the final read is still lost. What AMG does guarantee is
// that it claims ownership only from a verified commit: a refused check, a
// target that already held the wanted bytes, and an unverifiable rename all
// leave nothing for unsetup to act on.
func commitAtomic(path string, expected, data []byte, created []string, mode os.FileMode, edit targetEdit, stage stageFunc) (commitOutcome, error) {
	outcome := commitOutcome{Status: commitNotWritten, Created: created, FileCreated: expected == nil}
	err := renameAttempt(path, expected, data, created, mode, &outcome, stage)
	if err == nil {
		outcome.Status = commitInstalled
		return outcome, nil
	}
	if outcome.Status != commitNotWritten || !errors.Is(err, errConcurrentChange) {
		return outcome, err
	}
	cur, readErr := os.ReadFile(path)
	if readErr != nil && !errors.Is(readErr, fs.ErrNotExist) {
		return outcome, readErr
	}
	if errors.Is(readErr, fs.ErrNotExist) {
		cur = nil
	}
	// The retry decides against these bytes, so whether AMG is creating the
	// file must follow them, not the first attempt's guess.
	outcome.FileCreated = cur == nil
	next, editCreated, err := edit(cur)
	outcome.Created = editCreated
	if err != nil {
		return outcome, err
	}
	if bytes.Equal(next, cur) {
		// Another writer already produced the state this edit wanted. AMG
		// changed nothing here, so it has nothing to claim.
		return outcome, nil
	}
	if err := renameAttempt(path, cur, next, editCreated, mode, &outcome, stage); err != nil {
		return outcome, err
	}
	outcome.Status = commitInstalled
	return outcome, nil
}

// renameAttempt stages data beside path and renames it into place only while
// path still holds expected. A detectable mismatch before the rename is
// errConcurrentChange: nothing was written. A rename that landed but no longer
// verifies is commitUnknown.
func renameAttempt(path string, expected, data []byte, created []string, mode os.FileMode, outcome *commitOutcome, stage stageFunc) error {
	tmp, ident, err := writeTempIdent(path, data, mode)
	if err != nil {
		return err
	}
	defer os.Remove(tmp)
	outcome.Identity = ident
	if stage != nil {
		if err := stage(ident, created); err != nil {
			return err
		}
	}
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
	if err := os.Rename(tmp, path); err != nil {
		return classifyRenameError(path, expected, ident, outcome, err)
	}
	installed, err := fileIdentity(path)
	if err != nil {
		outcome.Status = commitUnknown
		return fmt.Errorf("%w: %v", errUnverifiedWrite, err)
	}
	if installed != ident {
		outcome.Status = commitUnknown
		return errUnverifiedWrite
	}
	return nil
}

// classifyRenameError decides a failed rename from the target itself: a rename
// either replaced the target or left it alone, so the target's identity says
// which happened. Anything else is ambiguous and claims nothing.
func classifyRenameError(path string, expected []byte, ident FileIdentity, outcome *commitOutcome, renameErr error) error {
	if now, err := fileIdentity(path); err == nil && now == ident {
		return nil
	}
	if cur, err := os.ReadFile(path); err == nil && bytes.Equal(cur, expected) {
		return renameErr
	}
	outcome.Status = commitUnknown
	return fmt.Errorf("%w: rename failed with %v and the target's state is ambiguous", errUnverifiedWrite, renameErr)
}

// writeTempIdent writes data to a fresh temporary file beside path and reports
// the identity that file will keep once it is renamed into place.
func writeTempIdent(path string, data []byte, mode os.FileMode) (string, FileIdentity, error) {
	tmp, err := writeTemp(path, data, mode)
	if err != nil {
		return "", FileIdentity{}, err
	}
	ident, err := fileIdentity(tmp)
	if err != nil {
		_ = os.Remove(tmp)
		return "", FileIdentity{}, err
	}
	return tmp, ident, nil
}

// removeChecked deletes path only while it still holds expected. The same
// read-to-unlink window applies as in renameAttempt: a writer landing after the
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

// isSymlink reports whether path itself is a symbolic link. AMG edits and
// removes the file at the path it recorded: renaming over a link would replace
// the link and leave the user's real file (a dotfiles copy, for example)
// untouched and stale, so a linked target is refused instead.
func isSymlink(path string) (bool, error) {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	return info.Mode()&os.ModeSymlink != 0, nil
}
