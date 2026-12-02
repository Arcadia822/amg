package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Journal is the persistent 0600 ownership ledger of Tern session creation
// attempts and outcomes.
//
// Invariant: the in-memory ledger never claims a fact that is not durably on
// disk. Every mutator either commits memory and disk together or leaves memory
// exactly as it was and returns an error.
type Journal struct {
	mu      sync.RWMutex
	path    string
	records map[string]*JournalRecord
}

// NewJournal loads an existing ledger or starts a new one.
//
// An untouched-but-absent file means a new ledger. An existing ledger that
// cannot be read, is empty, or is not a valid record array is an initialization
// error: silently treating it as new would re-dispatch native creation for
// request ids this provider already owns.
func NewJournal(path string) (*Journal, error) {
	if path == "" {
		path = "tern_runtime.journal"
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, fmt.Errorf("failed to create journal directory %q: %w", dir, err)
		}
	}

	j := &Journal{path: path, records: map[string]*JournalRecord{}}

	data, err := os.ReadFile(path)
	switch {
	case err == nil:
		records, decodeErr := decodeLedger(path, data)
		if decodeErr != nil {
			return nil, decodeErr
		}
		for _, rec := range records {
			j.records[rec.RequestID] = rec
		}
		if chmodErr := os.Chmod(path, 0600); chmodErr != nil {
			return nil, fmt.Errorf("journal %q could not be restricted to 0600: %w", path, chmodErr)
		}
	case os.IsNotExist(err):
		if writeErr := writeFileDurable(path, []byte("[]")); writeErr != nil {
			return nil, fmt.Errorf("failed to initialize journal %q: %w", path, writeErr)
		}
	default:
		return nil, fmt.Errorf("journal %q could not be read: %w", path, err)
	}

	return j, nil
}

// recordDeployKey returns the per-request deployment key for a record, falling
// back to SessionName for legacy records created before DeployKey was split out.
func recordDeployKey(rec *JournalRecord) string {
	if rec == nil {
		return ""
	}
	if rec.DeployKey != "" {
		return rec.DeployKey
	}
	return rec.SessionName
}

// decodeLedger rejects anything that is not a well-formed ownership ledger.
func decodeLedger(path string, data []byte) ([]*JournalRecord, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, fmt.Errorf("journal %q is empty; refusing to treat an existing ownership ledger as a new one", path)
	}

	var list []*JournalRecord
	if err := json.Unmarshal(data, &list); err != nil {
		return nil, fmt.Errorf("journal %q is not a valid ledger: %w", path, err)
	}
	if list == nil {
		return nil, fmt.Errorf("journal %q does not contain a record array", path)
	}

	seen := make(map[string]bool, len(list))
	exclusiveNames := make(map[string]string, len(list))
	sharedNames := make(map[string]string, len(list))
	deployKeys := make(map[string]string, len(list))
	for _, rec := range list {
		if rec == nil || rec.RequestID == "" {
			return nil, fmt.Errorf("journal %q contains a record without a request id", path)
		}
		if seen[rec.RequestID] {
			return nil, fmt.Errorf("journal %q contains duplicate request id %q", path, rec.RequestID)
		}
		seen[rec.RequestID] = true

		if dk := recordDeployKey(rec); dk != "" {
			if other, ok := deployKeys[dk]; ok {
				return nil, fmt.Errorf("journal %q maps deploy key %q to both %q and %q", path, dk, other, rec.RequestID)
			}
			deployKeys[dk] = rec.RequestID
		}

		if rec.SessionName == "" {
			continue
		}
		if rec.SharedSession {
			if other, ok := exclusiveNames[rec.SessionName]; ok {
				return nil, fmt.Errorf("journal %q maps native session %q to both %q and %q", path, rec.SessionName, other, rec.RequestID)
			}
			sharedNames[rec.SessionName] = rec.RequestID
			continue
		}
		if other, ok := exclusiveNames[rec.SessionName]; ok {
			return nil, fmt.Errorf("journal %q maps native session %q to both %q and %q", path, rec.SessionName, other, rec.RequestID)
		}
		if other, ok := sharedNames[rec.SessionName]; ok {
			return nil, fmt.Errorf("journal %q maps native session %q to both %q and %q", path, rec.SessionName, other, rec.RequestID)
		}
		exclusiveNames[rec.SessionName] = rec.RequestID
	}
	return list, nil
}

// RecordAttempt stores the write-ahead attempt for an exclusive per-request
// session where deployKey equals sessionName.
func (j *Journal) RecordAttempt(req RuntimeCreateRequest, sessionName string) (*JournalRecord, error) {
	return j.RecordAttemptWithSession(req, sessionName, sessionName, false)
}

// RecordAttemptWithSession stores the write-ahead attempt for a request,
// separating the per-request deployKey from the target native sessionName.
//
// RequestID and DeployKey are always strictly unique. SessionName uniqueness is
// enforced whenever the session is exclusive (!sharedSession), while shared
// sessions (such as <ABBR>-Tasks) intentionally host multiple request tabs.
func (j *Journal) RecordAttemptWithSession(req RuntimeCreateRequest, sessionName, deployKey string, sharedSession bool) (*JournalRecord, error) {
	if !ValidTernSessionName(sessionName) {
		return nil, fmt.Errorf("derived native session name %q is not a valid Tern session name", sessionName)
	}
	if !ValidTernSessionName(deployKey) {
		return nil, fmt.Errorf("derived deploy key %q is not a valid Tern deploy key", deployKey)
	}

	j.mu.Lock()
	defer j.mu.Unlock()

	if existing, ok := j.records[req.RequestID]; ok && existing != nil {
		if existing.RuntimeID != "" && existing.RuntimeID != req.Runtime {
			return nil, fmt.Errorf("request_id %q is already registered for runtime %q; cross-runtime reuse for %q rejected", req.RequestID, existing.RuntimeID, req.Runtime)
		}
	}
	for otherID, other := range j.records {
		if other == nil || otherID == req.RequestID {
			continue
		}
		if recordDeployKey(other) == deployKey {
			return nil, fmt.Errorf("deploy key %q already belongs to request %q; refusing to reuse it for %q", deployKey, otherID, req.RequestID)
		}
		if (!sharedSession || !other.SharedSession) && other.SessionName == sessionName {
			return nil, fmt.Errorf("native session name %q already belongs to request %q; refusing to reuse it for %q", sessionName, otherID, req.RequestID)
		}
	}

	now := time.Now().UTC()
	rec := &JournalRecord{
		RequestID:          req.RequestID,
		TriggerID:          req.TriggerID,
		RuntimeID:          req.Runtime,
		SessionName:        sessionName,
		DeployKey:          deployKey,
		SharedSession:      sharedSession,
		Harness:            req.Harness,
		Workspace:          req.Workspace,
		State:              journalStateAttempt,
		InstructionSummary: summarizeInstruction(req.Instruction, req.Event),
		CreatedAt:          now,
		UpdatedAt:          now,
	}

	prev := j.snapshotLocked()
	j.records[req.RequestID] = rec
	if err := j.commitLocked(prev); err != nil {
		return nil, fmt.Errorf("failed to persist journal attempt: %w", err)
	}

	clone := *rec
	return &clone, nil
}

// RecordDispatchedIdentity commits the native ids received from the creation
// reply while keeping the record in state "dispatched".
//
// It records the native identity before any observation is attempted, so later
// queries settle against these exact ids rather than adopting any same-named
// session. Any already-recorded identity is preserved; conflicting ids are
// refused.
func (j *Journal) RecordDispatchedIdentity(reqID string, nativeSessionID, nativeBlockID int64) error {
	if nativeSessionID == 0 || nativeBlockID == 0 {
		return fmt.Errorf("native session id and block id must both be non-zero")
	}

	j.mu.Lock()
	defer j.mu.Unlock()

	cur, ok := j.records[reqID]
	if !ok || cur == nil {
		return fmt.Errorf("request %q not found in journal", reqID)
	}

	if cur.NativeSessionID != 0 && cur.NativeSessionID != nativeSessionID {
		return fmt.Errorf("request %q already recorded native session id %d; refusing conflict with %d", reqID, cur.NativeSessionID, nativeSessionID)
	}
	if cur.NativeBlockID != 0 && cur.NativeBlockID != nativeBlockID {
		return fmt.Errorf("request %q already recorded native block id %d; refusing conflict with %d", reqID, cur.NativeBlockID, nativeBlockID)
	}

	next := *cur
	if next.NativeSessionID == 0 {
		next.NativeSessionID = nativeSessionID
	}
	if next.NativeBlockID == 0 {
		next.NativeBlockID = nativeBlockID
	}
	next.State = journalStateDispatched
	next.UpdatedAt = time.Now().UTC()

	prev := j.snapshotLocked()
	j.records[reqID] = &next
	if err := j.commitLocked(prev); err != nil {
		return fmt.Errorf("failed to persist dispatched identity: %w", err)
	}
	return nil
}

// RecordCreated commits the final creation facts together with their diagnostic
// in one durable write. A single write is what makes it impossible to end up
// with a durable "created" record that has lost a known delivery failure.
func (j *Journal) RecordCreated(reqID string, nativeSessionID, nativeBlockID int64, sessionRef string, entry []byte, diagnostic string) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	cur, ok := j.records[reqID]
	if !ok || cur == nil {
		return fmt.Errorf("request %q not found in journal", reqID)
	}

	next := *cur
	next.NativeSessionID = nativeSessionID
	next.NativeBlockID = nativeBlockID
	next.SessionRef = sessionRef
	next.Entry = json.RawMessage(entry)
	next.State = RuntimeStatusCreated
	next.Error = diagnostic
	next.UpdatedAt = time.Now().UTC()

	prev := j.snapshotLocked()
	j.records[reqID] = &next
	if err := j.commitLocked(prev); err != nil {
		return fmt.Errorf("failed to persist creation record: %w", err)
	}
	return nil
}

// RecordRejection stores a definite rejection, creating the record if the
// request was never attempted.
func (j *Journal) RecordRejection(reqID, errMsg string) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	cur, ok := j.records[reqID]
	if !ok || cur == nil {
		cur = &JournalRecord{RequestID: reqID, CreatedAt: time.Now().UTC()}
	}

	next := *cur
	next.State = RuntimeStatusRejected
	next.Error = errMsg
	next.UpdatedAt = time.Now().UTC()

	prev := j.snapshotLocked()
	j.records[reqID] = &next
	if err := j.commitLocked(prev); err != nil {
		return fmt.Errorf("failed to persist rejection: %w", err)
	}
	return nil
}

// RecordState updates the state of an existing record, leaving sessionRef and
// entry untouched when nothing new is supplied.
func (j *Journal) RecordState(reqID, state, sessionRef string, entry []byte, errMsg string) error {
	j.mu.Lock()
	defer j.mu.Unlock()

	cur, ok := j.records[reqID]
	if !ok || cur == nil {
		return fmt.Errorf("request %q not found in journal", reqID)
	}

	next := *cur
	next.State = state
	if sessionRef != "" {
		next.SessionRef = sessionRef
	}
	if len(entry) > 0 {
		next.Entry = json.RawMessage(entry)
	}
	if errMsg != "" {
		next.Error = errMsg
	}
	next.UpdatedAt = time.Now().UTC()

	prev := j.snapshotLocked()
	j.records[reqID] = &next
	if err := j.commitLocked(prev); err != nil {
		return fmt.Errorf("failed to persist record state %q: %w", state, err)
	}
	return nil
}

// GetRecord returns a copy of the record for requestID.
func (j *Journal) GetRecord(reqID string) (*JournalRecord, bool) {
	j.mu.RLock()
	defer j.mu.RUnlock()

	rec, ok := j.records[reqID]
	if !ok || rec == nil {
		return nil, false
	}

	clone := *rec
	return &clone, true
}

// snapshotLocked copies the ledger's map. Records are treated as immutable and
// replaced by copy-on-write, so a shallow copy is a complete restore point.
func (j *Journal) snapshotLocked() map[string]*JournalRecord {
	prev := make(map[string]*JournalRecord, len(j.records))
	for id, rec := range j.records {
		prev[id] = rec
	}
	return prev
}

// commitLocked persists the current ledger.
//
// A failure before the replacement content is installed restores the previous
// ledger, so memory never claims a fact that is not on disk. A failure after the
// replacement is installed keeps the new ledger, because disk already holds it:
// rolling memory back would let the next successful write resurrect a stale
// record and silently drop a recorded diagnostic. Either way the returned error
// tells the caller that durability is not confirmed.
func (j *Journal) commitLocked(prev map[string]*JournalRecord) error {
	err := j.persistLocked()
	if err == nil {
		return nil
	}
	if replacementInstalled(err) {
		return err
	}
	j.records = prev
	return err
}

// persistLocked writes the whole ledger durably: the temporary file is flushed
// before the rename and the parent directory is flushed after it, so a
// crash-recovered ledger never lacks a record the caller was told was durable.
func (j *Journal) persistLocked() error {
	list := make([]*JournalRecord, 0, len(j.records))
	for _, rec := range j.records {
		list = append(list, rec)
	}

	data, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}
	return writeFileDurable(j.path, data)
}

// durableWriteError reports whether a failed durable write had already installed
// the replacement content at the target path. Past the rename the target holds
// the new content, so only its crash durability is in question.
type durableWriteError struct {
	replaced bool
	err      error
}

func (e *durableWriteError) Error() string { return e.err.Error() }

func (e *durableWriteError) Unwrap() error { return e.err }

// replacementInstalled reports whether a durable write failure happened after
// the target path was already replaced.
func replacementInstalled(err error) bool {
	var writeErr *durableWriteError
	return errors.As(err, &writeErr) && writeErr.replaced
}

// writeFileDurable writes data to path with mode 0600 and flushes both the file
// and its parent directory before returning success.
//
// Failures before the rename leave the target untouched; a failure after the
// rename is reported with replaced set, because the target already holds the new
// content and a caller must not treat that as "nothing was written".
func writeFileDurable(path string, data []byte) error {
	dir := filepath.Dir(path)
	if dir == "" {
		dir = "."
	}

	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp.")
	if err != nil {
		return &durableWriteError{err: err}
	}
	tmpName := tmp.Name()

	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}

	if err := tmp.Chmod(0600); err != nil {
		cleanup()
		return &durableWriteError{err: err}
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return &durableWriteError{err: err}
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return &durableWriteError{err: err}
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return &durableWriteError{err: err}
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return &durableWriteError{err: err}
	}

	if err := syncDir(dir); err != nil {
		return &durableWriteError{
			replaced: true,
			err:      fmt.Errorf("%q was replaced but its directory entry could not be synced: %w", path, err),
		}
	}
	return nil
}

// syncDir flushes a directory entry so a completed rename survives a crash.
func syncDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("directory %q could not be opened for sync: %w", dir, err)
	}
	defer handle.Close()

	if err := handle.Sync(); err != nil {
		return fmt.Errorf("directory %q could not be synced: %w", dir, err)
	}
	return nil
}

func summarizeInstruction(instruction string, event RuntimeEvent) string {
	if instruction != "" {
		if len(instruction) > 120 {
			return instruction[:117] + "..."
		}
		return instruction
	}
	if event.Summary.Title != "" {
		return event.Summary.Title
	}
	if event.Type != "" {
		return fmt.Sprintf("Event %s (%s)", event.ID, event.Type)
	}
	return "No instruction provided"
}
