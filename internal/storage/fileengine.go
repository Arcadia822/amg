package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/arcadia/amg/internal/model"
)

// The on-disk layout is Core-internal: <dir>/LOCK holds the lifetime lock, and
// <dir>/docs/<enc(app)>/<enc(doc)>.json holds one document each, where enc is
// the case-collision-free component encoding below. Neither an App ID nor a
// document name ever reaches a caller as a path, and the encoded form never
// leaves this package.
const (
	lockFileName = "LOCK"
	docsDirName  = "docs"
	docSuffix    = ".json"
	// ceilingRecordName is the engine's durable record of how far its directory
	// flush chain reaches. It is written before the namespace work of a first
	// open, so a failed initialization cannot narrow the obligation a retry
	// inherits.
	ceilingRecordName = "CEILING"

	envelopeVersion = 1
	// envelopeSlack bounds the envelope overhead over MaxDocBytes: braces, the
	// format field, a full-width revision, and the sha256 checksum.
	envelopeSlack = 256
)

// tempNamePattern is the only name a commit creates besides a document, so a
// leftover can be swept on reopen and can never be read as a document.
var tempNamePattern = regexp.MustCompile(`^t[0-9a-f]{32}\.tmp$`)

// errRenameUnclear marks a rename whose result a caller cannot prove. It is the
// one commit step that must never be read as "not committed".
var errRenameUnclear = errors.New("rename result unclear")

// FileEngine is the file snapshot engine: one versioned envelope per document,
// replaced whole by temp write, file sync, rename, and parent directory sync.
// Every operation runs under one engine mutex, so all Apps share a single writer
// and no per-consumer lock can split it into several.
type FileEngine struct {
	mu      sync.Mutex
	dir     string
	docsDir string
	// syncCeiling is the top of the directory flush chain: the lowest level at
	// or above the owner's data directory that already existed when the engine
	// opened. Every chain flush runs up to and including it, so every level the
	// engine ever creates — the data directory's own created ancestors among
	// them — and the existing entry that holds the topmost new one get flushed
	// before success is reported.
	syncCeiling string
	// chainDirty records a namespace directory that was created while its
	// flush chain was left unconfirmed. No commit may report success until the
	// chain has been flushed again; the flush is idempotent, so a healed retry
	// completes what the failed attempt left unfinished.
	chainDirty bool
	lock       *os.File
	closed     bool
	// stopped records the first commit whose on-disk result could not be
	// confirmed. Commits are then refused until the engine is closed and
	// reopened, so an unclear result is never treated as "not committed" and
	// written over.
	stopped error
	hooks   commitHooks
}

// commitHooks are the durability steps. A nil hook calls the real operation;
// tests in this package replace one to fail that phase and observe the result.
type commitHooks struct {
	write    func(f *os.File, p []byte) (int, error)
	syncFile func(f *os.File) error
	rename   func(oldPath, newPath string) error
	syncDir  func(path string) error
}

// OpenFileEngine opens the engine rooted at dir, creating it if needed, and
// takes its exclusive lock. A second process on the same directory is refused
// before it can read or write anything. limit is the owner's data directory:
// the boundary for the directory flushes that make newly created namespace
// levels durable, and dir must live strictly inside it.
func OpenFileEngine(dir, limit string) (*FileEngine, error) {
	return openFileEngine(dir, limit, commitHooks{})
}

// openFileEngine is OpenFileEngine with the durability hooks a test replaces
// to observe or fail one phase.
func openFileEngine(dir, limit string, h commitHooks) (*FileEngine, error) {
	if err := requireUnder(limit, dir); err != nil {
		return nil, err
	}
	// The boundary must hold for the physical paths as well: a link inside the
	// owner's directory that resolves outside it is refused here, before
	// anything exists — the lexical check above cannot see through links.
	if err := requireUnderReal(limit, dir); err != nil {
		return nil, err
	}
	// The chain's top is decided before anything is created: levels this open
	// may create, up to and including the owner's data directory and its own
	// created ancestors, must all be covered by the flushes below.
	computed, err := durableCeiling(limit)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create app state directory %q: %w", dir, err)
	}
	if err := requireRealDir(dir); err != nil {
		return nil, err
	}
	e := &FileEngine{dir: dir, docsDir: filepath.Join(dir, docsDirName), syncCeiling: computed, hooks: h}
	if err := e.acquireLock(); err != nil {
		return nil, err
	}
	if err := e.adoptCeilingRecord(limit); err != nil {
		_ = e.Close()
		return nil, err
	}
	if err := e.openDocs(); err != nil {
		_ = e.Close()
		return nil, err
	}
	e.sweepTemps()
	return e, nil
}

// adoptCeilingRecord reconciles the flush range with the durable record an
// earlier initialization may have left: the record names the range the engine
// owes from before its first creation, and a fresh computation can only come
// out narrower — directories a failed attempt created already exist. The wider
// obligation wins, and it is recorded before any namespace work, so no failure
// order can drop the ancestors a retry still has to flush.
func (e *FileEngine) adoptCeilingRecord(limit string) error {
	recorded, ok, err := readCeilingRecord(e.dir)
	if err != nil {
		return err
	}
	if ok {
		if filepath.Clean(recorded) != filepath.Clean(limit) {
			if err := requireUnder(recorded, limit); err != nil {
				return fmt.Errorf("%w: durable sync range record %q does not cover %q", model.ErrDocCorrupt, recorded, limit)
			}
		}
		e.syncCeiling = shallowest(e.syncCeiling, recorded)
	}
	if !ok || filepath.Clean(recorded) != filepath.Clean(e.syncCeiling) {
		if _, err := CommitFile(e.dir, ceilingRecordName, []byte(e.syncCeiling), 0o600); err != nil {
			return fmt.Errorf("record durable sync range: %w", err)
		}
	}
	return nil
}

// readCeilingRecord reads the engine's recorded flush range. A missing record
// is a first open, not an error; an unreadable or empty one fails closed.
func readCeilingRecord(dir string) (string, bool, error) {
	raw, err := os.ReadFile(filepath.Join(dir, ceilingRecordName))
	switch {
	case os.IsNotExist(err):
		return "", false, nil
	case err != nil:
		return "", false, fmt.Errorf("read durable sync range record: %w", pathFree(err))
	}
	recorded := strings.TrimSpace(string(raw))
	if recorded == "" {
		return "", false, fmt.Errorf("%w: durable sync range record is empty", model.ErrDocCorrupt)
	}
	return recorded, true, nil
}

// shallowest returns the ancestor closer to the filesystem root. Both inputs
// lie on one ancestor chain, and the wider one bounds the flush range.
func shallowest(a, b string) string {
	a, b = filepath.Clean(a), filepath.Clean(b)
	if a == b {
		return a
	}
	rel, err := filepath.Rel(a, b)
	if err != nil {
		return a
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return b
	}
	return a
}

// acquireLock takes the engine directory's lifetime lock. The lock lives on an
// open descriptor, so the kernel drops it when the process exits, crashed or not.
func (e *FileEngine) acquireLock() error {
	f, err := os.OpenFile(filepath.Join(e.dir, lockFileName), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return fmt.Errorf("open app state lock: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return fmt.Errorf("%w: %s", ErrEngineLocked, e.dir)
		}
		return fmt.Errorf("lock app state directory: %w", err)
	}
	e.lock = f
	return nil
}

// openDocs ensures the directory that holds App namespaces exists, durably:
// the docs root and every level holding it, up to the chain's ceiling, are
// flushed before any document can depend on them. The plain directory check
// runs before any flush, so a link planted as the docs root is refused without
// syncing through it.
func (e *FileEngine) openDocs() error {
	if err := os.MkdirAll(e.docsDir, 0o700); err != nil {
		return fmt.Errorf("create app state docs directory: %w", err)
	}
	if err := requireRealDir(e.docsDir); err != nil {
		return err
	}
	if err := e.flushChain(e.docsDir); err != nil {
		return fmt.Errorf("sync app state docs directory: %w", err)
	}
	return nil
}

// flushChain syncs start and every directory holding it up to and including
// the chain's ceiling. It is idempotent, so a retried commit can complete a
// chain that a failed attempt left unfinished.
func (e *FileEngine) flushChain(start string) error {
	syncFn := e.syncDirFn()
	for d := filepath.Clean(start); ; d = filepath.Dir(d) {
		if err := syncFn(d); err != nil {
			return err
		}
		if d == e.syncCeiling {
			return nil
		}
	}
}

// syncDirFn resolves the directory flush to use: the test hook when one is
// installed, the real operation otherwise.
func (e *FileEngine) syncDirFn() func(string) error {
	if e.hooks.syncDir != nil {
		return e.hooks.syncDir
	}
	return syncDir
}

// Close releases the engine's lock and invalidates every handle it handed out.
func (e *FileEngine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	e.closed = true
	if e.lock == nil {
		return nil
	}
	err := e.lock.Close()
	e.lock = nil
	return err
}

// App binds one App namespace after validating the id against the same grammar a
// document name uses.
func (e *FileEngine) App(appID string) (model.DocumentStore, error) {
	if !validComponent(appID) {
		return nil, fmt.Errorf("%w: app id %q", model.ErrDocInvalid, appID)
	}
	return &scopedStore{engine: e, app: appID}, nil
}

// scopedStore is the App-bound handle. It holds no lock of its own: every
// operation serializes on the engine, which is what keeps one writer per engine.
type scopedStore struct {
	engine *FileEngine
	app    string
}

var _ model.DocumentStore = (*scopedStore)(nil)

func (s *scopedStore) Read(ctx context.Context, doc model.DocName) (model.DocRevision, json.RawMessage, error) {
	return s.engine.read(ctx, s.app, string(doc))
}

func (s *scopedStore) Commit(ctx context.Context, doc model.DocName, expected model.DocRevision, payload json.RawMessage) (model.DocRevision, error) {
	return s.engine.commit(ctx, s.app, string(doc), expected, payload)
}

func (e *FileEngine) read(ctx context.Context, app, doc string) (model.DocRevision, json.RawMessage, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return 0, nil, fmt.Errorf("%w: engine closed", model.ErrDocUnavailable)
	}
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if !validComponent(doc) {
		return 0, nil, fmt.Errorf("%w: document name %q", model.ErrDocInvalid, doc)
	}
	appDir := filepath.Join(e.docsDir, diskComponent(app))
	info, err := os.Lstat(appDir)
	switch {
	case os.IsNotExist(err):
		return model.RevisionAbsent, nil, nil
	case err != nil:
		return 0, nil, fmt.Errorf("%w: app directory %q: %v", model.ErrDocUnavailable, app, pathFree(err))
	case info.Mode()&os.ModeSymlink != 0 || !info.IsDir():
		return 0, nil, fmt.Errorf("%w: app directory %q is not a plain directory", model.ErrDocCorrupt, app)
	}
	return readSnapshot(filepath.Join(appDir, diskComponent(doc)+docSuffix), doc)
}

func (e *FileEngine) commit(ctx context.Context, app, doc string, expected model.DocRevision, payload json.RawMessage) (model.DocRevision, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return 0, fmt.Errorf("%w: engine closed", model.ErrDocUnavailable)
	}
	if e.stopped != nil {
		return 0, e.stopped
	}
	// A context cancelled before the sequence starts writes nothing. Once the
	// sequence starts it runs to completion, and a completed sequence reports the
	// new revision even if the caller has given up waiting.
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if !validComponent(doc) {
		return 0, fmt.Errorf("%w: document name %q", model.ErrDocInvalid, doc)
	}
	value, err := normalizePayload(payload)
	if err != nil {
		return 0, err
	}
	appDir, err := e.ensureAppDir(app)
	if err != nil {
		return 0, err
	}
	if e.chainDirty {
		// An earlier creation left the directory chain unconfirmed. The flush
		// is idempotent: complete it now, or this commit must not report
		// durability for state a crash could still lose.
		if err := e.flushChain(appDir); err != nil {
			return 0, fmt.Errorf("%w: complete directory sync for %q: %v", model.ErrDocUnavailable, app, pathFree(err))
		}
		e.chainDirty = false
	}
	docFile := diskComponent(doc) + docSuffix
	current, _, err := readSnapshot(filepath.Join(appDir, docFile), doc)
	if err != nil {
		return 0, err
	}
	if current != expected {
		return 0, &model.DocConflictError{Doc: model.DocName(doc), Expected: expected, Actual: current}
	}

	// A persisted revision is always in [1, max-1], so the next one never wraps
	// into RevisionAbsent.
	next := current + 1
	installed, err := commitFile(appDir, docFile, buildEnvelope(next, value), 0o600, e.hooks)
	if err != nil {
		if installed || errors.Is(err, errRenameUnclear) {
			e.stopped = fmt.Errorf("%w: commit %q: %v", model.ErrDocUnknown, doc, err)
			return 0, e.stopped
		}
		return 0, fmt.Errorf("%w: commit %q: %v", model.ErrDocUnavailable, doc, err)
	}
	return next, nil
}

// ensureAppDir returns the App's namespace directory, creating it on the first
// commit so that a read never creates state. A link or a file where the directory
// belongs is refused rather than followed. A created directory and every level
// holding it, up to the chain's ceiling, are flushed before a document can live
// inside; a flush that fails records the unfinished chain, so a later commit
// cannot report success before completing it.
func (e *FileEngine) ensureAppDir(app string) (string, error) {
	dir := filepath.Join(e.docsDir, diskComponent(app))
	info, err := os.Lstat(dir)
	if os.IsNotExist(err) {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			e.chainDirty = true
			return "", fmt.Errorf("%w: create app directory %q: %v", model.ErrDocUnavailable, app, pathFree(err))
		}
		if err := e.flushChain(dir); err != nil {
			e.chainDirty = true
			return "", fmt.Errorf("%w: sync app directory %q: %v", model.ErrDocUnavailable, app, pathFree(err))
		}
		if info, err = os.Lstat(dir); err != nil {
			return "", fmt.Errorf("%w: app directory %q: %v", model.ErrDocUnavailable, app, pathFree(err))
		}
	} else if err != nil {
		return "", fmt.Errorf("%w: app directory %q: %v", model.ErrDocUnavailable, app, pathFree(err))
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return "", fmt.Errorf("%w: app directory %q is not a plain directory", model.ErrDocCorrupt, app)
	}
	return dir, nil
}

// readSnapshot reads one document file. A missing file is the absent document,
// not an error; anything unreadable or undecodable fails closed instead of being
// re-initialized as empty.
func readSnapshot(path, doc string) (model.DocRevision, json.RawMessage, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	switch {
	case err == nil:
	case os.IsNotExist(err):
		return model.RevisionAbsent, nil, nil
	case errors.Is(err, syscall.ELOOP):
		return 0, nil, fmt.Errorf("%w: document %q resolves through a symlink", model.ErrDocCorrupt, doc)
	default:
		return 0, nil, fmt.Errorf("%w: open document %q: %v", model.ErrDocUnavailable, doc, pathFree(err))
	}
	defer f.Close()
	return readEnvelope(f, doc)
}

func readEnvelope(f *os.File, doc string) (model.DocRevision, json.RawMessage, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, nil, fmt.Errorf("%w: stat document %q: %v", model.ErrDocUnavailable, doc, pathFree(err))
	}
	if !info.Mode().IsRegular() {
		return 0, nil, fmt.Errorf("%w: document %q is not a regular file", model.ErrDocCorrupt, doc)
	}
	limit := int64(model.MaxDocBytes + envelopeSlack)
	if info.Size() > limit {
		return 0, nil, fmt.Errorf("%w: document %q exceeds the size limit", model.ErrDocCorrupt, doc)
	}
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return 0, nil, fmt.Errorf("%w: read document %q: %v", model.ErrDocUnavailable, doc, pathFree(err))
	}
	if int64(len(data)) > limit {
		return 0, nil, fmt.Errorf("%w: document %q exceeds the size limit", model.ErrDocCorrupt, doc)
	}
	rev, payload, err := parseEnvelope(data)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: document %q: %v", model.ErrDocCorrupt, doc, err)
	}
	return rev, payload, nil
}

// parseEnvelope decodes and verifies the persistence envelope: format version,
// revision, checksum, and the App payload as opaque JSON bytes. Anything that
// does not decode or does not verify — bad syntax, an unknown version, an
// unusable revision, a flipped bit — is corruption.
func parseEnvelope(data []byte) (model.DocRevision, json.RawMessage, error) {
	var env struct {
		V       int             `json:"v"`
		Rev     uint64          `json:"rev"`
		Sum     string          `json:"sum"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(data, &env); err != nil {
		return 0, nil, fmt.Errorf("envelope does not decode: %v", err)
	}
	if env.V != envelopeVersion {
		return 0, nil, fmt.Errorf("unknown envelope version %d", env.V)
	}
	if env.Rev == 0 || env.Rev == ^uint64(0) {
		return 0, nil, fmt.Errorf("unusable revision %d", env.Rev)
	}
	if len(env.Payload) == 0 {
		return 0, nil, errors.New("payload missing")
	}
	if env.Sum != envelopeSum(model.DocRevision(env.Rev), env.Payload) {
		return 0, nil, errors.New("envelope checksum mismatch")
	}
	return model.DocRevision(env.Rev), env.Payload, nil
}

// envelopeSum binds the revision to the payload bytes, so neither a flipped
// payload byte nor an edited revision can pass as valid state.
func envelopeSum(rev model.DocRevision, payload []byte) string {
	h := sha256.New()
	h.Write(strconv.AppendUint(nil, uint64(rev), 10))
	h.Write([]byte{0})
	h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}

// buildEnvelope appends the payload verbatim, so the number literals a caller
// committed are the bytes a later read returns; no decode ever touches them.
func buildEnvelope(rev model.DocRevision, payload []byte) []byte {
	env := make([]byte, 0, len(payload)+128)
	env = append(env, `{"v":`...)
	env = strconv.AppendInt(env, envelopeVersion, 10)
	env = append(env, `,"rev":`...)
	env = strconv.AppendUint(env, uint64(rev), 10)
	env = append(env, `,"sum":"`...)
	env = append(env, envelopeSum(rev, payload)...)
	env = append(env, `","payload":`...)
	env = append(env, payload...)
	env = append(env, '}')
	return env
}

// normalizePayload enforces the payload contract: exactly one valid JSON value
// within the size limit. Outer JSON whitespace is trimmed so the bytes a commit
// stores are the bytes a later read returns; everything inside the value is kept
// as literal text.
func normalizePayload(payload json.RawMessage) ([]byte, error) {
	value := bytes.TrimFunc(payload, isJSONSpace)
	if len(value) == 0 || !json.Valid(value) {
		return nil, fmt.Errorf("%w: payload must be a single JSON value", model.ErrDocInvalid)
	}
	if len(value) > model.MaxDocBytes {
		return nil, fmt.Errorf("%w: payload is %d bytes, limit is %d", model.ErrDocInvalid, len(value), model.MaxDocBytes)
	}
	return value, nil
}

func isJSONSpace(r rune) bool {
	return r == ' ' || r == '\t' || r == '\n' || r == '\r'
}

// validComponent accepts the one grammar both namespace components use: an ASCII
// alphanumeric first byte, then alphanumerics, dot, dash or underscore, within
// one path component's length. Rejecting separators and leading dots keeps the
// encoded on-disk mapping stable and traversal-proof by construction.
func validComponent(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for i := range s {
		c := s[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case i > 0 && (c == '.' || c == '-' || c == '_'):
		default:
			return false
		}
	}
	return true
}

// componentEncoding is the on-disk encoding of one namespace component: RFC
// 4648 base32hex of the exact UTF-8 bytes a caller passed, lowercased. It is
// injective, so two logical components share a path only when they are
// byte-equal — names differing only in ASCII case stay distinct files even on
// a case-insensitive filesystem, where the raw names would have aliased onto
// one file. validComponent's 128-byte limit bounds an encoded component to 208
// characters of [0-9a-v], so a document file name stays within one path
// component. Hex would need 256 characters at that limit and overflow it.
var componentEncoding = base32.HexEncoding.WithPadding(base32.NoPadding)

// diskComponent maps one logical App ID or document name to its on-disk path
// component. The mapping is Core-internal: reads, writes and errors always
// speak the logical name, so it never reaches a caller.
func diskComponent(s string) string {
	return strings.ToLower(componentEncoding.EncodeToString([]byte(s)))
}

// requireUnder refuses a target that is not strictly inside limit, so a
// durable directory sync can never walk toward the filesystem root: the only
// directories ever flushed are the target's own levels up to the owner's
// boundary. The check is lexical; requireUnderReal covers the physical paths.
func requireUnder(limit, target string) error {
	rel, err := filepath.Rel(filepath.Clean(limit), filepath.Clean(target))
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return fmt.Errorf("directory %q is not under its durable boundary %q", target, limit)
	}
	return nil
}

// requireUnderReal refuses a target whose resolved physical path is not
// strictly inside the boundary's resolved physical path. Symlinks are
// resolved so a link planted inside the owner's directory cannot open a
// window onto somewhere else. It only reads: a refusal creates nothing.
func requireUnderReal(limit, target string) error {
	limitReal, err := resolveReal(limit)
	if err != nil {
		return fmt.Errorf("resolve durable boundary %q: %w", limit, err)
	}
	targetReal, err := resolveReal(target)
	if err != nil {
		return fmt.Errorf("resolve directory %q: %w", target, err)
	}
	return requireUnder(limitReal, targetReal)
}

// resolveReal returns the physical path of path: every component that exists
// is resolved through symlinks, and trailing components that do not exist yet
// are appended verbatim — they cannot be links, and creating them is exactly
// what the caller is about to do. The walk stops at the filesystem root.
func resolveReal(path string) (string, error) {
	remain := filepath.Clean(path)
	var tail []string
	for {
		resolved, err := filepath.EvalSymlinks(remain)
		if err == nil {
			return filepath.Join(append([]string{resolved}, tail...)...), nil
		}
		if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(remain)
		if parent == remain {
			return filepath.Join(append([]string{remain}, tail...)...), nil
		}
		tail = append([]string{filepath.Base(remain)}, tail...)
		remain = parent
	}
}

// durableCeiling returns the flush chain's top: the lowest directory at or
// above limit that already exists. Levels between it and limit may be created
// by this engine, and the ceiling's own entry must be flushed to make the
// topmost new level durable. The walk is read-only and stops at the root,
// which always exists — never a whole-disk sync, just the one holding level.
func durableCeiling(limit string) (string, error) {
	for d := filepath.Clean(limit); ; {
		switch _, err := os.Lstat(d); {
		case err == nil:
			return d, nil
		case !os.IsNotExist(err):
			return "", fmt.Errorf("stat durable boundary %q: %w", d, err)
		}
		parent := filepath.Dir(d)
		if parent == d {
			return d, nil
		}
		d = parent
	}
}

// requireRealDir refuses a path that is a link or not a directory, so a link
// planted where the engine's own directory belongs is never followed.
func requireRealDir(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("stat %q: %w", path, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%w: %q is not a plain directory", model.ErrDocCorrupt, path)
	}
	return nil
}

// pathFree renders err without any filesystem path: an *os.PathError or
// *os.LinkError carries the physical path — and with it the encoded on-disk
// components — so only the operation and the underlying cause survive.
// Error classification is preserved: the cause stays reachable through
// errors.Is, while the path never reaches a caller.
func pathFree(err error) error {
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return fmt.Errorf("%s: %w", pathErr.Op, pathErr.Err)
	}
	var linkErr *os.LinkError
	if errors.As(err, &linkErr) {
		return fmt.Errorf("%s: %w", linkErr.Op, linkErr.Err)
	}
	return err
}

// CommitFile atomically replaces dir/name with data using the document engine's
// durability sequence: exclusive temp in the same directory, full write, file
// sync, close, rename, parent directory sync. It never retries and never keeps a
// backup. installed is false when the old file is untouched; a non-nil error
// with installed true means the new content is visible but its survival of a
// crash could not be confirmed, so report it as unknown rather than as "not
// committed". The name must be one plain path component.
func CommitFile(dir, name string, data []byte, perm os.FileMode) (installed bool, err error) {
	return commitFile(dir, name, data, perm, commitHooks{})
}

func commitFile(dir, name string, data []byte, perm os.FileMode, h commitHooks) (bool, error) {
	if name == "" || name == "." || name == ".." || filepath.Base(name) != name {
		return false, fmt.Errorf("invalid file name %q", name)
	}
	tmpPath, tmp, err := createTemp(dir, perm)
	if err != nil {
		return false, err
	}
	writeFn := h.write
	if writeFn == nil {
		writeFn = writeFull
	}
	n, werr := writeFn(tmp, data)
	if werr == nil && n != len(data) {
		werr = io.ErrShortWrite
	}
	if werr != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("write temp: %w", pathFree(werr))
	}
	syncFile := h.syncFile
	if syncFile == nil {
		syncFile = (*os.File).Sync
	}
	if err := syncFile(tmp); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("sync temp: %w", pathFree(err))
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("close temp: %w", pathFree(err))
	}
	renameFn := h.rename
	if renameFn == nil {
		renameFn = os.Rename
	}
	if err := renameFn(tmpPath, filepath.Join(dir, name)); err != nil {
		return false, fmt.Errorf("%w: %v", errRenameUnclear, pathFree(err))
	}
	syncDirFn := h.syncDir
	if syncDirFn == nil {
		syncDirFn = syncDir
	}
	if err := syncDirFn(dir); err != nil {
		return true, fmt.Errorf("parent directory sync: %w", pathFree(err))
	}
	return true, nil
}

// createTemp creates an exclusive temp file in dir. It never follows or
// truncates an existing entry.
func createTemp(dir string, perm os.FileMode) (string, *os.File, error) {
	for range 3 {
		name, err := tempName()
		if err != nil {
			return "", nil, fmt.Errorf("create temp file: %w", err)
		}
		path := filepath.Join(dir, name)
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_NOFOLLOW, perm)
		if err == nil {
			return path, f, nil
		}
		if !errors.Is(err, syscall.EEXIST) {
			return "", nil, fmt.Errorf("create temp file: %w", pathFree(err))
		}
	}
	return "", nil, errors.New("create temp file: name collision")
}

func tempName() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("random temp name: %w", err)
	}
	return "t" + hex.EncodeToString(b[:]) + ".tmp", nil
}

// writeFull writes the whole buffer, so a short write is always a failure.
func writeFull(f *os.File, p []byte) (int, error) {
	written := 0
	for written < len(p) {
		n, err := f.Write(p[written:])
		written += n
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil {
			return written, err
		}
		if n == 0 {
			return written, io.ErrShortWrite
		}
	}
	return written, nil
}

// syncDir flushes a directory entry through the directory's own descriptor, so a
// rename that returned is durable and not only cached.
func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

// sweepTemps removes temp files a previous run left behind. It is best effort: a
// remnant is never readable as a document because reads open the exact
// "<doc>.json" name, so failing to clean one costs nothing but a stale file.
func (e *FileEngine) sweepTemps() {
	apps, err := os.ReadDir(e.docsDir)
	if err != nil {
		return
	}
	for _, app := range apps {
		if !app.IsDir() {
			continue
		}
		appDir := filepath.Join(e.docsDir, app.Name())
		names, err := os.ReadDir(appDir)
		if err != nil {
			continue
		}
		for _, name := range names {
			if tempNamePattern.MatchString(name.Name()) {
				_ = os.Remove(filepath.Join(appDir, name.Name()))
			}
		}
	}
}
