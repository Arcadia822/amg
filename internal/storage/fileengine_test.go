package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/arcadia/amg/internal/model"
)

func openTestEngine(t *testing.T) *FileEngine {
	t.Helper()
	return openTestEngineAt(t, filepath.Join(t.TempDir(), "appstate"))
}

func openTestStore(t *testing.T, eng *FileEngine, app string) model.DocumentStore {
	t.Helper()
	store, err := eng.App(app)
	if err != nil {
		t.Fatalf("bind app %q: %v", app, err)
	}
	return store
}

// docPathAt and appDirAt speak the engine's own encoded on-disk mapping: a
// test that inspects or plants files on disk must address the same components
// the engine writes, never the logical names.
func appDirAt(eng *FileEngine, app string) string {
	return filepath.Join(eng.docsDir, diskComponent(app))
}

func docPathAt(eng *FileEngine, app, doc string) string {
	return filepath.Join(appDirAt(eng, app), diskComponent(doc)+docSuffix)
}

func mustCommit(t *testing.T, store model.DocumentStore, doc model.DocName, expected model.DocRevision, payload string) model.DocRevision {
	t.Helper()
	rev, err := store.Commit(context.Background(), doc, expected, json.RawMessage(payload))
	if err != nil {
		t.Fatalf("commit %q at %d: %v", doc, expected, err)
	}
	return rev
}

func mustRead(t *testing.T, store model.DocumentStore, doc model.DocName) (model.DocRevision, string) {
	t.Helper()
	rev, raw, err := store.Read(context.Background(), doc)
	if err != nil {
		t.Fatalf("read %q: %v", doc, err)
	}
	return rev, string(raw)
}

func TestReadAbsentAndCreate(t *testing.T) {
	store := openTestStore(t, openTestEngine(t), "inbox")

	rev, raw, err := store.Read(context.Background(), "settings")
	if err != nil || rev != model.RevisionAbsent || len(raw) != 0 {
		t.Fatalf("absent read = (%d, %q, %v), want (0, empty, nil)", rev, raw, err)
	}
	if got := mustCommit(t, store, "settings", model.RevisionAbsent, `{"theme":"dark"}`); got != 1 {
		t.Fatalf("creation revision = %d, want 1", got)
	}
	if rev, payload := mustRead(t, store, "settings"); rev != 1 || payload != `{"theme":"dark"}` {
		t.Fatalf("read back = (%d, %s)", rev, payload)
	}

	// Creating over an existing document is a conflict carrying the actual revision.
	_, err = store.Commit(context.Background(), "settings", model.RevisionAbsent, json.RawMessage(`{"theme":"light"}`))
	var conflict *model.DocConflictError
	if !errors.As(err, &conflict) || !errors.Is(err, model.ErrDocConflict) {
		t.Fatalf("create over existing = %v, want typed conflict", err)
	}
	if conflict.Doc != "settings" || conflict.Expected != model.RevisionAbsent || conflict.Actual != 1 {
		t.Fatalf("conflict detail = %+v", conflict)
	}
	if _, payload := mustRead(t, store, "settings"); payload != `{"theme":"dark"}` {
		t.Fatalf("conflicting commit changed the document: %s", payload)
	}
}

func TestConcurrentCommitExactlyOneWinner(t *testing.T) {
	store := openTestStore(t, openTestEngine(t), "task")
	base := mustCommit(t, store, "t1", model.RevisionAbsent, `{"n":0}`)

	const writers = 8
	payloads := make([]string, writers)
	for i := range writers {
		payloads[i] = fmt.Sprintf(`{"n":%d}`, i+1)
	}
	results := make([]error, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range writers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, results[i] = store.Commit(context.Background(), "t1", base, json.RawMessage(payloads[i]))
		}(i)
	}
	close(start)
	wg.Wait()

	winner := -1
	for i, err := range results {
		switch {
		case err == nil:
			if winner >= 0 {
				t.Fatalf("writers %d and %d both committed the same revision", winner, i)
			}
			winner = i
		case !errors.Is(err, model.ErrDocConflict):
			t.Fatalf("writer %d = %v, want conflict", i, err)
		}
	}
	if winner < 0 {
		t.Fatal("no writer won the race")
	}
	rev, payload := mustRead(t, store, "t1")
	if rev != base+1 || payload != payloads[winner] {
		t.Fatalf("final state = (%d, %s), want the winner's (%d, %s)", rev, payload, base+1, payloads[winner])
	}
	var conflict *model.DocConflictError
	if !errors.As(results[(winner+1)%writers], &conflict) || conflict.Actual != base+1 {
		t.Fatalf("loser conflict = %+v, want actual %d", conflict, base+1)
	}
}

func TestCrossAppIsolation(t *testing.T) {
	eng := openTestEngine(t)
	inbox := openTestStore(t, eng, "inbox")
	github := openTestStore(t, eng, "github")

	mustCommit(t, inbox, "settings", model.RevisionAbsent, `{"app":"inbox"}`)
	if rev, _ := mustRead(t, github, "settings"); rev != model.RevisionAbsent {
		t.Fatalf("another App saw revision %d of a document it never wrote", rev)
	}
	mustCommit(t, github, "settings", model.RevisionAbsent, `{"app":"github"}`)

	if _, payload := mustRead(t, inbox, "settings"); payload != `{"app":"inbox"}` {
		t.Fatalf("inbox document changed: %s", payload)
	}
	if _, payload := mustRead(t, github, "settings"); payload != `{"app":"github"}` {
		t.Fatalf("github document changed: %s", payload)
	}
	// Revisions are per namespace, not global: inbox's revision cannot write github.
	_, err := github.Commit(context.Background(), "settings", 0, json.RawMessage(`{"app":"stolen"}`))
	if !errors.Is(err, model.ErrDocConflict) {
		t.Fatalf("cross-namespace revision accepted: %v", err)
	}
}

func TestInvalidBindingsAndNames(t *testing.T) {
	eng := openTestEngine(t)
	for _, app := range []string{"", ".", "..", "../escape", "a/b", `a\b`, "a b", ".hidden", "über", strings.Repeat("a", 129)} {
		if _, err := eng.App(app); !errors.Is(err, model.ErrDocInvalid) {
			t.Fatalf("bind app %q = %v, want invalid", app, err)
		}
	}

	store := openTestStore(t, eng, "inbox")
	for _, doc := range []string{"", ".", "..", "../escape", "a/b", `a\b`, "a b", ".hidden", "x\x00y", strings.Repeat("a", 129)} {
		if _, err := store.Commit(context.Background(), model.DocName(doc), model.RevisionAbsent, json.RawMessage(`{}`)); !errors.Is(err, model.ErrDocInvalid) {
			t.Fatalf("commit %q = %v, want invalid", doc, err)
		}
		if _, _, err := store.Read(context.Background(), model.DocName(doc)); !errors.Is(err, model.ErrDocInvalid) {
			t.Fatalf("read %q = %v, want invalid", doc, err)
		}
	}
	if entries, err := os.ReadDir(appDirAt(eng, "inbox")); err == nil && len(entries) != 0 {
		t.Fatalf("rejected names created files: %v", entries)
	}
}

func TestPayloadContract(t *testing.T) {
	store := openTestStore(t, openTestEngine(t), "inbox")
	ctx := context.Background()

	for _, payload := range []string{"", "   ", "{", `{"a":}`, "1 2", "nul"} {
		if _, err := store.Commit(ctx, "doc", model.RevisionAbsent, json.RawMessage(payload)); !errors.Is(err, model.ErrDocInvalid) {
			t.Fatalf("payload %q = %v, want invalid", payload, err)
		}
	}
	oversize := `"` + strings.Repeat("a", model.MaxDocBytes) + `"`
	if _, err := store.Commit(ctx, "doc", model.RevisionAbsent, json.RawMessage(oversize)); !errors.Is(err, model.ErrDocInvalid) {
		t.Fatalf("oversized payload = %v, want invalid", err)
	}

	// Exactly at the limit is accepted.
	exact := `"` + strings.Repeat("a", model.MaxDocBytes-2) + `"`
	rev := mustCommit(t, store, "doc", model.RevisionAbsent, exact)
	if _, payload := mustRead(t, store, "doc"); payload != exact {
		t.Fatalf("at-limit payload did not roundtrip")
	}

	// Outer JSON whitespace is normalized; the value's own text is preserved.
	mustCommit(t, store, "doc", rev, "\n\t {\"a\": 1, \"b\": [2, 3]} \r\n")
	if _, payload := mustRead(t, store, "doc"); payload != `{"a": 1, "b": [2, 3]}` {
		t.Fatalf("normalized payload = %q", payload)
	}
	if _, err := store.Commit(ctx, "doc", rev+1, json.RawMessage("{")); !errors.Is(err, model.ErrDocInvalid) {
		t.Fatalf("invalid payload over a live document = %v, want invalid", err)
	}
	if _, payload := mustRead(t, store, "doc"); payload != `{"a": 1, "b": [2, 3]}` {
		t.Fatalf("rejected payload replaced the document: %s", payload)
	}
}

func TestBigNumberBytesPreserved(t *testing.T) {
	eng := openTestEngine(t)
	store := openTestStore(t, eng, "task")
	payload := `{"n":123456789012345678901234567890123456789,"precise":3.14159265358979323846264338327950288,"neg":-98765432109876543210}`
	mustCommit(t, store, "t1", model.RevisionAbsent, payload)

	rev, got := mustRead(t, store, "t1")
	if rev != 1 || got != payload {
		t.Fatalf("roundtrip = (%d, %q), want the committed bytes", rev, got)
	}
	raw, err := os.ReadFile(docPathAt(eng, "task", "t1"))
	if err != nil {
		t.Fatalf("read persisted envelope: %v", err)
	}
	if !bytes.Contains(raw, []byte(`123456789012345678901234567890123456789`)) {
		t.Fatalf("persisted envelope lost the literal digits: %s", raw)
	}
}

func TestCorruptStateFailsClosed(t *testing.T) {
	eng := openTestEngine(t)
	store := openTestStore(t, eng, "inbox")
	mustCommit(t, store, "doc", model.RevisionAbsent, `{"v":1}`)
	path := docPathAt(eng, "inbox", "doc")
	original, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read envelope: %v", err)
	}

	cases := map[string][]byte{
		"truncated":       original[:len(original)/2],
		"flipped payload": bytes.Replace(original, []byte(`{"v":1}`), []byte(`{"v":2}`), 1),
		"edited revision": bytes.Replace(original, []byte(`"rev":1`), []byte(`"rev":2`), 1),
	}
	for name, content := range cases {
		if bytes.Equal(content, original) {
			t.Fatalf("%s: corruption case did not change the file", name)
		}
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatalf("%s: write corrupt state: %v", name, err)
		}
		assertFailsClosed(t, store, path, content, name)
	}

	// A .bak holding plausible state is never consulted or replayed.
	if err := os.WriteFile(path+".bak", buildEnvelope(1, []byte(`{"stale":true}`)), 0o600); err != nil {
		t.Fatalf("write bak: %v", err)
	}
	corrupt := original[:len(original)/2]
	if err := os.WriteFile(path, corrupt, 0o600); err != nil {
		t.Fatalf("write corrupt state: %v", err)
	}
	assertFailsClosed(t, store, path, corrupt, "with backup present")

	// An unknown envelope version is reported explicitly, not guessed.
	unknown := []byte(`{"v":2,"rev":1,"sum":"00","payload":{"a":1}}`)
	if err := os.WriteFile(path, unknown, 0o600); err != nil {
		t.Fatalf("write unknown version: %v", err)
	}
	_, _, err = store.Read(context.Background(), "doc")
	if !errors.Is(err, model.ErrDocCorrupt) || !strings.Contains(err.Error(), "unknown envelope version 2") {
		t.Fatalf("unknown version read = %v, want explicit corrupt error", err)
	}
	if _, err := store.Commit(context.Background(), "doc", model.RevisionAbsent, json.RawMessage(`{}`)); !errors.Is(err, model.ErrDocCorrupt) {
		t.Fatalf("commit over unknown version = %v, want corrupt", err)
	}
}

func assertFailsClosed(t *testing.T, store model.DocumentStore, path string, content []byte, name string) {
	t.Helper()
	ctx := context.Background()
	for _, expected := range []model.DocRevision{model.RevisionAbsent, 1, 7} {
		if _, err := store.Commit(ctx, "doc", expected, json.RawMessage(`{"overwrite":true}`)); !errors.Is(err, model.ErrDocCorrupt) {
			t.Fatalf("%s: commit at %d = %v, want corrupt", name, expected, err)
		}
	}
	rev, raw, err := store.Read(ctx, "doc")
	if !errors.Is(err, model.ErrDocCorrupt) || rev != 0 || raw != nil {
		t.Fatalf("%s: read = (%d, %q, %v), want fail-closed corrupt", name, rev, raw, err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%s: read back: %v", name, err)
	}
	if !bytes.Equal(after, content) {
		t.Fatalf("%s: corrupt state was rewritten instead of left for a human", name)
	}
}

func TestSymlinkNotFollowed(t *testing.T) {
	root := t.TempDir()
	eng := openTestEngineAt(t, filepath.Join(root, "appstate"))
	store := openTestStore(t, eng, "inbox")
	mustCommit(t, store, "seed", model.RevisionAbsent, `{"seed":true}`)

	outside := filepath.Join(root, "outside.txt")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatalf("write outside file: %v", err)
	}
	docPath := docPathAt(eng, "inbox", "doc")
	if err := os.Symlink(outside, docPath); err != nil {
		t.Fatalf("plant symlink: %v", err)
	}
	if _, _, err := store.Read(context.Background(), "doc"); !errors.Is(err, model.ErrDocCorrupt) {
		t.Fatalf("read through symlink = %v, want corrupt", err)
	}
	if _, err := store.Commit(context.Background(), "doc", model.RevisionAbsent, json.RawMessage(`{"x":1}`)); !errors.Is(err, model.ErrDocCorrupt) {
		t.Fatalf("commit over symlink = %v, want corrupt", err)
	}
	if data, err := os.ReadFile(outside); err != nil || string(data) != "secret" {
		t.Fatalf("write escaped through the symlink: %q, %v", data, err)
	}

	outsideDir := filepath.Join(root, "outside-dir")
	if err := os.MkdirAll(outsideDir, 0o700); err != nil {
		t.Fatalf("create outside dir: %v", err)
	}
	if err := os.Symlink(outsideDir, appDirAt(eng, "github")); err != nil {
		t.Fatalf("plant app symlink: %v", err)
	}
	github := openTestStore(t, eng, "github")
	if _, err := github.Commit(context.Background(), "doc", model.RevisionAbsent, json.RawMessage(`{"x":1}`)); !errors.Is(err, model.ErrDocCorrupt) {
		t.Fatalf("commit through linked app dir = %v, want corrupt", err)
	}
	if _, _, err := github.Read(context.Background(), "doc"); !errors.Is(err, model.ErrDocCorrupt) {
		t.Fatalf("read through linked app dir = %v, want corrupt", err)
	}
	if entries, err := os.ReadDir(outsideDir); err != nil || len(entries) != 0 {
		t.Fatalf("linked directory outside the engine was written: %v, %v", entries, err)
	}
}

func TestTempRemnantSweptAndNeverReadable(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "appstate")
	eng, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	store := openTestStore(t, eng, "inbox")
	mustCommit(t, store, "doc", model.RevisionAbsent, `{"v":1}`)
	rev := mustCommit(t, store, "doc", 1, `{"v":2}`)
	if err := eng.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}

	appDir := filepath.Join(dir, docsDirName, diskComponent("inbox"))
	remnant := filepath.Join(appDir, "t"+strings.Repeat("0", 32)+".tmp")
	if err := os.WriteFile(remnant, buildEnvelope(3, []byte(`{"v":3}`))[:20], 0o600); err != nil {
		t.Fatalf("write remnant: %v", err)
	}
	foreign := filepath.Join(appDir, "leftover.tmp")
	if err := os.WriteFile(foreign, []byte("x"), 0o600); err != nil {
		t.Fatalf("write foreign file: %v", err)
	}

	reopened, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("reopen engine: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if _, err := os.Stat(remnant); !os.IsNotExist(err) {
		t.Fatalf("temp remnant survived reopen: %v", err)
	}
	if _, err := os.Stat(foreign); err != nil {
		t.Fatalf("a file the engine never wrote was removed: %v", err)
	}
	if gotRev, payload := mustRead(t, openTestStore(t, reopened, "inbox"), "doc"); gotRev != rev || payload != `{"v":2}` {
		t.Fatalf("remnant was read as the document: (%d, %s)", gotRev, payload)
	}
}

func TestWriteAndSyncFailuresKeepOldDocument(t *testing.T) {
	eng := openTestEngine(t)
	store := openTestStore(t, eng, "inbox")
	rev := mustCommit(t, store, "doc", model.RevisionAbsent, `{"v":1}`)
	docPath := docPathAt(eng, "inbox", "doc")
	before, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("read document: %v", err)
	}

	eng.hooks.write = func(f *os.File, p []byte) (int, error) { return len(p) / 2, syscall.EIO }
	_, err = store.Commit(context.Background(), "doc", rev, json.RawMessage(`{"v":2}`))
	if !errors.Is(err, model.ErrDocUnavailable) {
		t.Fatalf("write failure = %v, want unavailable", err)
	}
	eng.hooks.write = nil

	eng.hooks.syncFile = func(*os.File) error { return syscall.EIO }
	_, err = store.Commit(context.Background(), "doc", rev, json.RawMessage(`{"v":2}`))
	if !errors.Is(err, model.ErrDocUnavailable) {
		t.Fatalf("file sync failure = %v, want unavailable", err)
	}
	eng.hooks.syncFile = nil

	after, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("read document after failures: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatalf("a failed pre-rename commit changed the document")
	}
	if entries, err := os.ReadDir(filepath.Dir(docPath)); err != nil || len(entries) != 1 {
		t.Fatalf("failed commits left temp files behind: %v, %v", entries, err)
	}

	// The engine was never poisoned: the same expected revision still commits.
	if got := mustCommit(t, store, "doc", rev, `{"v":2}`); got != rev+1 {
		t.Fatalf("retry revision = %d, want %d", got, rev+1)
	}
}

func TestRenameFailureStopsWritesUntilReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "appstate")
	eng, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	store := openTestStore(t, eng, "inbox")
	rev := mustCommit(t, store, "doc", model.RevisionAbsent, `{"v":1}`)
	docPath := docPathAt(eng, "inbox", "doc")
	before, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("read document: %v", err)
	}

	eng.hooks.rename = func(string, string) error { return syscall.EIO }
	_, err = store.Commit(context.Background(), "doc", rev, json.RawMessage(`{"v":2}`))
	if !errors.Is(err, model.ErrDocUnknown) {
		t.Fatalf("rename failure = %v, want unknown", err)
	}
	// The rename did not happen, and the engine must not write over the unknown result.
	for range 2 {
		if _, err := store.Commit(context.Background(), "doc", rev, json.RawMessage(`{"v":2}`)); !errors.Is(err, model.ErrDocUnknown) {
			t.Fatalf("commit after unknown result = %v, want the recorded unknown", err)
		}
	}
	if after, err := os.ReadFile(docPath); err != nil || !bytes.Equal(before, after) {
		t.Fatalf("a stopped engine overwrote the document: %v", err)
	}
	eng.hooks.rename = nil
	if err := eng.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}

	reopened, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("reopen engine: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	store = openTestStore(t, reopened, "inbox")
	if gotRev, payload := mustRead(t, store, "doc"); gotRev != rev || payload != `{"v":1}` {
		t.Fatalf("reopened state = (%d, %s), want the old snapshot", gotRev, payload)
	}
	if entries, err := os.ReadDir(filepath.Dir(docPath)); err != nil || len(entries) != 1 {
		t.Fatalf("reopen did not sweep the leftover temp: %v, %v", entries, err)
	}
	if got := mustCommit(t, store, "doc", rev, `{"v":2}`); got != rev+1 {
		t.Fatalf("retry after reopen = %d, want %d", got, rev+1)
	}
}

func TestDirSyncFailureUnknownThenReopenVerifies(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "appstate")
	eng, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	store := openTestStore(t, eng, "inbox")
	rev := mustCommit(t, store, "doc", model.RevisionAbsent, `{"v":1}`)

	eng.hooks.syncDir = func(string) error { return syscall.EIO }
	_, err = store.Commit(context.Background(), "doc", rev, json.RawMessage(`{"v":2}`))
	if !errors.Is(err, model.ErrDocUnknown) {
		t.Fatalf("directory sync failure = %v, want unknown", err)
	}
	eng.hooks.syncDir = nil

	// The rename happened; the engine stays stopped and cannot write again.
	if _, err := store.Commit(context.Background(), "doc", rev, json.RawMessage(`{"v":2}`)); !errors.Is(err, model.ErrDocUnknown) {
		t.Fatalf("commit after unknown = %v, want unknown", err)
	}
	docPath := docPathAt(eng, "inbox", "doc")
	installed, err := os.ReadFile(docPath)
	if err != nil {
		t.Fatalf("read installed document: %v", err)
	}
	if !bytes.Contains(installed, []byte(`{"v":2}`)) {
		t.Fatalf("the rename did not install the new snapshot: %s", installed)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}

	// A reopen re-reads the revision: the commit did land.
	reopened, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("reopen engine: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	store = openTestStore(t, reopened, "inbox")
	if gotRev, payload := mustRead(t, store, "doc"); gotRev != rev+1 || payload != `{"v":2}` {
		t.Fatalf("reopen verification = (%d, %s), want the new revision", gotRev, payload)
	}
	if got := mustCommit(t, store, "doc", rev+1, `{"v":3}`); got != rev+2 {
		t.Fatalf("commit after reopen = %d, want %d", got, rev+2)
	}
}

func TestCancelSemantics(t *testing.T) {
	eng := openTestEngine(t)
	store := openTestStore(t, eng, "inbox")

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := store.Read(cancelled, "doc"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled read = %v, want context.Canceled", err)
	}
	if _, err := store.Commit(cancelled, "doc", model.RevisionAbsent, json.RawMessage(`{}`)); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled commit = %v, want context.Canceled", err)
	}
	if rev, _ := mustRead(t, store, "doc"); rev != model.RevisionAbsent {
		t.Fatalf("a cancelled commit wrote revision %d", rev)
	}

	// A sequence that already started runs to completion and reports success.
	ctx, cancelMid := context.WithCancel(context.Background())
	eng.hooks.write = func(f *os.File, p []byte) (int, error) {
		cancelMid()
		return writeFull(f, p)
	}
	rev, err := store.Commit(ctx, "doc", model.RevisionAbsent, json.RawMessage(`{"v":1}`))
	if err != nil || rev != 1 {
		t.Fatalf("commit cancelled mid-sequence = (%d, %v), want committed", rev, err)
	}
}

func TestDualOpenRejected(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "appstate")
	first, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	if _, err := OpenFileEngine(dir, filepath.Dir(dir)); !errors.Is(err, ErrEngineLocked) {
		t.Fatalf("second open = %v, want ErrEngineLocked", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}
	second, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("open after close: %v", err)
	}
	if err := second.Close(); err != nil {
		t.Fatalf("close reopened engine: %v", err)
	}
}

func TestOpenRefusesSymlinkedDirectories(t *testing.T) {
	root := t.TempDir()
	realDir := filepath.Join(root, "real")
	if err := os.MkdirAll(realDir, 0o700); err != nil {
		t.Fatalf("create real dir: %v", err)
	}
	link := filepath.Join(root, "link")
	if err := os.Symlink(realDir, link); err != nil {
		t.Fatalf("plant symlink: %v", err)
	}
	if _, err := OpenFileEngine(link, filepath.Dir(link)); !errors.Is(err, model.ErrDocCorrupt) {
		t.Fatalf("open symlinked engine dir = %v, want corrupt", err)
	}

	engDir := filepath.Join(root, "appstate")
	if err := os.MkdirAll(engDir, 0o700); err != nil {
		t.Fatalf("create engine dir: %v", err)
	}
	if err := os.Symlink(realDir, filepath.Join(engDir, docsDirName)); err != nil {
		t.Fatalf("plant docs symlink: %v", err)
	}
	if _, err := OpenFileEngine(engDir, filepath.Dir(engDir)); !errors.Is(err, model.ErrDocCorrupt) {
		t.Fatalf("open symlinked docs dir = %v, want corrupt", err)
	}
}

func TestCommitFileHelper(t *testing.T) {
	dir := t.TempDir()
	if installed, err := CommitFile(dir, "vault.json", []byte(`{"k":1}`), 0o600); err != nil || !installed {
		t.Fatalf("first commit = (%v, %v)", installed, err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "vault.json")); err != nil || string(data) != `{"k":1}` {
		t.Fatalf("read back = %q, %v", data, err)
	}
	if installed, err := CommitFile(dir, "vault.json", []byte(`{"k":2}`), 0o600); err != nil || !installed {
		t.Fatalf("second commit = (%v, %v)", installed, err)
	}
	if data, err := os.ReadFile(filepath.Join(dir, "vault.json")); err != nil || string(data) != `{"k":2}` {
		t.Fatalf("read back = %q, %v", data, err)
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
		t.Fatalf("commit left extra files: %v, %v", entries, err)
	}
	for _, name := range []string{"", ".", "..", "a/b"} {
		if _, err := CommitFile(dir, name, []byte("x"), 0o600); err == nil {
			t.Fatalf("CommitFile accepted name %q", name)
		}
	}
}

func openTestEngineAt(t *testing.T, dir string) *FileEngine {
	t.Helper()
	eng, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	return eng
}

// TestDistinctCaseNamesIsolated pins the consumer-visible isolation of names
// that differ only in ASCII case. Logical names stay case-sensitive; on disk
// they must never resolve onto one file, on any filesystem this engine runs on.
func TestDistinctCaseNamesIsolated(t *testing.T) {
	eng := openTestEngine(t)
	lower := openTestStore(t, eng, "inbox")
	upper := openTestStore(t, eng, "INBOX")

	mustCommit(t, lower, "settings", model.RevisionAbsent, `{"ns":"lower"}`)
	if rev, _ := mustRead(t, upper, "settings"); rev != model.RevisionAbsent {
		t.Fatalf("a case-different App saw revision %d of a document it never wrote", rev)
	}
	mustCommit(t, upper, "settings", model.RevisionAbsent, `{"ns":"upper"}`)
	if rev, _ := mustRead(t, lower, "SETTINGS"); rev != model.RevisionAbsent {
		t.Fatalf("a case-different document resolved onto another document at revision %d", rev)
	}
	mustCommit(t, lower, "SETTINGS", model.RevisionAbsent, `{"doc":"upper-case"}`)

	for doc, want := range map[model.DocName]string{
		"settings": `{"ns":"lower"}`,
		"SETTINGS": `{"doc":"upper-case"}`,
	} {
		if _, payload := mustRead(t, lower, doc); payload != want {
			t.Fatalf("lower App document %q = %s, want %s", doc, payload, want)
		}
	}
	if _, payload := mustRead(t, upper, "settings"); payload != `{"ns":"upper"}` {
		t.Fatalf("upper App document changed: %s", payload)
	}

	// Revisions stay per namespace even between case-different names: a commit
	// through one handle can never overwrite through the other.
	if got := mustCommit(t, lower, "settings", 1, `{"ns":"lower-2"}`); got != 2 {
		t.Fatalf("second revision = %d, want 2", got)
	}
	if _, payload := mustRead(t, upper, "settings"); payload != `{"ns":"upper"}` {
		t.Fatalf("a case-different commit leaked across namespaces: %s", payload)
	}
}

// TestLongMixedCaseNamesSurviveReopen exercises the grammar's longest
// components end to end: the encoded mapping must keep one path component per
// document on disk and still round-trip through a reopen.
func TestLongMixedCaseNamesSurviveReopen(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "appstate")
	app := strings.Repeat("aB", 64)
	doc := model.DocName(strings.Repeat("cD", 64))
	if len(app) != 128 || len(doc) != 128 {
		t.Fatalf("fixture lengths = (%d, %d), want the grammar's 128-byte limit", len(app), len(doc))
	}
	eng, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	store := openTestStore(t, eng, app)
	mustCommit(t, store, doc, model.RevisionAbsent, `{"v":1}`)
	if err := eng.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}

	reopened, err := OpenFileEngine(dir, filepath.Dir(dir))
	if err != nil {
		t.Fatalf("reopen engine: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if gotRev, payload := mustRead(t, openTestStore(t, reopened, app), doc); gotRev != 1 || payload != `{"v":1}` {
		t.Fatalf("reopened long-name state = (%d, %s)", gotRev, payload)
	}
}

// syncRecorder observes the real directory flushes of the operations under
// test: it records every path and then delegates to the real syncDir, so the
// proof is the actual durability chain, not a string expectation.
func syncRecorder(into *[]string) func(string) error {
	return func(p string) error {
		*into = append(*into, p)
		return syncDir(p)
	}
}

// TestOpenFlushesCreatedParentChain proves that opening a fresh engine
// durably creates the whole namespace chain: the docs directory, the engine
// directory holding it, the not-yet-existing owner's data directory, its
// not-yet-existing parent, and the existing root that holds them all.
func TestOpenFlushesCreatedParentChain(t *testing.T) {
	root := t.TempDir()
	limit := filepath.Join(root, "mk1", "mk2")
	dir := filepath.Join(limit, "appstate")
	var synced []string
	eng, err := openFileEngine(dir, limit, commitHooks{syncDir: syncRecorder(&synced)})
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	for _, p := range []string{filepath.Join(dir, docsDirName), dir, limit, filepath.Join(root, "mk1"), root} {
		if !slices.Contains(synced, p) {
			t.Fatalf("open never flushed %q; flushed %v", p, synced)
		}
	}
}

// TestFirstCommitFlushesCreatedParentChain proves the first commit's namespace
// creation flushes the new directory and every level holding it up to the
// owner's boundary, through real delegated syncs.
func TestFirstCommitFlushesCreatedParentChain(t *testing.T) {
	root := t.TempDir()
	limit := filepath.Join(root, "data")
	eng, err := openFileEngine(filepath.Join(limit, "appstate"), limit, commitHooks{})
	if err != nil {
		t.Fatalf("open engine: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })

	var synced []string
	eng.hooks.syncDir = syncRecorder(&synced)
	store := openTestStore(t, eng, "case")
	mustCommit(t, store, "doc", model.RevisionAbsent, `{"v":1}`)

	for _, p := range []string{appDirAt(eng, "case"), eng.docsDir, eng.dir, limit, root} {
		if !slices.Contains(synced, p) {
			t.Fatalf("first commit never flushed %q; flushed %v", p, synced)
		}
	}
	if gotRev, payload := mustRead(t, store, "doc"); gotRev != 1 || payload != `{"v":1}` {
		t.Fatalf("state after the observed commit = (%d, %s)", gotRev, payload)
	}
}

// TestNamespaceCreationFlushFailureNotSuccessNoPoison injects a failing flush
// at namespace creation: the commit must not report success, the document must
// stay absent, a retry under the same fault must fail again, and the healed
// retry must complete the interrupted flush chain before it may succeed.
func TestNamespaceCreationFlushFailureNotSuccessNoPoison(t *testing.T) {
	eng := openTestEngine(t)
	store := openTestStore(t, eng, "case")

	// Fail one level in: the namespace directory exists afterwards, but the
	// chain that makes it — and everything holding it — durable was not
	// confirmed.
	eng.hooks.syncDir = func(p string) error {
		if p == eng.docsDir {
			return syscall.EIO
		}
		return syncDir(p)
	}
	_, err := store.Commit(context.Background(), "doc", model.RevisionAbsent, json.RawMessage(`{"v":1}`))
	if !errors.Is(err, model.ErrDocUnavailable) {
		t.Fatalf("namespace flush failure = %v, want unavailable, not success", err)
	}
	if rev, _ := mustRead(t, store, "doc"); rev != model.RevisionAbsent {
		t.Fatalf("failed creation reported revision %d", rev)
	}
	// With the fault still present, a retry must fail again — never a
	// premature success over an unconfirmed chain.
	if _, err := store.Commit(context.Background(), "doc", model.RevisionAbsent, json.RawMessage(`{"v":1}`)); !errors.Is(err, model.ErrDocUnavailable) {
		t.Fatalf("retry under the same fault = %v, want unavailable", err)
	}
	if rev, _ := mustRead(t, store, "doc"); rev != model.RevisionAbsent {
		t.Fatalf("refused retry reported revision %d", rev)
	}

	// Healed: the retry must complete every level the failed attempt left
	// unflushed — the namespace directory, docs, the engine directory and the
	// owner's data directory — before it reports the new revision.
	var synced []string
	eng.hooks.syncDir = syncRecorder(&synced)
	if got := mustCommit(t, store, "doc", model.RevisionAbsent, `{"v":1}`); got != 1 {
		t.Fatalf("commit after the healed flush = %d, want 1", got)
	}
	for _, p := range []string{appDirAt(eng, "case"), eng.docsDir, eng.dir, filepath.Dir(eng.dir)} {
		if !slices.Contains(synced, p) {
			t.Fatalf("healed retry never completed the flush of %q; flushed %v", p, synced)
		}
	}
}

// TestOpenFlushFailureRefusesEngineAndReleasesLock injects a failing flush at
// open: the open must refuse rather than report a durable state it cannot
// prove, and the refusal must leave no lock behind.
func TestOpenFlushFailureRefusesEngineAndReleasesLock(t *testing.T) {
	root := t.TempDir()
	limit := filepath.Join(root, "data")
	dir := filepath.Join(limit, "appstate")
	if _, err := openFileEngine(dir, limit, commitHooks{syncDir: func(string) error { return syscall.EIO }}); err == nil {
		t.Fatal("open with a failing namespace flush succeeded")
	}
	eng, err := openFileEngine(dir, limit, commitHooks{})
	if err != nil {
		t.Fatalf("reopen after the refused open = %v, want the lock released", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}
}

// TestEngineRefusesDurableBoundaryOutsideOwner pins the boundary itself: an
// engine directory outside the owner's data directory is refused before
// anything is created, so the flush chain can never walk toward the
// filesystem root.
func TestEngineRefusesDurableBoundaryOutsideOwner(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "appstate")
	if _, err := OpenFileEngine(dir, filepath.Join(root, "elsewhere")); err == nil {
		t.Fatal("engine opened with its directory outside the durable boundary")
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("the refused open created the engine directory: %v", err)
	}
	eng, err := OpenFileEngine(dir, root)
	if err != nil {
		t.Fatalf("open with the real owner boundary = %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}
}

// TestOpenRefusesLinkResolvingOutsideBoundary pins the physical boundary: an
// engine directory whose path resolves through a link to somewhere outside the
// owner's data directory is refused before anything is created anywhere —
// neither at the physical target nor along the link.
func TestOpenRefusesLinkResolvingOutsideBoundary(t *testing.T) {
	host := t.TempDir()
	external := t.TempDir()
	limit := filepath.Join(host, "data")
	if err := os.MkdirAll(limit, 0o700); err != nil {
		t.Fatalf("create owner data dir: %v", err)
	}
	if err := os.Symlink(external, filepath.Join(limit, "link")); err != nil {
		t.Fatalf("plant boundary link: %v", err)
	}

	if _, err := OpenFileEngine(filepath.Join(limit, "link", "appstate"), limit); err == nil {
		t.Fatal("engine opened through a link that resolves outside the boundary")
	}
	if _, err := os.Stat(filepath.Join(external, "appstate")); !os.IsNotExist(err) {
		t.Fatalf("the refused open created state outside the boundary: %v", err)
	}
	if _, err := os.Stat(filepath.Join(limit, "link", "appstate")); !os.IsNotExist(err) {
		t.Fatalf("the refused open created state through the link: %v", err)
	}
	// The owner's own directory still opens normally.
	eng, err := OpenFileEngine(filepath.Join(limit, "appstate"), limit)
	if err != nil {
		t.Fatalf("open inside the real boundary = %v", err)
	}
	if err := eng.Close(); err != nil {
		t.Fatalf("close engine: %v", err)
	}
}

// TestErrorsSpeakOnlyLogicalNames pins the caller-facing error surface: when
// the App directory itself faults, Read and Commit keep their error kind and
// name the cause, but the message carries only logical names — never the
// physical path or the encoded components this package writes.
func TestErrorsSpeakOnlyLogicalNames(t *testing.T) {
	eng := openTestEngineAt(t, filepath.Join(t.TempDir(), "appstate"))
	store := openTestStore(t, eng, "inbox")
	mustCommit(t, store, "doc", model.RevisionAbsent, `{"v":1}`)

	appDir := appDirAt(eng, "inbox")
	if err := os.Chmod(appDir, 0o000); err != nil {
		t.Fatalf("seal app directory: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(appDir, 0o700) })

	check := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, model.ErrDocUnavailable) {
			t.Fatalf("%s error = %v, want the unavailable classification", what, err)
		}
		msg := err.Error()
		if !strings.Contains(msg, "permission denied") {
			t.Fatalf("%s error dropped its cause: %s", what, msg)
		}
		if !strings.Contains(msg, `"doc"`) {
			t.Fatalf("%s error does not name the document logically: %s", what, msg)
		}
		for _, leaked := range []string{eng.dir, appDir, diskComponent("inbox"), diskComponent("doc")} {
			if strings.Contains(msg, leaked) {
				t.Fatalf("%s error leaked %q: %s", what, leaked, msg)
			}
		}
	}

	if _, _, err := store.Read(context.Background(), "doc"); err == nil {
		t.Fatal("read succeeded inside a sealed App directory")
	} else {
		check("read", err)
	}
	if _, err := store.Commit(context.Background(), "doc", 1, json.RawMessage(`{"v":2}`)); err == nil {
		t.Fatal("commit succeeded inside a sealed App directory")
	} else {
		check("commit", err)
	}
}

// TestFailedOpenKeepsAncestorObligation pins the other half of the flush
// range: an open that creates mk1/mk2/data/appstate/docs and then fails at the
// docs flush must not let a later open shrink the range to the directories the
// failed attempt left behind. The retry has to flush the whole chain — the
// levels the failed attempt created and the root that already existed — before
// it reports ready.
func TestFailedOpenKeepsAncestorObligation(t *testing.T) {
	root := t.TempDir()
	limit := filepath.Join(root, "mk1", "mk2")
	dir := filepath.Join(limit, "appstate")
	docsDir := filepath.Join(dir, docsDirName)

	faulty := commitHooks{syncDir: func(p string) error {
		if p == docsDir {
			return syscall.EIO
		}
		return syncDir(p)
	}}
	if _, err := openFileEngine(dir, limit, faulty); err == nil {
		t.Fatal("open with a failing docs flush succeeded")
	}
	// The same fault must keep failing: never a success that hides the
	// unflushed ancestors.
	if _, err := openFileEngine(dir, limit, faulty); err == nil {
		t.Fatal("second open under the same fault succeeded")
	}
	// The failed attempts left the directory tree behind; the obligation to
	// flush the chain that holds it is recorded on disk.
	for _, p := range []string{dir, docsDir} {
		if info, err := os.Stat(p); err != nil || !info.IsDir() {
			t.Fatalf("failed open did not leave %q for the retry: %v, %v", p, info, err)
		}
	}

	var synced []string
	eng, err := openFileEngine(dir, limit, commitHooks{syncDir: syncRecorder(&synced)})
	if err != nil {
		t.Fatalf("reopen after the fault was removed: %v", err)
	}
	t.Cleanup(func() { _ = eng.Close() })
	for _, p := range []string{docsDir, dir, limit, filepath.Join(root, "mk1"), root} {
		if !slices.Contains(synced, p) {
			t.Fatalf("reopened engine never flushed %q; flushed %v", p, synced)
		}
	}
	store := openTestStore(t, eng, "case")
	if got := mustCommit(t, store, "doc", model.RevisionAbsent, `{"v":1}`); got != 1 {
		t.Fatalf("commit after the repaired open = %d, want 1", got)
	}
}
