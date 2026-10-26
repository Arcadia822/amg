package core

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/storage"
)

func TestAppStoreRoundTripAcrossRestart(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	svc, err := New(ctx, Options{DataDir: dir})
	if err != nil {
		t.Fatalf("start service: %v", err)
	}
	store, err := svc.AppStore("inbox")
	if err != nil {
		t.Fatalf("bind app store: %v", err)
	}
	rev, raw, err := store.Read(ctx, "settings")
	if err != nil || rev != model.RevisionAbsent || len(raw) != 0 {
		t.Fatalf("absent read = (%d, %q, %v)", rev, raw, err)
	}
	if _, err := store.Commit(ctx, "settings", model.RevisionAbsent, json.RawMessage(`{"theme":"dark"}`)); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("close service: %v", err)
	}

	restarted, err := New(ctx, Options{DataDir: dir})
	if err != nil {
		t.Fatalf("restart service: %v", err)
	}
	defer restarted.Close()
	reopened, err := restarted.AppStore("inbox")
	if err != nil {
		t.Fatalf("bind app store after restart: %v", err)
	}
	rev, raw, err = reopened.Read(ctx, "settings")
	if err != nil || rev != 1 || string(raw) != `{"theme":"dark"}` {
		t.Fatalf("recovered state = (%d, %q, %v)", rev, raw, err)
	}
}

// TestAppStoreSecondServiceRefusedOnSameDataDir pins the exclusive engine lock:
// a second Core on one data dir is refused and the running one keeps serving.
func TestAppStoreSecondServiceRefusedOnSameDataDir(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	first, err := New(ctx, Options{DataDir: dir})
	if err != nil {
		t.Fatalf("start first service: %v", err)
	}
	defer first.Close()

	if _, err := New(ctx, Options{DataDir: dir}); !errors.Is(err, storage.ErrEngineLocked) {
		t.Fatalf("second service on one data dir = %v, want ErrEngineLocked", err)
	}

	store, err := first.AppStore("inbox")
	if err != nil {
		t.Fatalf("first service lost its store: %v", err)
	}
	if _, err := store.Commit(ctx, "settings", model.RevisionAbsent, json.RawMessage(`{"ok":true}`)); err != nil {
		t.Fatalf("first service commit after the refused start: %v", err)
	}
}

func TestAppStoreAfterClose(t *testing.T) {
	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("start service: %v", err)
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("close service: %v", err)
	}
	if _, err := svc.AppStore("inbox"); !errors.Is(err, ErrClosed) {
		t.Fatalf("AppStore after Close = %v, want ErrClosed", err)
	}
}

func TestAppStoreRejectsInvalidAppID(t *testing.T) {
	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("start service: %v", err)
	}
	defer svc.Close()
	for _, app := range []string{"", "..", "../escape", "a/b"} {
		if _, err := svc.AppStore(app); !errors.Is(err, model.ErrDocInvalid) {
			t.Fatalf("AppStore(%q) = %v, want invalid", app, err)
		}
	}
}

// inertStore is the document store the injected engine hands out; it proves the
// Service routes AppStore through the injected engine, not through a default one.
type inertStore struct{}

func (inertStore) Read(context.Context, model.DocName) (model.DocRevision, json.RawMessage, error) {
	return model.RevisionAbsent, nil, nil
}

func (inertStore) Commit(context.Context, model.DocName, model.DocRevision, json.RawMessage) (model.DocRevision, error) {
	return 1, nil
}

type injectedEngine struct {
	apps   []string
	closed bool
	closes int
}

func (e *injectedEngine) App(appID string) (model.DocumentStore, error) {
	e.apps = append(e.apps, appID)
	return inertStore{}, nil
}

func (e *injectedEngine) Close() error {
	e.closed = true
	e.closes++
	return nil
}

func TestServiceUsesInjectedEngine(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	eng := &injectedEngine{}
	svc, err := New(ctx, Options{DataDir: dir, DocumentEngine: eng})
	if err != nil {
		t.Fatalf("start service with injected engine: %v", err)
	}
	store, err := svc.AppStore("inbox")
	if err != nil {
		t.Fatalf("bind app store: %v", err)
	}
	if _, err := store.Commit(ctx, "settings", model.RevisionAbsent, json.RawMessage(`{}`)); err != nil {
		t.Fatalf("commit through injected store: %v", err)
	}
	if len(eng.apps) != 1 || eng.apps[0] != "inbox" {
		t.Fatalf("injected engine bindings = %v", eng.apps)
	}
	if _, err := os.Stat(filepath.Join(dir, "appstate")); !os.IsNotExist(err) {
		t.Fatalf("the default engine directory exists despite injection: %v", err)
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("close service: %v", err)
	}
	if !eng.closed {
		t.Fatal("Close did not close the injected engine")
	}
}

// TestAppStoreCaseDifferentAppsAreIsolated pins the consumer-visible boundary
// through the Core API: two Apps whose IDs differ only in case, and documents
// whose names differ only in case, each keep their own state.
func TestAppStoreCaseDifferentAppsAreIsolated(t *testing.T) {
	ctx := context.Background()
	svc, err := New(ctx, Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("start service: %v", err)
	}
	defer svc.Close()
	lower, err := svc.AppStore("inbox")
	if err != nil {
		t.Fatalf("bind lower App: %v", err)
	}
	upper, err := svc.AppStore("INBOX")
	if err != nil {
		t.Fatalf("bind upper App: %v", err)
	}

	if _, err := lower.Commit(ctx, "settings", model.RevisionAbsent, json.RawMessage(`{"ns":"lower"}`)); err != nil {
		t.Fatalf("commit lower: %v", err)
	}
	if rev, raw, err := upper.Read(ctx, "settings"); err != nil || rev != model.RevisionAbsent || len(raw) != 0 {
		t.Fatalf("case-different App read = (%d, %q, %v), want absent", rev, raw, err)
	}
	if rev, raw, err := lower.Read(ctx, "SETTINGS"); err != nil || rev != model.RevisionAbsent || len(raw) != 0 {
		t.Fatalf("case-different document read = (%d, %q, %v), want absent", rev, raw, err)
	}
	if _, err := upper.Commit(ctx, "settings", model.RevisionAbsent, json.RawMessage(`{"ns":"upper"}`)); err != nil {
		t.Fatalf("commit upper: %v", err)
	}
	if _, raw, err := lower.Read(ctx, "settings"); err != nil || string(raw) != `{"ns":"lower"}` {
		t.Fatalf("lower App state after the upper commit = (%s, %v)", raw, err)
	}
	if _, raw, err := upper.Read(ctx, "settings"); err != nil || string(raw) != `{"ns":"upper"}` {
		t.Fatalf("upper App state = (%s, %v)", raw, err)
	}
}

// TestNewFailureClosesInjectedEngine pins the Options ownership contract on
// the earliest failure: an uncreatable DataDir fails New before anything else
// runs, and the caller-supplied engine is still closed exactly once.
func TestNewFailureClosesInjectedEngine(t *testing.T) {
	ctx := context.Background()
	blocker := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatalf("write blocker: %v", err)
	}
	eng := &injectedEngine{}
	if _, err := New(ctx, Options{DataDir: filepath.Join(blocker, "data"), DocumentEngine: eng}); err == nil {
		t.Fatal("New succeeded with an uncreatable data dir")
	}
	if !eng.closed || eng.closes != 1 {
		t.Fatalf("failed New closed the injected engine %d times (closed=%v), want exactly once", eng.closes, eng.closed)
	}
}

// TestNewFailureReleasesRealEngineLock is the same contract against the real
// engine: after a failed New, the transferred engine's exclusive lock is gone
// and the directory can be reopened.
func TestNewFailureReleasesRealEngineLock(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	stateDir := filepath.Join(tmp, "appstate")
	eng, err := storage.OpenFileEngine(stateDir, tmp)
	if err != nil {
		t.Fatalf("open real engine: %v", err)
	}
	blocker := filepath.Join(tmp, "not-a-dir")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatalf("write blocker: %v", err)
	}
	if _, err := New(ctx, Options{DataDir: filepath.Join(blocker, "data"), DocumentEngine: eng}); err == nil {
		t.Fatal("New succeeded with an uncreatable data dir")
	}
	reopened, err := storage.OpenFileEngine(stateDir, tmp)
	if err != nil {
		t.Fatalf("reopen the transferred engine after failed New = %v, want the lock released", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("close reopened engine: %v", err)
	}
}

// TestDefaultEngineSyncRangeCoversCreatedDataDirAncestors pins the default
// consumption path's durable sync range: with a DataDir whose ancestors do not
// exist yet, New must let the engine fix the range before anything is created,
// so the chain that makes the new DataDir and its created ancestors durable
// reaches the root that already existed. Otherwise New → AppStore → Commit
// would report a revision whose holding directory entries were never flushed.
func TestDefaultEngineSyncRangeCoversCreatedDataDirAncestors(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	dataDir := filepath.Join(root, "mk1", "mk2", "data")
	svc, err := New(ctx, Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("start service: %v", err)
	}
	defer svc.Close()

	recorded, err := os.ReadFile(filepath.Join(dataDir, "appstate", "CEILING"))
	if err != nil {
		t.Fatalf("engine never recorded its durable sync range: %v", err)
	}
	if got := strings.TrimSpace(string(recorded)); got != root {
		t.Fatalf("recorded sync range = %q, want the ancestor that existed before New: %q", got, root)
	}

	store, err := svc.AppStore("inbox")
	if err != nil {
		t.Fatalf("bind app store: %v", err)
	}
	if rev, err := store.Commit(ctx, "settings", model.RevisionAbsent, json.RawMessage(`{"ok":true}`)); err != nil || rev != 1 {
		t.Fatalf("commit through the default engine = (%d, %v), want revision 1", rev, err)
	}
}
