package core

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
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
}

func (e *injectedEngine) App(appID string) (model.DocumentStore, error) {
	e.apps = append(e.apps, appID)
	return inertStore{}, nil
}

func (e *injectedEngine) Close() error {
	e.closed = true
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
