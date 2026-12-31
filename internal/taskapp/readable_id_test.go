package taskapp

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

func TestTaskReadableIDAndDiagnosticsHelpers(t *testing.T) {
	ctx := context.Background()
	clk := newClock()
	scope := armedScope("session:sess_worker")
	app := newTestApp(scope, clk, Options{})

	caller := model.CallerRef{SessionID: "sess_caller", OwnerID: "owner_caller", OperationID: "op-read-1"}
	callScope := scope.as(caller)

	// Invalid slug rejected.
	if _, err := app.Create(ctx, callScope, json.RawMessage(`{"id":"Bad.ID","receiver":"session:sess_worker","instruction":"work"}`)); codeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument, got %v", err)
	}
	// Conflicting id and key rejected.
	if _, err := app.Create(ctx, callScope, json.RawMessage(`{"id":"alpha","key":"beta","receiver":"session:sess_worker","instruction":"work"}`)); codeOf(err) != CodeInvalidArgument {
		t.Fatalf("expected CodeInvalidArgument on conflicting id/key, got %v", err)
	}

	// Readable id succeeds.
	args := json.RawMessage(`{"id":"deploy-v2","receiver":"session:sess_worker","instruction":"deploy","title":"Deploy"}`)
	out, err := app.Create(ctx, callScope, args)
	if err != nil {
		t.Fatalf("Create(deploy-v2) failed: %v", err)
	}
	res := asMap(t, out)
	if res["task_id"] != "deploy-v2" {
		t.Fatalf("task_id = %v, want deploy-v2", res["task_id"])
	}

	// Same opKey replays idempotently.
	replayOut, err := app.Create(ctx, callScope, args)
	if err != nil || asMap(t, replayOut)["task_id"] != "deploy-v2" {
		t.Fatalf("expected replay of deploy-v2, got %+v (%v)", replayOut, err)
	}

	// Non-replay duplicate id fails with CodeTaskConflict and wraps model.ErrConflict.
	dupScope := scope.as(model.CallerRef{SessionID: "sess_caller", OwnerID: "owner_caller", OperationID: "op-read-2"})
	_, err = app.Create(ctx, dupScope, json.RawMessage(`{"key":"deploy-v2","receiver":"session:sess_worker","instruction":"other"}`))
	if codeOf(err) != CodeTaskConflict || !errors.Is(err, model.ErrConflict) {
		t.Fatalf("expected CodeTaskConflict/ErrConflict on duplicate task id, got %v", err)
	}

	// Omitted id/key still generates tsk_<hex>.
	genScope := scope.as(model.CallerRef{SessionID: "sess_caller", OwnerID: "owner_caller", OperationID: "op-gen"})
	genOut, err := app.Create(ctx, genScope, json.RawMessage(createArgs("session:sess_worker", "generated")))
	if err != nil {
		t.Fatalf("Create(generated) failed: %v", err)
	}
	genID, _ := asMap(t, genOut)["task_id"].(string)
	if !strings.HasPrefix(genID, "tsk") || genID == "deploy-v2" {
		t.Fatalf("expected generated tsk<hex> id, got %q", genID)
	}

	// LookupTask returns cloned read-only record.
	rec, ok, err := app.LookupTask(ctx, "deploy-v2")
	if err != nil || !ok || rec.ID != "deploy-v2" || rec.Key != "deploy-v2" {
		t.Fatalf("LookupTask failed: %+v ok=%v err=%v", rec, ok, err)
	}
	if _, ok, err := app.LookupTask(ctx, "missing"); err != nil || ok {
		t.Fatalf("expected missing task ok=false, got ok=%v err=%v", ok, err)
	}

	// DiagnosticsCounts reports active tasks accurately.
	diag, err := app.DiagnosticsCounts(ctx)
	if err != nil {
		t.Fatalf("DiagnosticsCounts failed: %v", err)
	}
	if diag.Active != 2 {
		t.Fatalf("expected 2 active tasks, got %+v", diag)
	}
}
