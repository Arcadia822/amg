package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

func TestOpsGroupHTTPAndToolSurface(t *testing.T) {
	ctx := t.Context()
	svc, err := core.New(ctx, core.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	srv, err := New(svc, &plugin.Registry{})
	if err != nil {
		t.Fatal(err)
	}
	h := srv.Handler()

	// Create group via HTTP
	body := `{
		"project_key": "proj-ops",
		"title": "Ops Group",
		"members": [
			{"role": "luna", "owner_id": "luna"},
			{"role": "hornet", "owner_id": "hornet"}
		]
	}`
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/v1/ops-groups", bytes.NewBufferString(body)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/ops-groups = %d (%s)", rec.Code, rec.Body.String())
	}
	var grp model.OpsGroup
	if err := json.Unmarshal(rec.Body.Bytes(), &grp); err != nil {
		t.Fatal(err)
	}

	// Register a calling session for tool surface verification
	sess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-ops-tool", Kind: "session", OwnerID: "luna", Harness: "omp", Workspace: "/repo"})
	if err != nil {
		t.Fatal(err)
	}
	toolReq := httptest.NewRequest(http.MethodPost, "/api/v1/tools/amg_ops_group_post", bytes.NewBufferString(`{
		"group_id": "`+grp.ID+`",
		"sender_role": "luna",
		"purpose": "handoff",
		"body": "请 @Hornet 核对状态"
	}`))
	toolReq.Header.Set("X-AMG-Session-ID", sess.ID)
	tRec := httptest.NewRecorder()
	h.ServeHTTP(tRec, toolReq)
	if tRec.Code != http.StatusOK {
		t.Fatalf("amg_ops_group_post = %d (%s)", tRec.Code, tRec.Body.String())
	}
	var postRes model.OpsGroupPostResult
	if err := json.Unmarshal(tRec.Body.Bytes(), &postRes); err != nil {
		t.Fatal(err)
	}
	if len(postRes.Message.DispatchedRoles) != 1 || postRes.Message.DispatchedRoles[0] != "hornet" {
		t.Fatalf("expected [hornet] dispatched, got %v", postRes.Message.DispatchedRoles)
	}

	listRec := httptest.NewRecorder()
	h.ServeHTTP(listRec, httptest.NewRequest(http.MethodGet, "/api/v1/ops-groups/"+grp.ID+"/messages?target=hornet", nil))
	if listRec.Code != http.StatusOK {
		t.Fatalf("GET messages = %d (%s)", listRec.Code, listRec.Body.String())
	}
	var listed model.OpsGroupMessagesResponse
	if err := json.Unmarshal(listRec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if len(listed.Addressed) != 1 || len(listed.Messages) != 1 {
		t.Fatalf("unexpected messages response: %#v", listed)
	}
}
