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

func TestOpsGroupToolAuthorizationBoundaries(t *testing.T) {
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
	createRec := httptest.NewRecorder()
	h.ServeHTTP(createRec, httptest.NewRequest(http.MethodPost, "/api/v1/ops-groups", bytes.NewBufferString(`{
		"project_key": "proj-auth",
		"title": "Auth Ops",
		"members": [
			{"role": "luna", "owner_id": "luna"},
			{"role": "hornet", "owner_id": "hornet"}
		]
	}`)))
	if createRec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/ops-groups = %d (%s)", createRec.Code, createRec.Body.String())
	}
	var grp model.OpsGroup
	if err := json.Unmarshal(createRec.Body.Bytes(), &grp); err != nil {
		t.Fatal(err)
	}

	lunaSess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-luna-auth", Kind: "session", OwnerID: "luna", Harness: "omp", Workspace: "/repo"})
	if err != nil {
		t.Fatal(err)
	}

	// 1. A luna session cannot impersonate hornet via amg_ops_group_post.
	spoofHornet := httptest.NewRequest(http.MethodPost, "/api/v1/tools/amg_ops_group_post", bytes.NewBufferString(`{
		"group_id": "`+grp.ID+`",
		"sender_role": "hornet",
		"purpose": "status",
		"body": "spoofed hornet status"
	}`))
	spoofHornet.Header.Set("X-AMG-Session-ID", lunaSess.ID)
	spoofHornetRec := httptest.NewRecorder()
	h.ServeHTTP(spoofHornetRec, spoofHornet)
	if spoofHornetRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when luna impersonates hornet, got %d (%s)", spoofHornetRec.Code, spoofHornetRec.Body.String())
	}

	// 2. Agent session cannot impersonate human sender_role (blocked by enum or forbidden).
	spoofHuman := httptest.NewRequest(http.MethodPost, "/api/v1/tools/amg_ops_group_post", bytes.NewBufferString(`{
		"group_id": "`+grp.ID+`",
		"sender_role": "human",
		"purpose": "handoff",
		"body": "@Hornet spoofed human"
	}`))
	spoofHuman.Header.Set("X-AMG-Session-ID", lunaSess.ID)
	spoofHumanRec := httptest.NewRecorder()
	h.ServeHTTP(spoofHumanRec, spoofHuman)
	if spoofHumanRec.Code != http.StatusForbidden && spoofHumanRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400/403 when agent impersonates human, got %d (%s)", spoofHumanRec.Code, spoofHumanRec.Body.String())
	}

	// 3. Agent session may trip emergency stop (stopped=true), attributed to caller owner instead of "human".
	tripReq := httptest.NewRequest(http.MethodPost, "/api/v1/tools/amg_ops_group_stop", bytes.NewBufferString(`{
		"group_id": "`+grp.ID+`",
		"stopped": true,
		"by": "human"
	}`))
	tripReq.Header.Set("X-AMG-Session-ID", lunaSess.ID)
	tripRec := httptest.NewRecorder()
	h.ServeHTTP(tripRec, tripReq)
	if tripRec.Code != http.StatusOK {
		t.Fatalf("expected 200 tripping ops_group stop, got %d (%s)", tripRec.Code, tripRec.Body.String())
	}
	var tripped model.OpsGroup
	if err := json.Unmarshal(tripRec.Body.Bytes(), &tripped); err != nil {
		t.Fatal(err)
	}
	if !tripped.Stopped || tripped.StoppedBy != "luna" {
		t.Fatalf("expected stopped=true stopped_by=luna, got %#v", tripped)
	}

	// 4. Agent session cannot clear an emergency stop (stopped=false).
	clearByAgent := httptest.NewRequest(http.MethodPost, "/api/v1/tools/amg_ops_group_stop", bytes.NewBufferString(`{
		"group_id": "`+grp.ID+`",
		"stopped": false
	}`))
	clearByAgent.Header.Set("X-AMG-Session-ID", lunaSess.ID)
	clearByAgentRec := httptest.NewRecorder()
	h.ServeHTTP(clearByAgentRec, clearByAgent)
	if clearByAgentRec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when agent clears ops_group stop, got %d (%s)", clearByAgentRec.Code, clearByAgentRec.Body.String())
	}

	// 5. Trusted human management HTTP API can clear the stop.
	clearByHumanRec := httptest.NewRecorder()
	h.ServeHTTP(clearByHumanRec, httptest.NewRequest(http.MethodPost, "/api/v1/ops-groups/"+grp.ID+"/stop", bytes.NewBufferString(`{
		"stopped": false,
		"by": "arcadia"
	}`)))
	if clearByHumanRec.Code != http.StatusOK {
		t.Fatalf("expected 200 clearing stop via management HTTP API, got %d (%s)", clearByHumanRec.Code, clearByHumanRec.Body.String())
	}
	var cleared model.OpsGroup
	if err := json.Unmarshal(clearByHumanRec.Body.Bytes(), &cleared); err != nil {
		t.Fatal(err)
	}
	if cleared.Stopped {
		t.Fatalf("expected stopped=false after management clear, got %#v", cleared)
	}
}
