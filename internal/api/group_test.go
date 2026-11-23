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

func doToolCall(t *testing.T, h http.Handler, sessionID, toolName, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tools/"+toolName, bytes.NewBufferString(body))
	if sessionID != "" {
		req.Header.Set("X-AMG-Session-ID", sessionID)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestGroupHTTPCRUDAndManagementControls(t *testing.T) {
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

	// Create persistent group with free handles via management HTTP.
	createRec := httptest.NewRecorder()
	h.ServeHTTP(createRec, httptest.NewRequest(http.MethodPost, "/api/v1/groups", bytes.NewBufferString(`{
		"key": "design-sync",
		"kind": "persistent",
		"title": "Design Sync",
		"members": [
			{"handle": "alice", "owner_id": "owner-alice"},
			{"handle": "worker-1", "owner_id": "owner-worker"}
		]
	}`)))
	if createRec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/groups = %d (%s)", createRec.Code, createRec.Body.String())
	}
	var grp model.Group
	if err := json.Unmarshal(createRec.Body.Bytes(), &grp); err != nil {
		t.Fatal(err)
	}

	// GET /api/v1/groups?kind=persistent&status=active
	listRec := httptest.NewRecorder()
	h.ServeHTTP(listRec, httptest.NewRequest(http.MethodGet, "/api/v1/groups?kind=persistent&status=active", nil))
	if listRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/groups = %d (%s)", listRec.Code, listRec.Body.String())
	}
	var listBody struct {
		Groups []model.Group `json:"groups"`
	}
	if err := json.Unmarshal(listRec.Body.Bytes(), &listBody); err != nil {
		t.Fatal(err)
	}
	if len(listBody.Groups) != 1 || listBody.Groups[0].ID != grp.ID {
		t.Fatalf("unexpected groups list: %+v", listBody.Groups)
	}

	// PUT /api/v1/groups/{id}/members adds subagent and removes worker-1.
	memRec := httptest.NewRecorder()
	h.ServeHTTP(memRec, httptest.NewRequest(http.MethodPut, "/api/v1/groups/"+grp.ID+"/members", bytes.NewBufferString(`{
		"add": [{"handle": "subagent", "owner_id": "owner-sub"}],
		"remove": ["worker-1"]
	}`)))
	if memRec.Code != http.StatusOK {
		t.Fatalf("PUT members = %d (%s)", memRec.Code, memRec.Body.String())
	}
	if err := json.Unmarshal(memRec.Body.Bytes(), &grp); err != nil {
		t.Fatal(err)
	}
	if len(grp.Members) != 2 || grp.Members[1].Handle != "subagent" {
		t.Fatalf("unexpected updated members: %+v", grp.Members)
	}

	// Stop, then trusted HTTP post by human bypasses stop, then resume, then close & read history, then delete.
	stopRec := httptest.NewRecorder()
	h.ServeHTTP(stopRec, httptest.NewRequest(http.MethodPost, "/api/v1/groups/"+grp.ID+"/stop", bytes.NewBufferString(`{"stopped":true,"by":"arcadia"}`)))
	if stopRec.Code != http.StatusOK {
		t.Fatalf("POST stop = %d (%s)", stopRec.Code, stopRec.Body.String())
	}

	humanPost := httptest.NewRecorder()
	h.ServeHTTP(humanPost, httptest.NewRequest(http.MethodPost, "/api/v1/groups/"+grp.ID+"/messages", bytes.NewBufferString(`{
		"sender_handle": "human",
		"body": "请 @subagent 看一下",
		"metadata": {"source": "pad"}
	}`)))
	if humanPost.Code != http.StatusOK {
		t.Fatalf("POST management message = %d (%s)", humanPost.Code, humanPost.Body.String())
	}
	var postRes model.GroupPostResult
	if err := json.Unmarshal(humanPost.Body.Bytes(), &postRes); err != nil {
		t.Fatal(err)
	}
	if postRes.Message.Halted || len(postRes.Message.Dispatched) != 1 || postRes.Message.Dispatched[0] != "subagent" {
		t.Fatalf("expected human bypass stop and dispatch to subagent, got %+v", postRes.Message)
	}

	// Close group, verify GET messages preserves history, then DELETE group.
	closeRec := httptest.NewRecorder()
	h.ServeHTTP(closeRec, httptest.NewRequest(http.MethodPost, "/api/v1/groups/"+grp.ID+"/close", bytes.NewBufferString(`{"reason":"completed"}`)))
	if closeRec.Code != http.StatusOK {
		t.Fatalf("POST close = %d (%s)", closeRec.Code, closeRec.Body.String())
	}

	msgRec := httptest.NewRecorder()
	h.ServeHTTP(msgRec, httptest.NewRequest(http.MethodGet, "/api/v1/groups/"+grp.ID+"/messages?target=subagent", nil))
	if msgRec.Code != http.StatusOK {
		t.Fatalf("GET messages after close = %d (%s)", msgRec.Code, msgRec.Body.String())
	}
	var listed model.GroupMessagesResponse
	if err := json.Unmarshal(msgRec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if listed.Status != model.GroupStatusClosed || len(listed.Addressed) != 1 {
		t.Fatalf("unexpected closed group messages: %+v", listed)
	}

	delRec := httptest.NewRecorder()
	h.ServeHTTP(delRec, httptest.NewRequest(http.MethodDelete, "/api/v1/groups/"+grp.ID, nil))
	if delRec.Code != http.StatusOK {
		t.Fatalf("DELETE group = %d (%s)", delRec.Code, delRec.Body.String())
	}
}

func TestGroupToolSurfaceAuthorizationAndLifecycle(t *testing.T) {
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

	creatorSess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-creator", Kind: "session", OwnerID: "creator-owner", Harness: "omp", Workspace: "/repo/c"})
	if err != nil {
		t.Fatal(err)
	}
	aliceSess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-alice", Kind: "session", OwnerID: "alice-owner", Harness: "omp", Workspace: "/repo/a"})
	if err != nil {
		t.Fatal(err)
	}
	workerSess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-worker", Kind: "session", OwnerID: "alice-owner", Harness: "omp", Workspace: "/repo/w"})
	if err != nil {
		t.Fatal(err)
	}
	outsiderSess, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-outsider", Kind: "session", OwnerID: "outsider-owner", Harness: "omp", Workspace: "/repo/o"})
	if err != nil {
		t.Fatal(err)
	}

	// Creator creates a temporary group where creator is NOT initially a member,
	// and two members share alice-owner via distinct session_ids!
	createRec := doToolCall(t, h, creatorSess.ID, "amg_group_create", `{
		"key": "subagent-sync",
		"kind": "temporary",
		"title": "Subagent Sync",
		"close_policy": "all_members_ended",
		"members": [
			{"handle": "alice", "session_id": "sess-alice"},
			{"handle": "sub-1", "session_id": "sess-worker"}
		]
	}`)
	if createRec.Code != http.StatusOK {
		t.Fatalf("amg_group_create = %d (%s)", createRec.Code, createRec.Body.String())
	}
	var grp model.Group
	if err := json.Unmarshal(createRec.Body.Bytes(), &grp); err != nil {
		t.Fatal(err)
	}

	// List visibility: outsider sees 0, creator sees 1, alice sees 1.
	for _, tc := range []struct {
		sess string
		want int
	}{
		{outsiderSess.ID, 0},
		{creatorSess.ID, 1},
		{aliceSess.ID, 1},
	} {
		rec := doToolCall(t, h, tc.sess, "amg_group_list", `{}`)
		if rec.Code != http.StatusOK {
			t.Fatalf("amg_group_list (%s) = %d (%s)", tc.sess, rec.Code, rec.Body.String())
		}
		var out struct {
			Groups []model.Group `json:"groups"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if len(out.Groups) != tc.want {
			t.Fatalf("session %s saw %d groups, want %d", tc.sess, len(out.Groups), tc.want)
		}
	}

	// 1. Creator (not a member yet) cannot post (403), nor can outsider (403).
	if rec := doToolCall(t, h, creatorSess.ID, "amg_group_post", `{"group_id":"`+grp.ID+`","body":"hi"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when non-member creator posts, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := doToolCall(t, h, outsiderSess.ID, "amg_group_post", `{"group_id":"`+grp.ID+`","sender_handle":"alice","body":"spoof"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when outsider posts, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := doToolCall(t, h, outsiderSess.ID, "amg_group_messages", `{"group_id":"`+grp.ID+`"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when outsider reads messages, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := doToolCall(t, h, outsiderSess.ID, "amg_group_members", `{"group_id":"`+grp.ID+`","add":[{"handle":"x","session_id":"sess-outsider"}]}`); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when outsider edits members, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := doToolCall(t, h, outsiderSess.ID, "amg_group_close", `{"group_id":"`+grp.ID+`"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when outsider closes group, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 2. alice cannot spoof sub-1 even though both sessions share alice-owner.
	if rec := doToolCall(t, h, aliceSess.ID, "amg_group_post", `{"group_id":"`+grp.ID+`","sender_handle":"sub-1","body":"spoof sibling"}`); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when alice spoofs sub-1, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 3. Omitted sender_handle auto-resolves to alice for aliceSess and sub-1 for workerSess.
	p1 := doToolCall(t, h, aliceSess.ID, "amg_group_post", `{"group_id":"`+grp.ID+`","body":"请 @sub-1 查一下"}`)
	if p1.Code != http.StatusOK {
		t.Fatalf("alice post = %d (%s)", p1.Code, p1.Body.String())
	}
	var p1Res model.GroupPostResult
	if err := json.Unmarshal(p1.Body.Bytes(), &p1Res); err != nil {
		t.Fatal(err)
	}
	if p1Res.Message.SenderHandle != "alice" || len(p1Res.Message.Dispatched) != 1 || p1Res.Message.Dispatched[0] != "sub-1" {
		t.Fatalf("unexpected auto-resolved post result: %+v", p1Res)
	}

	// 4. Creator adds outsider as a member, then reads messages.
	addRec := doToolCall(t, h, creatorSess.ID, "amg_group_members", `{"group_id":"`+grp.ID+`","add":[{"handle":"reviewer","session_id":"`+outsiderSess.ID+`"}]}`)
	if addRec.Code != http.StatusOK {
		t.Fatalf("creator amg_group_members = %d (%s)", addRec.Code, addRec.Body.String())
	}
	msgRec := doToolCall(t, h, workerSess.ID, "amg_group_messages", `{"group_id":"`+grp.ID+`"}`)
	if msgRec.Code != http.StatusOK {
		t.Fatalf("worker amg_group_messages = %d (%s)", msgRec.Code, msgRec.Body.String())
	}
	var msgs model.GroupMessagesResponse
	if err := json.Unmarshal(msgRec.Body.Bytes(), &msgs); err != nil {
		t.Fatal(err)
	}
	if len(msgs.Addressed) != 1 || len(msgs.Messages) != 1 {
		t.Fatalf("expected 1 addressed message for worker default target_handle, got %+v", msgs)
	}

	// 5. Agent stop (stopped=true overrides by="human" with caller handle), resume forbidden via tool (403), resume allowed via HTTP.
	stopRec := doToolCall(t, h, aliceSess.ID, "amg_group_stop", `{"group_id":"`+grp.ID+`","stopped":true,"by":"human"}`)
	if stopRec.Code != http.StatusOK {
		t.Fatalf("amg_group_stop = %d (%s)", stopRec.Code, stopRec.Body.String())
	}
	var stoppedGrp model.Group
	if err := json.Unmarshal(stopRec.Body.Bytes(), &stoppedGrp); err != nil {
		t.Fatal(err)
	}
	if !stoppedGrp.Stopped || stoppedGrp.StoppedBy != "alice" {
		t.Fatalf("expected stopped=true stopped_by=alice, got %+v", stoppedGrp)
	}
	if rec := doToolCall(t, h, creatorSess.ID, "amg_group_stop", `{"group_id":"`+grp.ID+`","stopped":false}`); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 when agent clears group stop, got %d (%s)", rec.Code, rec.Body.String())
	}

	httpResume := httptest.NewRecorder()
	h.ServeHTTP(httpResume, httptest.NewRequest(http.MethodPost, "/api/v1/groups/"+grp.ID+"/stop", bytes.NewBufferString(`{"stopped":false,"by":"operator"}`)))
	if httpResume.Code != http.StatusOK {
		t.Fatalf("HTTP resume = %d (%s)", httpResume.Code, httpResume.Body.String())
	}

	// 6. Creator closes group via amg_group_close, preserving messages.
	closeRec := doToolCall(t, h, creatorSess.ID, "amg_group_close", `{"group_id":"`+grp.ID+`","reason":"finished"}`)
	if closeRec.Code != http.StatusOK {
		t.Fatalf("amg_group_close = %d (%s)", closeRec.Code, closeRec.Body.String())
	}
	var closedGrp model.Group
	if err := json.Unmarshal(closeRec.Body.Bytes(), &closedGrp); err != nil {
		t.Fatal(err)
	}
	if closedGrp.Status != model.GroupStatusClosed || closedGrp.CloseReason != "finished" || closedGrp.ClosedBy != "creator-owner" {
		t.Fatalf("unexpected closed group state: %+v", closedGrp)
	}
}
