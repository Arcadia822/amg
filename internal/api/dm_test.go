package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

func newDMTestServer(t *testing.T) (*core.Service, *Server, http.Handler) {
	t.Helper()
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
	return svc, srv, srv.Handler()
}

func doDMRequest(t *testing.T, h http.Handler, method, path, sessionID, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var rbody *bytes.Buffer
	if body != "" {
		rbody = bytes.NewBufferString(body)
	} else {
		rbody = bytes.NewBuffer(nil)
	}
	req := httptest.NewRequest(method, path, rbody)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if sessionID != "" {
		req.Header.Set("X-AMG-Session-ID", sessionID)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeErrorCode(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var env errorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("failed to decode error envelope from %q: %v", rec.Body.String(), err)
	}
	return env.ErrorDetail.Code
}

func TestDMHTTPCRUDAndManagementControls(t *testing.T) {
	_, _, h := newDMTestServer(t)

	// Empty list must return [] (never null).
	emptyRec := doDMRequest(t, h, http.MethodGet, "/api/v1/dms", "", "", nil)
	if emptyRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/dms = %d (%s)", emptyRec.Code, emptyRec.Body.String())
	}
	if strings.Contains(emptyRec.Body.String(), "null") {
		t.Fatalf("expected non-null empty dms array, got %s", emptyRec.Body.String())
	}

	// Reject peer combined with peer_a/peer_b or peer without session.
	if rec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms", "", `{"peer":"luna"}`, nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("management POST peer without session = %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms", "", `{"peer":"luna","peer_a":{"kind":"owner","id":"a"},"peer_b":{"kind":"owner","id":"b"}}`, nil); rec.Code != http.StatusBadRequest {
		t.Fatalf("POST mixed peer and peer_a/peer_b = %d (%s)", rec.Code, rec.Body.String())
	}

	// Create DM with readable slug id via explicit peer_a/peer_b objects.
	openRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms", "", `{
		"id": "alice-luna",
		"peer_a": {"kind": "owner", "id": "alice"},
		"peer_b": {"kind": "owner", "id": "luna"},
		"title": "Alice & Luna",
		"metadata": {"topic": "phase3"}
	}`, nil)
	if openRec.Code != http.StatusOK {
		t.Fatalf("POST /api/v1/dms = %d (%s)", openRec.Code, openRec.Body.String())
	}
	var dm model.DM
	if err := json.Unmarshal(openRec.Body.Bytes(), &dm); err != nil {
		t.Fatal(err)
	}
	if dm.ID != "alice-luna" || dm.Status != model.DMStatusActive || dm.Title != "Alice & Luna" {
		t.Fatalf("unexpected opened dm: %+v", dm)
	}

	// Open-or-reuse with string peers (reversed order) returns same active DM.
	reuseRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms", "", `{
		"peer_a": "agent:luna",
		"peer_b": "owner:alice"
	}`, nil)
	if reuseRec.Code != http.StatusOK {
		t.Fatalf("POST reuse /api/v1/dms = %d (%s)", reuseRec.Code, reuseRec.Body.String())
	}
	var reused model.DM
	if err := json.Unmarshal(reuseRec.Body.Bytes(), &reused); err != nil {
		t.Fatal(err)
	}
	if reused.ID != dm.ID {
		t.Fatalf("expected reused dm %q, got %q", dm.ID, reused.ID)
	}

	// Conflicting slug id for the same active pair returns 409 conflict.
	dupRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms", "", `{
		"id": "other-slug",
		"peer_a": {"kind": "owner", "id": "alice"},
		"peer_b": {"kind": "owner", "id": "luna"}
	}`, nil)
	if dupRec.Code != http.StatusConflict || decodeErrorCode(t, dupRec) != "conflict" {
		t.Fatalf("expected 409 conflict on duplicate active pair slug, got %d (%s)", dupRec.Code, dupRec.Body.String())
	}

	// List with status and peer filters.
	listRec := doDMRequest(t, h, http.MethodGet, "/api/v1/dms?status=active&peer=agent:luna", "", "", nil)
	if listRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/dms filtered = %d (%s)", listRec.Code, listRec.Body.String())
	}
	var listBody struct {
		DMs []model.DM `json:"dms"`
	}
	if err := json.Unmarshal(listRec.Body.Bytes(), &listBody); err != nil {
		t.Fatal(err)
	}
	if len(listBody.DMs) != 1 || listBody.DMs[0].ID != "alice-luna" {
		t.Fatalf("unexpected filtered dms: %+v", listBody.DMs)
	}

	// GET missing DM returns 404 not_found.
	missRec := doDMRequest(t, h, http.MethodGet, "/api/v1/dms/does-not-exist", "", "", nil)
	if missRec.Code != http.StatusNotFound || decodeErrorCode(t, missRec) != "not_found" {
		t.Fatalf("expected 404 not_found, got %d (%s)", missRec.Code, missRec.Body.String())
	}

	// GET existing DM.
	getRec := doDMRequest(t, h, http.MethodGet, "/api/v1/dms/alice-luna", "", "", nil)
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/dms/alice-luna = %d (%s)", getRec.Code, getRec.Body.String())
	}

	// Management post to missing DM returns 404 (must NOT auto-open).
	missMsgRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/no-such-dm/messages", "", `{"body":"hello"}`, nil)
	if missMsgRec.Code != http.StatusNotFound || decodeErrorCode(t, missMsgRec) != "not_found" {
		t.Fatalf("expected 404 on management post to missing DM, got %d (%s)", missMsgRec.Code, missMsgRec.Body.String())
	}

	// Management post to existing DM uses sender_kind=human.
	msgRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/alice-luna/messages", "", `{"body":"operator note"}`, nil)
	if msgRec.Code != http.StatusOK {
		t.Fatalf("POST management message = %d (%s)", msgRec.Code, msgRec.Body.String())
	}
	var msg model.DMMessage
	if err := json.Unmarshal(msgRec.Body.Bytes(), &msg); err != nil {
		t.Fatal(err)
	}
	if msg.SenderKind != "human" || msg.DMID != "alice-luna" {
		t.Fatalf("unexpected management message: %+v", msg)
	}

	// Stop with empty body defaults stopped=true.
	stopRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/alice-luna/stop", "", "", nil)
	if stopRec.Code != http.StatusOK {
		t.Fatalf("POST stop empty body = %d (%s)", stopRec.Code, stopRec.Body.String())
	}
	var stopped model.DM
	if err := json.Unmarshal(stopRec.Body.Bytes(), &stopped); err != nil {
		t.Fatal(err)
	}
	if !stopped.Stopped {
		t.Fatalf("expected stopped=true on empty body, got %+v", stopped)
	}

	// Resume stop.
	resumeRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/alice-luna/stop", "", `{"stopped":false}`, nil)
	if resumeRec.Code != http.StatusOK {
		t.Fatalf("POST resume = %d (%s)", resumeRec.Code, resumeRec.Body.String())
	}

	// Close with empty body.
	closeRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/alice-luna/close", "", "", nil)
	if closeRec.Code != http.StatusOK {
		t.Fatalf("POST close empty body = %d (%s)", closeRec.Code, closeRec.Body.String())
	}
	var closed model.DM
	if err := json.Unmarshal(closeRec.Body.Bytes(), &closed); err != nil {
		t.Fatal(err)
	}
	if closed.Status != model.DMStatusClosed {
		t.Fatalf("expected closed status, got %+v", closed)
	}

	// Messages remain readable after close.
	readRec := doDMRequest(t, h, http.MethodGet, "/api/v1/dms/alice-luna/messages?after_seq=0&limit=10", "", "", nil)
	if readRec.Code != http.StatusOK {
		t.Fatalf("GET messages after close = %d (%s)", readRec.Code, readRec.Body.String())
	}
	var listed model.DMMessagesResponse
	if err := json.Unmarshal(readRec.Body.Bytes(), &listed); err != nil {
		t.Fatal(err)
	}
	if listed.Status != model.DMStatusClosed || len(listed.Messages) != 1 {
		t.Fatalf("unexpected closed dm messages: %+v", listed)
	}

	// Delete returns {"deleted":true}; subsequent GET/DELETE return 404.
	delRec := doDMRequest(t, h, http.MethodDelete, "/api/v1/dms/alice-luna", "", "", nil)
	if delRec.Code != http.StatusOK {
		t.Fatalf("DELETE /api/v1/dms/alice-luna = %d (%s)", delRec.Code, delRec.Body.String())
	}
	var delResp map[string]bool
	if err := json.Unmarshal(delRec.Body.Bytes(), &delResp); err != nil || !delResp["deleted"] {
		t.Fatalf("unexpected delete response: %s", delRec.Body.String())
	}
	if rec := doDMRequest(t, h, http.MethodGet, "/api/v1/dms/alice-luna", "", "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 after delete, got %d", rec.Code)
	}
	if rec := doDMRequest(t, h, http.MethodDelete, "/api/v1/dms/alice-luna", "", "", nil); rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on second delete, got %d", rec.Code)
	}
}

func TestDMSessionMessagesIdempotencyAndAutoOpen(t *testing.T) {
	ctx := t.Context()
	svc, _, h := newDMTestServer(t)

	alice, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-alice", Kind: "session", OwnerID: "alice", Harness: "omp", Workspace: "/repo/a"})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-bob", Kind: "session", OwnerID: "bob", Harness: "omp", Workspace: "/repo/b"})
	if err != nil {
		t.Fatal(err)
	}

	// Auto-open by sending to readable peer via POST /api/v1/dms/{peer}/messages.
	autoRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/agent:bob/messages", alice.ID, `{"body":"hey bob"}`, map[string]string{
		"Idempotency-Key": "op-auto-1",
	})
	if autoRec.Code != http.StatusOK {
		t.Fatalf("auto-open send = %d (%s)", autoRec.Code, autoRec.Body.String())
	}
	var m1 model.DMMessage
	if err := json.Unmarshal(autoRec.Body.Bytes(), &m1); err != nil {
		t.Fatal(err)
	}
	if m1.DMID == "" || m1.OperationID != "op-auto-1" || m1.SenderKind != "owner" || m1.SenderID != "alice" {
		t.Fatalf("unexpected auto-open message: %+v", m1)
	}

	// Replay with same Idempotency-Key & payload via exact dm_id returns identical message.
	replayRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/"+m1.DMID+"/messages", alice.ID, `{"body":"hey bob"}`, map[string]string{
		"Idempotency-Key": "op-auto-1",
	})
	if replayRec.Code != http.StatusOK {
		t.Fatalf("idempotent replay = %d (%s)", replayRec.Code, replayRec.Body.String())
	}
	var m1Replay model.DMMessage
	if err := json.Unmarshal(replayRec.Body.Bytes(), &m1Replay); err != nil {
		t.Fatal(err)
	}
	if m1Replay.ID != m1.ID || m1Replay.Seq != m1.Seq {
		t.Fatalf("replay mismatch: got %+v, want %+v", m1Replay, m1)
	}

	// Reusing Idempotency-Key with mismatched payload returns 409 conflict.
	conflictRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/"+m1.DMID+"/messages", alice.ID, `{"body":"different payload"}`, map[string]string{
		"Idempotency-Key": "op-auto-1",
	})
	if conflictRec.Code != http.StatusConflict || decodeErrorCode(t, conflictRec) != "conflict" {
		t.Fatalf("expected 409 conflict on mismatched Idempotency-Key, got %d (%s)", conflictRec.Code, conflictRec.Body.String())
	}

	// Body operation_id also provides idempotency.
	bodyOpRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/"+m1.DMID+"/messages", bob.ID, `{"body":"hi alice","operation_id":"bob-op-1"}`, nil)
	if bodyOpRec.Code != http.StatusOK {
		t.Fatalf("bob send with body operation_id = %d (%s)", bodyOpRec.Code, bodyOpRec.Body.String())
	}
	var m2 model.DMMessage
	if err := json.Unmarshal(bodyOpRec.Body.Bytes(), &m2); err != nil {
		t.Fatal(err)
	}
	bodyOpReplay := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/"+m1.DMID+"/messages", bob.ID, `{"body":"hi alice","operation_id":"bob-op-1"}`, nil)
	if bodyOpReplay.Code != http.StatusOK {
		t.Fatalf("bob replay = %d (%s)", bodyOpReplay.Code, bodyOpReplay.Body.String())
	}
	var m2Replay model.DMMessage
	if err := json.Unmarshal(bodyOpReplay.Body.Bytes(), &m2Replay); err != nil {
		t.Fatal(err)
	}
	if m2Replay.ID != m2.ID {
		t.Fatalf("expected same message id on body operation_id replay: %s != %s", m2Replay.ID, m2.ID)
	}

	// Pagination via after_seq and limit.
	pageRec := doDMRequest(t, h, http.MethodGet, "/api/v1/dms/"+m1.DMID+"/messages?after_seq="+jsonNumberString(m1.Seq)+"&limit=1", bob.ID, "", nil)
	if pageRec.Code != http.StatusOK {
		t.Fatalf("paginated GET messages = %d (%s)", pageRec.Code, pageRec.Body.String())
	}
	var page model.DMMessagesResponse
	if err := json.Unmarshal(pageRec.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Messages) != 1 || page.Messages[0].ID != m2.ID {
		t.Fatalf("unexpected paginated messages: %+v", page.Messages)
	}

	// Session POST /api/v1/dms {"peer":"bob"} reuses active DM.
	reopenRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms", alice.ID, `{"peer":"bob"}`, nil)
	if reopenRec.Code != http.StatusOK {
		t.Fatalf("session POST reuse = %d (%s)", reopenRec.Code, reopenRec.Body.String())
	}
	var reopened model.DM
	if err := json.Unmarshal(reopenRec.Body.Bytes(), &reopened); err != nil {
		t.Fatal(err)
	}
	if reopened.ID != m1.DMID {
		t.Fatalf("expected reused dm %q, got %q", m1.DMID, reopened.ID)
	}

	// Session POST /api/v1/dms with different slug id conflicts (409).
	slugConflict := doDMRequest(t, h, http.MethodPost, "/api/v1/dms", alice.ID, `{"peer":"bob","id":"other-name"}`, nil)
	if slugConflict.Code != http.StatusConflict || decodeErrorCode(t, slugConflict) != "conflict" {
		t.Fatalf("expected 409 conflict on session slug mismatch, got %d (%s)", slugConflict.Code, slugConflict.Body.String())
	}
}

func jsonNumberString(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func TestDMFAC52IsolationAndEndedSession(t *testing.T) {
	ctx := t.Context()
	svc, _, h := newDMTestServer(t)

	alice1, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-alice-1", Kind: "session", OwnerID: "alice", Harness: "omp", Workspace: "/repo/a1"})
	if err != nil {
		t.Fatal(err)
	}
	alice2, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-alice-2", Kind: "session", OwnerID: "alice", Harness: "omp", Workspace: "/repo/a2"})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-bob", Kind: "session", OwnerID: "bob", Harness: "omp", Workspace: "/repo/b"})
	if err != nil {
		t.Fatal(err)
	}
	outsider, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-outsider", Kind: "session", OwnerID: "outsider", Harness: "omp", Workspace: "/repo/o"})
	if err != nil {
		t.Fatal(err)
	}

	// Session-typed DM between sess-alice-1 and sess-bob.
	sessDMRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms", "", `{
		"id": "sess-dm",
		"peer_a": {"kind": "session", "id": "sess-alice-1"},
		"peer_b": {"kind": "session", "id": "sess-bob"}
	}`, nil)
	if sessDMRec.Code != http.StatusOK {
		t.Fatalf("create session-typed dm = %d (%s)", sessDMRec.Code, sessDMRec.Body.String())
	}

	// 1. Third-party outsider and sibling session (same owner alice!) get 403 on every endpoint.
	for _, tc := range []struct {
		name string
		sess string
	}{
		{"outsider", outsider.ID},
		{"sibling-session", alice2.ID},
	} {
		for _, op := range []struct {
			method string
			path   string
			body   string
		}{
			{http.MethodGet, "/api/v1/dms/sess-dm", ""},
			{http.MethodGet, "/api/v1/dms/sess-dm/messages", ""},
			{http.MethodPost, "/api/v1/dms/sess-dm/messages", `{"body":"nope"}`},
			{http.MethodPost, "/api/v1/dms/sess-dm/stop", ""},
			{http.MethodPost, "/api/v1/dms/sess-dm/close", ""},
			{http.MethodDelete, "/api/v1/dms/sess-dm", ""},
		} {
			rec := doDMRequest(t, h, op.method, op.path, tc.sess, op.body, nil)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("%s %s %s = %d (%s), want 403", tc.name, op.method, op.path, rec.Code, rec.Body.String())
			}
		}
		listRec := doDMRequest(t, h, http.MethodGet, "/api/v1/dms", tc.sess, "", nil)
		if listRec.Code != http.StatusOK {
			t.Fatalf("%s list = %d", tc.name, listRec.Code)
		}
		var out struct {
			DMs []model.DM `json:"dms"`
		}
		if err := json.Unmarshal(listRec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if len(out.DMs) != 0 {
			t.Fatalf("%s saw %d DMs, want 0", tc.name, len(out.DMs))
		}
	}

	// Offline send to session-typed peer produces undelivered (NO owner_mail_holds).
	sendRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/sess-dm/messages", alice1.ID, `{"body":"ping bob"}`, nil)
	if sendRec.Code != http.StatusOK {
		t.Fatalf("alice1 send = %d (%s)", sendRec.Code, sendRec.Body.String())
	}
	var msg model.DMMessage
	if err := json.Unmarshal(sendRec.Body.Bytes(), &msg); err != nil {
		t.Fatal(err)
	}
	if msg.DeliveryState != model.DMDeliveryUndelivered {
		t.Fatalf("expected undelivered for offline session peer, got %q", msg.DeliveryState)
	}
	holds, err := svc.ListOwnerMailHolds(ctx, "bob", true)
	if err != nil {
		t.Fatal(err)
	}
	if len(holds) != 0 {
		t.Fatalf("expected 0 mail holds for session-typed DM, got %d", len(holds))
	}

	// 2. Owner-typed DM: superseded old holder gets 403.
	lunaOld, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-luna-old", Kind: "session", Harness: "agy", Workspace: "/repo/l1"})
	if err != nil {
		t.Fatal(err)
	}
	lunaNew, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-luna-new", Kind: "session", Harness: "agy", Workspace: "/repo/l2"})
	if err != nil {
		t.Fatal(err)
	}
	if rec := doDMRequest(t, h, http.MethodPut, "/api/v1/sessions/"+lunaOld.ID+"/agent", lunaOld.ID, `{"name":"luna"}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("lunaOld claim = %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms", lunaOld.ID, `{"peer":"alice","id":"owner-dm"}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("lunaOld open dm = %d (%s)", rec.Code, rec.Body.String())
	}
	// Supersede lunaOld with lunaNew.
	if rec := doDMRequest(t, h, http.MethodPut, "/api/v1/sessions/"+lunaNew.ID+"/agent", lunaNew.ID, `{"name":"luna"}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("lunaNew claim = %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := doDMRequest(t, h, http.MethodGet, "/api/v1/dms/owner-dm", lunaOld.ID, "", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for superseded lunaOld, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := doDMRequest(t, h, http.MethodGet, "/api/v1/dms/owner-dm", lunaNew.ID, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for active lunaNew, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 3. Ended session rejected on OpenDM and SendDMMessage.
	if rec := doDMRequest(t, h, http.MethodPost, "/api/v1/sessions/"+bob.ID+"/end", "", "", nil); rec.Code != http.StatusOK {
		t.Fatalf("end bob session = %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms", bob.ID, `{"peer":"alice"}`, nil); rec.Code != http.StatusBadRequest || decodeErrorCode(t, rec) != "session_ended" {
		t.Fatalf("expected 400 session_ended on OpenDM for ended session, got %d (%s)", rec.Code, rec.Body.String())
	}
	if rec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/sess-dm/messages", bob.ID, `{"body":"after end"}`, nil); rec.Code != http.StatusBadRequest || decodeErrorCode(t, rec) != "session_ended" {
		t.Fatalf("expected 400 session_ended on SendDMMessage for ended session, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestDMOwnerMailHoldDrainAndEviction(t *testing.T) {
	ctx := t.Context()
	svc, _, h := newDMTestServer(t)

	alice, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-alice", Kind: "session", OwnerID: "alice", Harness: "omp", Workspace: "/repo/a"})
	if err != nil {
		t.Fatal(err)
	}
	lunaNew, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-luna-new", Kind: "session", Harness: "agy", Workspace: "/repo/l"})
	if err != nil {
		t.Fatal(err)
	}

	// Alice sends to offline owner luna -> Mail Hold persisted.
	m1Rec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/owner:luna/messages", alice.ID, `{"body":"offline hello"}`, nil)
	if m1Rec.Code != http.StatusOK {
		t.Fatalf("send to offline luna = %d (%s)", m1Rec.Code, m1Rec.Body.String())
	}
	var m1 model.DMMessage
	if err := json.Unmarshal(m1Rec.Body.Bytes(), &m1); err != nil {
		t.Fatal(err)
	}
	if m1.DeliveryState != model.DMDeliveryHeld {
		t.Fatalf("expected held delivery state, got %q", m1.DeliveryState)
	}

	holdsRec := doDMRequest(t, h, http.MethodGet, "/api/v1/owners/luna/mail-holds", "", "", nil)
	if holdsRec.Code != http.StatusOK {
		t.Fatalf("GET mail-holds = %d (%s)", holdsRec.Code, holdsRec.Body.String())
	}
	var holdsBody struct {
		Holds []model.MailHoldRecord `json:"holds"`
	}
	if err := json.Unmarshal(holdsRec.Body.Bytes(), &holdsBody); err != nil {
		t.Fatal(err)
	}
	if len(holdsBody.Holds) != 1 || holdsBody.Holds[0].Reason != "dm:"+m1.DMID {
		t.Fatalf("expected 1 held DM mail hold, got %+v", holdsBody.Holds)
	}

	// Replacement attaches live endpoint FIRST, then claims luna -> Mail Hold drains immediately.
	lunaStream, err := svc.AttachEndpoint(ctx, lunaNew.ID)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.DetachEndpoint(ctx, lunaStream) })

	claimRec := doDMRequest(t, h, http.MethodPut, "/api/v1/sessions/"+lunaNew.ID+"/agent", lunaNew.ID, `{"name":"luna"}`, nil)
	if claimRec.Code != http.StatusOK {
		t.Fatalf("PUT agent claim = %d (%s)", claimRec.Code, claimRec.Body.String())
	}
	select {
	case frame := <-lunaStream.Frames:
		if frame.Kind != model.EndpointFrameNotification || frame.Notification == nil || frame.Notification.AppID != "dm" || frame.Notification.Summary.Body != "offline hello" {
			t.Fatalf("unexpected drained DM frame: %#v", frame)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for drained DM frame on replacement claim")
	}
	afterDrain := doDMRequest(t, h, http.MethodGet, "/api/v1/owners/luna/mail-holds", "", "", nil)
	var drainedBody struct {
		Holds []model.MailHoldRecord `json:"holds"`
	}
	if err := json.Unmarshal(afterDrain.Body.Bytes(), &drainedBody); err != nil {
		t.Fatal(err)
	}
	if len(drainedBody.Holds) != 0 {
		t.Fatalf("expected 0 active holds after replacement claim, got %+v", drainedBody.Holds)
	}

	// Eviction on stop.
	m2Rec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/owner:mira/messages", alice.ID, `{"body":"for mira"}`, nil)
	if m2Rec.Code != http.StatusOK {
		t.Fatalf("send to offline mira = %d (%s)", m2Rec.Code, m2Rec.Body.String())
	}
	var m2 model.DMMessage
	if err := json.Unmarshal(m2Rec.Body.Bytes(), &m2); err != nil {
		t.Fatal(err)
	}
	if m2.DeliveryState != model.DMDeliveryHeld {
		t.Fatalf("expected held for mira, got %q", m2.DeliveryState)
	}
	if rec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/"+m2.DMID+"/stop", alice.ID, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("stop mira dm = %d (%s)", rec.Code, rec.Body.String())
	}
	miraHolds, err := svc.ListOwnerMailHolds(ctx, "mira", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(miraHolds) != 0 {
		t.Fatalf("expected mira holds evicted on stop, got %+v", miraHolds)
	}

	// Eviction on close.
	m3Rec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/owner:nora/messages", alice.ID, `{"body":"for nora"}`, nil)
	if m3Rec.Code != http.StatusOK {
		t.Fatalf("send to offline nora = %d (%s)", m3Rec.Code, m3Rec.Body.String())
	}
	var m3 model.DMMessage
	if err := json.Unmarshal(m3Rec.Body.Bytes(), &m3); err != nil {
		t.Fatal(err)
	}
	if rec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/"+m3.DMID+"/close", alice.ID, `{"reason":"done"}`, nil); rec.Code != http.StatusOK {
		t.Fatalf("close nora dm = %d (%s)", rec.Code, rec.Body.String())
	}
	noraHolds, err := svc.ListOwnerMailHolds(ctx, "nora", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(noraHolds) != 0 {
		t.Fatalf("expected nora holds evicted on close, got %+v", noraHolds)
	}
}

func TestDMTraceAndDiagnosticsSummary(t *testing.T) {
	ctx := t.Context()
	svc, _, h := newDMTestServer(t)

	alice, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-alice", Kind: "session", OwnerID: "alice", Harness: "omp", Workspace: "/repo/a"})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-bob", Kind: "session", OwnerID: "bob", Harness: "omp", Workspace: "/repo/b"})
	if err != nil {
		t.Fatal(err)
	}
	outsider, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-outsider", Kind: "session", OwnerID: "outsider", Harness: "omp", Workspace: "/repo/o"})
	if err != nil {
		t.Fatal(err)
	}

	openRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms", alice.ID, `{"peer":"bob","id":"trace-dm"}`, nil)
	if openRec.Code != http.StatusOK {
		t.Fatalf("open dm = %d (%s)", openRec.Code, openRec.Body.String())
	}
	msgRec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/trace-dm/messages", alice.ID, `{"body":"traceable message"}`, nil)
	if msgRec.Code != http.StatusOK {
		t.Fatalf("send dm msg = %d (%s)", msgRec.Code, msgRec.Body.String())
	}
	var msg model.DMMessage
	if err := json.Unmarshal(msgRec.Body.Bytes(), &msg); err != nil {
		t.Fatal(err)
	}

	// Trace DM & DM message: authorized 200, outsider 403.
	for _, id := range []string{"trace-dm", msg.ID} {
		okRec := doDMRequest(t, h, http.MethodGet, "/api/v1/trace/"+id, bob.ID, "", nil)
		if okRec.Code != http.StatusOK {
			t.Fatalf("GET /api/v1/trace/%s as bob = %d (%s)", id, okRec.Code, okRec.Body.String())
		}
		var report core.TraceReport
		if err := json.Unmarshal(okRec.Body.Bytes(), &report); err != nil {
			t.Fatal(err)
		}
		foundStage := false
		for _, entry := range report.Timeline {
			if entry.Stage == "dm_msg" && entry.RefID == msg.ID {
				foundStage = true
				break
			}
		}
		if !foundStage {
			t.Fatalf("expected dm_msg timeline entry for %s, got %+v", msg.ID, report.Timeline)
		}

		forbidRec := doDMRequest(t, h, http.MethodGet, "/api/v1/trace/"+id, outsider.ID, "", nil)
		if forbidRec.Code != http.StatusForbidden {
			t.Fatalf("GET /api/v1/trace/%s as outsider = %d (%s), want 403", id, forbidRec.Code, forbidRec.Body.String())
		}
	}

	// Diagnostics summary reports active_dms strictly scoped.
	mgmtDiag := doDMRequest(t, h, http.MethodGet, "/api/v1/diagnostics/summary", "", "", nil)
	if mgmtDiag.Code != http.StatusOK {
		t.Fatalf("GET diagnostics/summary (mgmt) = %d (%s)", mgmtDiag.Code, mgmtDiag.Body.String())
	}
	var diagReport core.DiagnosticsReport
	if err := json.Unmarshal(mgmtDiag.Body.Bytes(), &diagReport); err != nil {
		t.Fatal(err)
	}
	if diagReport.ActiveDMs != 1 {
		t.Fatalf("expected mgmt active_dms=1, got %d", diagReport.ActiveDMs)
	}

	outDiag := doDMRequest(t, h, http.MethodGet, "/api/v1/diagnostics/summary", outsider.ID, "", nil)
	if outDiag.Code != http.StatusOK {
		t.Fatalf("GET diagnostics/summary (outsider) = %d (%s)", outDiag.Code, outDiag.Body.String())
	}
	var outReport core.DiagnosticsReport
	if err := json.Unmarshal(outDiag.Body.Bytes(), &outReport); err != nil {
		t.Fatal(err)
	}
	if outReport.ActiveDMs != 0 {
		t.Fatalf("expected outsider active_dms=0, got %d", outReport.ActiveDMs)
	}

	// After close, active_dms drops to 0.
	if rec := doDMRequest(t, h, http.MethodPost, "/api/v1/dms/trace-dm/close", alice.ID, "", nil); rec.Code != http.StatusOK {
		t.Fatalf("close trace-dm = %d (%s)", rec.Code, rec.Body.String())
	}
	afterClose := doDMRequest(t, h, http.MethodGet, "/api/v1/diagnostics/summary", alice.ID, "", nil)
	var afterReport core.DiagnosticsReport
	if err := json.Unmarshal(afterClose.Body.Bytes(), &afterReport); err != nil {
		t.Fatal(err)
	}
	if afterReport.ActiveDMs != 0 {
		t.Fatalf("expected active_dms=0 after close, got %d", afterReport.ActiveDMs)
	}
}

func TestDMMCPToolsAndToolSchemas(t *testing.T) {
	ctx := t.Context()
	svc, srv, h := newDMTestServer(t)

	// Verify all 5 amg_dm_* tools exist in /api/v1/tool-schemas.
	schemaRec := doDMRequest(t, h, http.MethodGet, "/api/v1/tool-schemas", "", "", nil)
	if schemaRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/tool-schemas = %d", schemaRec.Code)
	}
	var defs []map[string]any
	if err := json.Unmarshal(schemaRec.Body.Bytes(), &defs); err != nil {
		t.Fatal(err)
	}
	found := make(map[string]bool)
	for _, d := range defs {
		if name, ok := d["name"].(string); ok {
			found[name] = true
		}
	}
	for _, want := range []string{"amg_dm_open", "amg_dm_list", "amg_dm_send", "amg_dm_messages", "amg_dm_close"} {
		if !found[want] {
			t.Fatalf("tool schema missing %q", want)
		}
	}

	alice, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-alice", Kind: "session", OwnerID: "alice", Harness: "omp", Workspace: "/repo/a"})
	if err != nil {
		t.Fatal(err)
	}
	bob, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-bob", Kind: "session", OwnerID: "bob", Harness: "omp", Workspace: "/repo/b"})
	if err != nil {
		t.Fatal(err)
	}
	outsider, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess-outsider", Kind: "session", OwnerID: "outsider", Harness: "omp", Workspace: "/repo/o"})
	if err != nil {
		t.Fatal(err)
	}

	// 1. amg_dm_open with readable id & title.
	openRec := doToolCall(t, h, alice.ID, "amg_dm_open", `{"peer":"bob","id":"alice-bob-tool","title":"Tool DM","metadata":{"k":"v"}}`)
	if openRec.Code != http.StatusOK {
		t.Fatalf("amg_dm_open = %d (%s)", openRec.Code, openRec.Body.String())
	}
	var dm model.DM
	if err := json.Unmarshal(openRec.Body.Bytes(), &dm); err != nil {
		t.Fatal(err)
	}
	if dm.ID != "alice-bob-tool" {
		t.Fatalf("unexpected dm id: %+v", dm)
	}

	// 2. amg_dm_list visibility.
	listAlice := doToolCall(t, h, alice.ID, "amg_dm_list", `{"status":"active","peer":"bob"}`)
	if listAlice.Code != http.StatusOK {
		t.Fatalf("amg_dm_list (alice) = %d (%s)", listAlice.Code, listAlice.Body.String())
	}
	var aliceList struct {
		DMs []model.DM `json:"dms"`
	}
	if err := json.Unmarshal(listAlice.Body.Bytes(), &aliceList); err != nil {
		t.Fatal(err)
	}
	if len(aliceList.DMs) != 1 || aliceList.DMs[0].ID != "alice-bob-tool" {
		t.Fatalf("unexpected alice dm list: %+v", aliceList.DMs)
	}
	listOut := doToolCall(t, h, outsider.ID, "amg_dm_list", `{}`)
	var outList struct {
		DMs []model.DM `json:"dms"`
	}
	if err := json.Unmarshal(listOut.Body.Bytes(), &outList); err != nil {
		t.Fatal(err)
	}
	if len(outList.DMs) != 0 {
		t.Fatalf("outsider saw %d DMs, want 0", len(outList.DMs))
	}

	// 3. amg_dm_send rejects neither/both dm_id & peer.
	if rec := doToolCall(t, h, alice.ID, "amg_dm_send", `{"body":"missing target"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 without target, got %d", rec.Code)
	}
	if rec := doToolCall(t, h, alice.ID, "amg_dm_send", `{"dm_id":"alice-bob-tool","peer":"bob","body":"both targets"}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 with both targets, got %d", rec.Code)
	}

	// Auto-open by peer.
	autoSend := doToolCall(t, h, alice.ID, "amg_dm_send", `{"peer":"carol","body":"first contact"}`)
	if autoSend.Code != http.StatusOK {
		t.Fatalf("amg_dm_send auto-open = %d (%s)", autoSend.Code, autoSend.Body.String())
	}
	var carolMsg model.DMMessage
	if err := json.Unmarshal(autoSend.Body.Bytes(), &carolMsg); err != nil {
		t.Fatal(err)
	}
	if carolMsg.DMID == "" {
		t.Fatalf("expected auto-opened dm_id, got %+v", carolMsg)
	}

	// Send by dm_id with Idempotency-Key header replay & conflict.
	send1 := doDMRequest(t, h, http.MethodPost, "/api/v1/tools/amg_dm_send", alice.ID, `{"dm_id":"alice-bob-tool","body":"hello via tool"}`, map[string]string{
		"Idempotency-Key": "tool-op-1",
	})
	if send1.Code != http.StatusOK {
		t.Fatalf("amg_dm_send = %d (%s)", send1.Code, send1.Body.String())
	}
	var msg1 model.DMMessage
	if err := json.Unmarshal(send1.Body.Bytes(), &msg1); err != nil {
		t.Fatal(err)
	}
	sendReplay := doDMRequest(t, h, http.MethodPost, "/api/v1/tools/amg_dm_send", alice.ID, `{"dm_id":"alice-bob-tool","body":"hello via tool"}`, map[string]string{
		"Idempotency-Key": "tool-op-1",
	})
	var msg1Replay model.DMMessage
	if err := json.Unmarshal(sendReplay.Body.Bytes(), &msg1Replay); err != nil {
		t.Fatal(err)
	}
	if msg1Replay.ID != msg1.ID {
		t.Fatalf("expected idempotent replay, got %s != %s", msg1Replay.ID, msg1.ID)
	}
	sendMismatch := doDMRequest(t, h, http.MethodPost, "/api/v1/tools/amg_dm_send", alice.ID, `{"dm_id":"alice-bob-tool","body":"changed"}`, map[string]string{
		"Idempotency-Key": "tool-op-1",
	})
	if sendMismatch.Code != http.StatusConflict {
		t.Fatalf("expected 409 conflict on amg_dm_send mismatch, got %d (%s)", sendMismatch.Code, sendMismatch.Body.String())
	}

	// Also verify _meta["amg/operation-id"] context propagation path.
	opCtx := model.WithOperationID(ctx, "meta-op-1")
	metaRes, err := srv.Tools.Call(opCtx, bob.ID, "amg_dm_send", json.RawMessage(`{"peer":"alice","body":"via meta"}`))
	if err != nil {
		t.Fatalf("Tools.Call amg_dm_send with operation id = %v", err)
	}
	metaMsg, ok := metaRes.(model.DMMessage)
	if !ok || metaMsg.OperationID != "meta-op-1" {
		t.Fatalf("expected operation_id=meta-op-1, got %#v", metaRes)
	}

	// 4. amg_dm_messages by peer and by dm_id.
	msgsRec := doToolCall(t, h, bob.ID, "amg_dm_messages", `{"peer":"alice","after_seq":0,"limit":10}`)
	if msgsRec.Code != http.StatusOK {
		t.Fatalf("amg_dm_messages = %d (%s)", msgsRec.Code, msgsRec.Body.String())
	}
	var msgs model.DMMessagesResponse
	if err := json.Unmarshal(msgsRec.Body.Bytes(), &msgs); err != nil {
		t.Fatal(err)
	}
	if len(msgs.Messages) != 2 {
		t.Fatalf("expected 2 messages, got %+v", msgs.Messages)
	}

	// 5. Outsider 403 on send/messages/close.
	for _, tc := range []struct {
		tool string
		args string
	}{
		{"amg_dm_send", `{"dm_id":"alice-bob-tool","body":"intrude"}`},
		{"amg_dm_messages", `{"dm_id":"alice-bob-tool"}`},
		{"amg_dm_close", `{"dm_id":"alice-bob-tool"}`},
	} {
		rec := doToolCall(t, h, outsider.ID, tc.tool, tc.args)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("outsider %s = %d (%s), want 403", tc.tool, rec.Code, rec.Body.String())
		}
	}

	// 6. amg_dm_close by peer preserves readable history.
	closeRec := doToolCall(t, h, alice.ID, "amg_dm_close", `{"peer":"bob","reason":"wrapped"}`)
	if closeRec.Code != http.StatusOK {
		t.Fatalf("amg_dm_close = %d (%s)", closeRec.Code, closeRec.Body.String())
	}
	var closed model.DM
	if err := json.Unmarshal(closeRec.Body.Bytes(), &closed); err != nil {
		t.Fatal(err)
	}
	if closed.Status != model.DMStatusClosed || closed.CloseReason != "wrapped" {
		t.Fatalf("unexpected closed dm: %+v", closed)
	}
	afterCloseMsgs := doToolCall(t, h, bob.ID, "amg_dm_messages", `{"dm_id":"alice-bob-tool"}`)
	if afterCloseMsgs.Code != http.StatusOK {
		t.Fatalf("amg_dm_messages after close = %d (%s)", afterCloseMsgs.Code, afterCloseMsgs.Body.String())
	}
}
