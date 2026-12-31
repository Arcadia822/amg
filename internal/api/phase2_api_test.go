package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/taskapp"
	"github.com/arcadia/amg/internal/timerapp"
	"github.com/arcadia/amg/pkg/model"
)

type phase2TestEnv struct {
	srv      *Server
	handler  http.Handler
	svc      *core.Service
	registry *plugin.Registry
	catalog  *journeyCatalog
}

func newPhase2TestEnv(t *testing.T) *phase2TestEnv {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()

	registry, err := plugin.New(ctx, plugin.Options{DataDir: dir})
	if err != nil {
		t.Fatalf("plugin.New: %v", err)
	}
	t.Cleanup(func() { registry.Close() })

	catalog := &journeyCatalog{Registry: registry}
	svc, err := core.New(ctx, core.Options{
		DataDir:         dir,
		Catalog:         catalog,
		AppAuthorizer:   catalog,
		MessageComposer: catalog,
		Runtimes:        catalog,
	})
	if err != nil {
		t.Fatalf("core.New: %v", err)
	}
	t.Cleanup(func() { svc.Close() })

	registry.Activate(svc)

	for _, app := range registry.BackgroundApps() {
		if app.AppID() != taskapp.AppID && app.AppID() != timerapp.AppID {
			continue
		}
		h, err := app.Attach(ctx, svc)
		if err != nil {
			t.Fatalf("attach %s: %v", app.AppID(), err)
		}
		if err := svc.SetScheduleHandler(core.WithAppScope(ctx, app.AppID()), core.ModelScheduleHandler(h)); err != nil {
			t.Fatalf("SetScheduleHandler %s: %v", app.AppID(), err)
		}
		if err := app.Recover(ctx); err != nil {
			t.Fatalf("recover %s: %v", app.AppID(), err)
		}
	}

	srv, err := New(svc, registry)
	if err != nil {
		t.Fatalf("api.New: %v", err)
	}
	srv.Tools = &Tools{Core: svc, Catalog: catalog}

	return &phase2TestEnv{
		srv:      srv,
		handler:  srv.Handler(),
		svc:      svc,
		registry: registry,
		catalog:  catalog,
	}
}

func addTaskReceiverRule(t *testing.T, svc *core.Service, agentID string) {
	t.Helper()
	ctx := context.Background()
	if _, err := svc.CreateSubscription(ctx, model.Subscription{
		ID:      "sub-" + strings.ReplaceAll(agentID, ".", "-"),
		Mode:    model.SubscriptionModeNewSession,
		OwnerID: agentID,
		App:     taskapp.AppID,
		Filters: []model.Condition{
			{Path: "type", Op: "eq", Value: json.RawMessage(`"task.assigned"`)},
			{Path: "data.assignee", Op: "eq", Value: json.RawMessage(fmt.Sprintf(`"agent:%s"`, agentID))},
		},
		EnableNotify:    false,
		Enabled:         true,
		NewSessionSetup: &model.NewSessionSetup{Runtime: "herdr", Harness: "omp", Workspace: "/tmp/" + agentID, Instruction: "handle assigned task"},
	}); err != nil {
		t.Fatalf("CreateSubscription for %s: %v", agentID, err)
	}
}

func doJSONReq(t *testing.T, h http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	var r *bytes.Buffer
	if body != "" {
		r = bytes.NewBufferString(body)
	} else {
		r = bytes.NewBuffer(nil)
	}
	req := httptest.NewRequest(method, path, r)
	req.Host = "127.0.0.1:17890"
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeErrorEnvelope(t *testing.T, rec *httptest.ResponseRecorder) errorEnvelope {
	t.Helper()
	var env errorEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("failed to decode error envelope (HTTP %d): %v (body=%s)", rec.Code, err, rec.Body.String())
	}
	if env.Error == "" {
		t.Fatalf("expected non-empty top-level error field in %s", rec.Body.String())
	}
	if env.ErrorDetail.Code == "" {
		t.Fatalf("expected non-empty error_detail.code in %s", rec.Body.String())
	}
	if env.ErrorDetail.Message != env.Error {
		t.Fatalf("error_detail.message = %q, want %q", env.ErrorDetail.Message, env.Error)
	}
	return env
}

func TestStructuredErrorEnvelopeClassification(t *testing.T) {
	amb := &core.AmbiguousError{Query: "ops", Kind: "inbox", Candidates: []string{"ops-a", "ops-b"}}
	cases := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
		wantCands  []string
		wantTarget string
	}{
		{"ambiguous error", amb, http.StatusConflict, "ambiguous", []string{"ops-a", "ops-b"}, "ops"},
		{"conflict error", fmt.Errorf("%w: dup", core.ErrConflict), http.StatusConflict, "conflict", nil, ""},
		{"unauthorized", model.ErrUnauthorized, http.StatusUnauthorized, "unauthorized", nil, ""},
		{"forbidden", model.ErrForbidden, http.StatusForbidden, "forbidden", nil, ""},
		{"history gap", model.ErrHistoryGap, http.StatusGone, "history_gap", nil, ""},
		{"vault sealed", model.ErrVaultSealed, http.StatusServiceUnavailable, "vault_sealed", nil, ""},
		{"vault corrupt", model.ErrVaultCorrupt, http.StatusServiceUnavailable, "vault_corrupt", nil, ""},
		{"vault unknown", model.ErrVaultUnknown, http.StatusNotFound, "not_found", nil, ""},
		{"legacy not found keeps 400", core.ErrNotFound, http.StatusBadRequest, "not_found", nil, ""},
		{"invalid request", errors.New("bad input"), http.StatusBadRequest, "invalid_request", nil, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			reply(rec, httptest.NewRequest(http.MethodGet, "/api/v1/test", nil), nil, tc.err)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
			env := decodeErrorEnvelope(t, rec)
			if env.ErrorDetail.Code != tc.wantCode {
				t.Fatalf("code = %q, want %q", env.ErrorDetail.Code, tc.wantCode)
			}
			if !reflect.DeepEqual(env.ErrorDetail.Candidates, tc.wantCands) {
				t.Fatalf("candidates = %v, want %v", env.ErrorDetail.Candidates, tc.wantCands)
			}
			if env.ErrorDetail.TargetResource != tc.wantTarget {
				t.Fatalf("target_resource = %q, want %q", env.ErrorDetail.TargetResource, tc.wantTarget)
			}
		})
	}
}

func TestStructuredErrorsViaHandler(t *testing.T) {
	env := newPhase2TestEnv(t)
	ctx := context.Background()

	if _, err := env.svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_sender", Title: "Sender", Harness: "omp", Workspace: "/tmp/sender",
	}); err != nil {
		t.Fatal(err)
	}

	// CSRF 403 -> csrf_blocked
	rec := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/plugins", `{"path":"/nonexistent"}`, map[string]string{
		"Origin": "https://evil.example",
	})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("CSRF origin status = %d, want 403", rec.Code)
	}
	errEnv := decodeErrorEnvelope(t, rec)
	if errEnv.ErrorDetail.Code != "csrf_blocked" {
		t.Fatalf("CSRF code = %q, want csrf_blocked", errEnv.ErrorDetail.Code)
	}

	// CSRF 415 -> unsupported_media_type
	rec = doJSONReq(t, env.handler, http.MethodPost, "/api/v1/plugins", `{"path":"/nonexistent"}`, map[string]string{
		"Content-Type": "text/plain",
	})
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("CSRF content-type status = %d, want 415", rec.Code)
	}
	errEnv = decodeErrorEnvelope(t, rec)
	if errEnv.ErrorDetail.Code != "unsupported_media_type" {
		t.Fatalf("CSRF 415 code = %q, want unsupported_media_type", errEnv.ErrorDetail.Code)
	}

	// Create two inboxes with identical display name -> ambiguous amg_send returns 409 + candidates.
	for _, id := range []string{"ops-a", "ops-b"} {
		createRec := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_inbox_create",
			fmt.Sprintf(`{"id":%q,"name":"Shared Ops"}`, id),
			map[string]string{"X-AMG-Session-ID": "sess_sender"},
		)
		if createRec.Code != http.StatusOK {
			t.Fatalf("amg_inbox_create %s = %d (%s)", id, createRec.Code, createRec.Body.String())
		}
	}

	ambRec := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_send",
		`{"format":"amg.message.v1","target":"Shared Ops","content":"hello"}`,
		map[string]string{"X-AMG-Session-ID": "sess_sender"},
	)
	if ambRec.Code != http.StatusConflict {
		t.Fatalf("ambiguous amg_send status = %d (%s), want 409", ambRec.Code, ambRec.Body.String())
	}
	errEnv = decodeErrorEnvelope(t, ambRec)
	if errEnv.ErrorDetail.Code != "ambiguous" {
		t.Fatalf("ambiguous code = %q, want ambiguous", errEnv.ErrorDetail.Code)
	}
	if !reflect.DeepEqual(errEnv.ErrorDetail.Candidates, []string{"ops-a", "ops-b"}) {
		t.Fatalf("ambiguous candidates = %v, want [ops-a ops-b]", errEnv.ErrorDetail.Candidates)
	}
	if errEnv.ErrorDetail.TargetResource != "Shared Ops" {
		t.Fatalf("target_resource = %q, want Shared Ops", errEnv.ErrorDetail.TargetResource)
	}

	// Send with op_* idempotency key, then reuse with modified payload -> 409 conflict.
	firstSend := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_send",
		`{"format":"amg.message.v1","target":"inbox.ops-a","content":"first payload"}`,
		map[string]string{"X-AMG-Session-ID": "sess_sender", "Idempotency-Key": "op_phase2_check"},
	)
	if firstSend.Code != http.StatusOK {
		t.Fatalf("first op_* send = %d (%s)", firstSend.Code, firstSend.Body.String())
	}
	conflictSend := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_send",
		`{"format":"amg.message.v1","target":"inbox.ops-a","content":"modified payload"}`,
		map[string]string{"X-AMG-Session-ID": "sess_sender", "Idempotency-Key": "op_phase2_check"},
	)
	if conflictSend.Code != http.StatusConflict {
		t.Fatalf("modified op_* send status = %d (%s), want 409", conflictSend.Code, conflictSend.Body.String())
	}
	errEnv = decodeErrorEnvelope(t, conflictSend)
	if errEnv.ErrorDetail.Code != "conflict" {
		t.Fatalf("conflict code = %q, want conflict", errEnv.ErrorDetail.Code)
	}
}

func TestReadableIDToolSchemasAndDispatch(t *testing.T) {
	env := newPhase2TestEnv(t)
	ctx := context.Background()

	if _, err := env.svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_owner", Title: "Owner", Harness: "omp", Workspace: "/tmp/owner",
	}); err != nil {
		t.Fatal(err)
	}
	if err := env.svc.PutAgent(ctx, model.Subscriber{
		ID: "worker.alpha", Title: "Worker Alpha",
	}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/worker"}); err != nil {
		t.Fatal(err)
	}
	addTaskReceiverRule(t, env.svc, "worker.alpha")

	// Verify GET /api/v1/tool-schemas exposes optional `id` property on all 5 tools.
	schemaRec := doJSONReq(t, env.handler, http.MethodGet, "/api/v1/tool-schemas", "", nil)
	if schemaRec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/tool-schemas = %d (%s)", schemaRec.Code, schemaRec.Body.String())
	}
	var defs []struct {
		Name        string         `json:"name"`
		InputSchema map[string]any `json:"inputSchema"`
	}
	if err := json.Unmarshal(schemaRec.Body.Bytes(), &defs); err != nil {
		t.Fatalf("decode tool-schemas: %v", err)
	}
	byName := map[string]map[string]any{}
	for _, d := range defs {
		byName[d.Name] = d.InputSchema
	}
	for _, toolName := range []string{"amg_subscribe", "amg_group_create", "amg_inbox_create", "amg_task_create", "amg_timer_set"} {
		schema, ok := byName[toolName]
		if !ok {
			t.Fatalf("tool %q missing from /api/v1/tool-schemas", toolName)
		}
		props, _ := schema["properties"].(map[string]any)
		idProp, hasID := props["id"].(map[string]any)
		if !hasID || idProp["type"] != "string" {
			t.Fatalf("tool %q missing optional string id property: %#v", toolName, props["id"])
		}
	}

	headers := map[string]string{"X-AMG-Session-ID": "sess_owner"}

	// 1. amg_inbox_create
	rec := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_inbox_create",
		`{"id":"ops-inbox","name":"Ops Inbox"}`, headers)
	if rec.Code != http.StatusOK {
		t.Fatalf("amg_inbox_create = %d (%s)", rec.Code, rec.Body.String())
	}
	var inboxOut struct {
		Inbox struct {
			ID string `json:"id"`
		} `json:"inbox"`
		Token string `json:"token"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &inboxOut); err != nil {
		t.Fatal(err)
	}
	if inboxOut.Inbox.ID != "ops-inbox" {
		t.Fatalf("inbox id = %q, want ops-inbox (body=%s)", inboxOut.Inbox.ID, rec.Body.String())
	}

	// 2. amg_subscribe with readable slug ID
	subHeaders := map[string]string{
		"X-AMG-Session-ID": "sess_owner",
		"Authorization":    "Bearer " + inboxOut.Token,
	}
	rec = doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_subscribe",
		`{"id":"watch-ops","app":"inbox","channel":"inbox.ops-inbox","enable-notify":true}`, subHeaders)
	if rec.Code != http.StatusOK {
		t.Fatalf("amg_subscribe = %d (%s)", rec.Code, rec.Body.String())
	}
	var subOut model.Subscription
	if err := json.Unmarshal(rec.Body.Bytes(), &subOut); err != nil {
		t.Fatal(err)
	}
	if subOut.ID != "watch-ops" {
		t.Fatalf("subscription id = %q, want watch-ops", subOut.ID)
	}

	// 3. amg_group_create with readable slug ID + duplicate 409 conflict
	rec = doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_group_create",
		`{"id":"design-room","title":"Design","members":[{"handle":"owner","session_id":"sess_owner"}]}`, headers)
	if rec.Code != http.StatusOK {
		t.Fatalf("amg_group_create = %d (%s)", rec.Code, rec.Body.String())
	}
	var grpOut model.Group
	if err := json.Unmarshal(rec.Body.Bytes(), &grpOut); err != nil {
		t.Fatal(err)
	}
	if grpOut.ID != "design-room" {
		t.Fatalf("group id = %q, want design-room", grpOut.ID)
	}
	dupGrp := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_group_create",
		`{"id":"design-room","title":"Design Dup","members":[{"handle":"owner","session_id":"sess_owner"}]}`, headers)
	if dupGrp.Code != http.StatusConflict {
		t.Fatalf("duplicate amg_group_create = %d (%s), want 409", dupGrp.Code, dupGrp.Body.String())
	}
	if got := decodeErrorEnvelope(t, dupGrp).ErrorDetail.Code; got != "conflict" {
		t.Fatalf("duplicate group code = %q, want conflict", got)
	}

	// 4. amg_task_create with readable slug ID + duplicate 409 conflict
	rec = doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_task_create",
		`{"id":"deploy-v2","receiver":"agent:worker.alpha","instruction":"Ship v2","title":"Deploy v2"}`,
		map[string]string{"X-AMG-Session-ID": "sess_owner", "Idempotency-Key": "op_task_1"})
	if rec.Code != http.StatusOK {
		t.Fatalf("amg_task_create = %d (%s)", rec.Code, rec.Body.String())
	}
	var taskOut struct {
		TaskID string `json:"task_id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &taskOut); err != nil {
		t.Fatal(err)
	}
	if taskOut.TaskID != "deploy-v2" {
		t.Fatalf("task_id = %q, want deploy-v2", taskOut.TaskID)
	}
	dupTask := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_task_create",
		`{"id":"deploy-v2","receiver":"agent:worker.alpha","instruction":"Other","title":"Other"}`,
		map[string]string{"X-AMG-Session-ID": "sess_owner", "Idempotency-Key": "op_task_2"})
	if dupTask.Code != http.StatusConflict {
		t.Fatalf("duplicate amg_task_create = %d (%s), want 409", dupTask.Code, dupTask.Body.String())
	}
	if got := decodeErrorEnvelope(t, dupTask).ErrorDetail.Code; got != "conflict" {
		t.Fatalf("duplicate task code = %q, want conflict", got)
	}

	// 5. amg_timer_set with readable slug ID
	rec = doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_timer_set",
		`{"id":"daily-standup","in":"1h","note":"Standup reminder"}`,
		map[string]string{"X-AMG-Session-ID": "sess_owner", "Idempotency-Key": "op_timer_1"})
	if rec.Code != http.StatusOK {
		t.Fatalf("amg_timer_set = %d (%s)", rec.Code, rec.Body.String())
	}
	var timerOut struct {
		TimerID string `json:"timer_id"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &timerOut); err != nil {
		t.Fatal(err)
	}
	if timerOut.TimerID != "daily-standup" {
		t.Fatalf("timer_id = %q, want daily-standup (body=%s)", timerOut.TimerID, rec.Body.String())
	}
}

func TestTraceEndpointAndFAC52Isolation(t *testing.T) {
	env := newPhase2TestEnv(t)
	ctx := context.Background()

	for _, s := range []model.Subscriber{
		{ID: "sess_caller", Title: "Caller", Harness: "omp", Workspace: "/tmp/caller"},
		{ID: "sess_bystander", Title: "Bystander", Harness: "omp", Workspace: "/tmp/bystander"},
	} {
		if _, err := env.svc.RegisterSession(ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	if err := env.svc.PutAgent(ctx, model.Subscriber{
		ID: "agent_worker", Title: "Worker",
	}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/worker"}); err != nil {
		t.Fatal(err)
	}
	addTaskReceiverRule(t, env.svc, "agent_worker")

	// Missing trace ID -> 404 not_found.
	missRec := doJSONReq(t, env.handler, http.MethodGet, "/api/v1/trace/nonexistent-id", "", nil)
	if missRec.Code != http.StatusNotFound {
		t.Fatalf("missing trace status = %d (%s), want 404", missRec.Code, missRec.Body.String())
	}
	if got := decodeErrorEnvelope(t, missRec).ErrorDetail.Code; got != "not_found" {
		t.Fatalf("missing trace code = %q, want not_found", got)
	}

	// Real event trace.
	inboxRec := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_inbox_create",
		`{"id":"trace-inbox","name":"Trace Inbox"}`,
		map[string]string{"X-AMG-Session-ID": "sess_caller"})
	if inboxRec.Code != http.StatusOK {
		t.Fatalf("create inbox: %d %s", inboxRec.Code, inboxRec.Body.String())
	}
	sendRec := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_send",
		`{"format":"amg.message.v1","target":"inbox.trace-inbox","content":"ping"}`,
		map[string]string{"X-AMG-Session-ID": "sess_caller"})
	if sendRec.Code != http.StatusOK {
		t.Fatalf("send event: %d %s", sendRec.Code, sendRec.Body.String())
	}
	var sent map[string]any
	if err := json.Unmarshal(sendRec.Body.Bytes(), &sent); err != nil {
		t.Fatal(err)
	}
	eventID, _ := sent["id"].(string)
	if eventID == "" {
		eventID, _ = sent["event_id"].(string)
	}
	if eventID == "" {
		t.Fatalf("send response missing event id: %s", sendRec.Body.String())
	}
	evTraceRec := doJSONReq(t, env.handler, http.MethodGet, "/api/v1/trace/"+eventID, "", nil)
	if evTraceRec.Code != http.StatusOK {
		t.Fatalf("event trace = %d (%s)", evTraceRec.Code, evTraceRec.Body.String())
	}
	var evTrace core.TraceReport
	if err := json.Unmarshal(evTraceRec.Body.Bytes(), &evTrace); err != nil {
		t.Fatal(err)
	}
	if evTrace.Schema != core.TraceSchemaV1 || evTrace.MatchedKind != "event" || len(evTrace.Timeline) == 0 {
		t.Fatalf("unexpected event trace: %+v", evTrace)
	}

	// Real readable-slug task trace + FAC-52 sibling-session 403 isolation.
	taskRec := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_task_create",
		`{"id":"trace-deploy","receiver":"agent:agent_worker","instruction":"Run deploy","title":"Deploy"}`,
		map[string]string{"X-AMG-Session-ID": "sess_caller", "Idempotency-Key": "op_trace_task"})
	if taskRec.Code != http.StatusOK {
		t.Fatalf("amg_task_create = %d (%s)", taskRec.Code, taskRec.Body.String())
	}

	// Management (no X-AMG-Session-ID): full task state & effect timeline.
	mgmtTraceRec := doJSONReq(t, env.handler, http.MethodGet, "/api/v1/trace/trace-deploy", "", nil)
	if mgmtTraceRec.Code != http.StatusOK {
		t.Fatalf("mgmt task trace = %d (%s)", mgmtTraceRec.Code, mgmtTraceRec.Body.String())
	}
	var taskTrace core.TraceReport
	if err := json.Unmarshal(mgmtTraceRec.Body.Bytes(), &taskTrace); err != nil {
		t.Fatal(err)
	}
	if taskTrace.Schema != core.TraceSchemaV1 || taskTrace.MatchedKind != "task" {
		t.Fatalf("unexpected task trace header: %+v", taskTrace)
	}
	if taskTrace.Summary["task_id"] != "trace-deploy" {
		t.Fatalf("summary.task_id = %v, want trace-deploy", taskTrace.Summary["task_id"])
	}
	hasTaskState, hasTaskEffect := false, false
	for _, entry := range taskTrace.Timeline {
		if entry.Stage == "task_state" {
			hasTaskState = true
		}
		if entry.Stage == "task_effect" {
			hasTaskEffect = true
		}
	}
	if !hasTaskState || !hasTaskEffect {
		t.Fatalf("expected both task_state and task_effect entries in timeline: %+v", taskTrace.Timeline)
	}

	// Caller session: allowed.
	callerTraceRec := doJSONReq(t, env.handler, http.MethodGet, "/api/v1/trace/trace-deploy", "",
		map[string]string{"X-AMG-Session-ID": "sess_caller"})
	if callerTraceRec.Code != http.StatusOK {
		t.Fatalf("caller task trace = %d (%s), want 200", callerTraceRec.Code, callerTraceRec.Body.String())
	}

	// Sibling session: FAC-52 isolation -> 403 forbidden.
	bystanderTraceRec := doJSONReq(t, env.handler, http.MethodGet, "/api/v1/trace/trace-deploy", "",
		map[string]string{"X-AMG-Session-ID": "sess_bystander"})
	if bystanderTraceRec.Code != http.StatusForbidden {
		t.Fatalf("bystander task trace = %d (%s), want 403", bystanderTraceRec.Code, bystanderTraceRec.Body.String())
	}
	if got := decodeErrorEnvelope(t, bystanderTraceRec).ErrorDetail.Code; got != "forbidden" {
		t.Fatalf("bystander code = %q, want forbidden", got)
	}

	// Real group trace.
	grpRec := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_group_create",
		`{"id":"trace-room","title":"Trace Room","members":[{"handle":"caller","session_id":"sess_caller"}]}`,
		map[string]string{"X-AMG-Session-ID": "sess_caller"})
	if grpRec.Code != http.StatusOK {
		t.Fatalf("create group = %d (%s)", grpRec.Code, grpRec.Body.String())
	}
	grpTraceRec := doJSONReq(t, env.handler, http.MethodGet, "/api/v1/trace/trace-room", "", nil)
	if grpTraceRec.Code != http.StatusOK {
		t.Fatalf("group trace = %d (%s)", grpTraceRec.Code, grpTraceRec.Body.String())
	}
	var grpTrace core.TraceReport
	if err := json.Unmarshal(grpTraceRec.Body.Bytes(), &grpTrace); err != nil {
		t.Fatal(err)
	}
	if grpTrace.MatchedKind != "group" || grpTrace.Summary["group_id"] != "trace-room" {
		t.Fatalf("unexpected group trace: %+v", grpTrace)
	}

	// Also verify ambiguous group key returns 409 ambiguous with candidates.
	for _, id := range []string{"closed-a", "closed-b"} {
		r := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/groups",
			fmt.Sprintf(`{"id":%q,"key":"shared-k","members":[{"handle":"a","owner_id":"owner-a"}]}`, id), nil)
		if r.Code != http.StatusOK {
			t.Fatalf("create group %s = %d (%s)", id, r.Code, r.Body.String())
		}
		cr := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/groups/"+id+"/close", `{"by":"human"}`, nil)
		if cr.Code != http.StatusOK {
			t.Fatalf("close group %s = %d (%s)", id, cr.Code, cr.Body.String())
		}
	}
	ambGrpRec := doJSONReq(t, env.handler, http.MethodGet, "/api/v1/groups/shared-k", "", nil)
	if ambGrpRec.Code != http.StatusConflict {
		t.Fatalf("ambiguous group GET = %d (%s), want 409", ambGrpRec.Code, ambGrpRec.Body.String())
	}
	ambGrpErr := decodeErrorEnvelope(t, ambGrpRec)
	gotCands := append([]string(nil), ambGrpErr.ErrorDetail.Candidates...)
	sort.Strings(gotCands)
	if ambGrpErr.ErrorDetail.Code != "ambiguous" || !reflect.DeepEqual(gotCands, []string{"closed-a", "closed-b"}) {
		t.Fatalf("unexpected ambiguous group error: %+v", ambGrpErr)
	}
}

func TestDiagnosticsSummaryWireCompatibility(t *testing.T) {
	env := newPhase2TestEnv(t)
	ctx := context.Background()

	if _, err := env.svc.RegisterSession(ctx, model.Subscriber{
		ID: "sess_diag", Title: "Diag", Harness: "omp", Workspace: "/tmp/diag",
	}); err != nil {
		t.Fatal(err)
	}
	if err := env.svc.PutAgent(ctx, model.Subscriber{
		ID: "agent_diag", Title: "Diag Worker",
	}, model.AgentSettings{Harness: "omp", Workspace: "/tmp/diag-worker"}); err != nil {
		t.Fatal(err)
	}
	addTaskReceiverRule(t, env.svc, "agent_diag")

	// Create one active task so tasks.active reflects real taskapp state.
	taskRec := doJSONReq(t, env.handler, http.MethodPost, "/api/v1/tools/amg_task_create",
		`{"id":"diag-task","receiver":"agent:agent_diag","instruction":"Check health","title":"Diag"}`,
		map[string]string{"X-AMG-Session-ID": "sess_diag", "Idempotency-Key": "op_diag_task"})
	if taskRec.Code != http.StatusOK {
		t.Fatalf("amg_task_create = %d (%s)", taskRec.Code, taskRec.Body.String())
	}

	rec := doJSONReq(t, env.handler, http.MethodGet, "/api/v1/diagnostics/summary", "",
		map[string]string{"X-AMG-Session-ID": "sess_diag"})
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/diagnostics/summary = %d (%s)", rec.Code, rec.Body.String())
	}

	// Verify exact JSON field set matching cmd/amg/doctor.go and cmd/amg/status.go.
	var raw map[string]map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &raw); err != nil {
		t.Fatalf("decode diagnostics raw JSON: %v (body=%s)", err, rec.Body.String())
	}
	for _, section := range []string{"vault", "mail_holds", "tasks", "triggers_24h", "storage", "unread"} {
		if _, ok := raw[section]; !ok {
			t.Fatalf("missing section %q in %s", section, rec.Body.String())
		}
	}

	// Decode strictly into a mirror of cmd/amg/doctor.go's diagnosticsSummary.
	type cliDiag struct {
		Vault *struct {
			State string `json:"state"`
			Error string `json:"error,omitempty"`
		} `json:"vault,omitempty"`
		MailHolds *struct {
			HeldTotal int            `json:"held_total"`
			ByOwner   map[string]int `json:"by_owner,omitempty"`
		} `json:"mail_holds,omitempty"`
		Tasks *struct {
			Active         int `json:"active"`
			Preparing      int `json:"preparing"`
			Orphaned24h    int `json:"orphaned_24h"`
			PendingEffects int `json:"pending_effects"`
			UnknownEffects int `json:"unknown_effects"`
		} `json:"tasks,omitempty"`
		Triggers24h *struct {
			Failed  int      `json:"failed"`
			Unknown int      `json:"unknown"`
			IDs     []string `json:"ids,omitempty"`
		} `json:"triggers_24h,omitempty"`
		Storage *struct {
			SQLiteOK      bool   `json:"sqlite_ok"`
			JetStreamOK   bool   `json:"jetstream_ok"`
			StreamMsgs    int64  `json:"stream_msgs"`
			StreamBytes   int64  `json:"stream_bytes"`
			CheckpointSeq uint64 `json:"checkpoint_seq"`
			LastSeq       uint64 `json:"last_seq"`
		} `json:"storage,omitempty"`
		Unread *struct {
			Total int `json:"total"`
		} `json:"unread,omitempty"`
	}
	dec := json.NewDecoder(bytes.NewReader(rec.Body.Bytes()))
	dec.DisallowUnknownFields()
	var parsed cliDiag
	if err := dec.Decode(&parsed); err != nil {
		t.Fatalf("diagnostics summary incompatible with CLI schema: %v (body=%s)", err, rec.Body.String())
	}
	if parsed.Storage == nil || !parsed.Storage.SQLiteOK {
		t.Fatalf("expected storage.sqlite_ok=true, got %+v", parsed.Storage)
	}
	if parsed.Tasks == nil || parsed.Tasks.Active < 1 {
		t.Fatalf("expected tasks.active >= 1 from real taskapp, got %+v", parsed.Tasks)
	}
	if parsed.MailHolds == nil || parsed.MailHolds.ByOwner == nil {
		t.Fatalf("expected non-nil mail_holds.by_owner map, got %+v", parsed.MailHolds)
	}
	if parsed.Triggers24h == nil || parsed.Triggers24h.IDs == nil {
		t.Fatalf("expected non-nil triggers_24h.ids slice, got %+v", parsed.Triggers24h)
	}
	if parsed.Unread == nil {
		t.Fatalf("expected unread section, got %+v", parsed.Unread)
	}
	if strings.TrimSpace(parsed.Vault.State) == "" {
		t.Fatalf("expected non-empty vault.state, got %+v", parsed.Vault)
	}
	// Ensure task created_at stays valid in trace right after diagnostics.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		tr := doJSONReq(t, env.handler, http.MethodGet, "/api/v1/trace/diag-task", "", nil)
		if tr.Code == http.StatusOK {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("trace for diag-task never became ready")
}
