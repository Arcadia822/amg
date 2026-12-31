package main

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"
)

func endTestSession(t *testing.T, gatewayURL, id string) {
	t.Helper()
	resp, err := http.Post(gatewayURL+"/api/v1/sessions/"+id+"/end", "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatalf("failed to end session: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("end session returned HTTP %d", resp.StatusCode)
	}
}

func TestStatusWithoutIdentityDoesNotInventSession(t *testing.T) {
	ts, _ := testGateway(t)
	report, err := status(context.Background(), statusOptions{URL: ts.URL, Source: sourceNone, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("status failed: %v", err)
	}
	if report.Identity.State != identityNoIdentity {
		t.Fatalf("identity state = %q, want %q without a session identity", report.Identity.State, identityNoIdentity)
	}
	if report.Identity.SessionID != "" {
		t.Errorf("session id = %q, want empty", report.Identity.SessionID)
	}
	if report.Identity.Source != sourceNone {
		t.Errorf("source = %q, want none", report.Identity.Source)
	}
	if !report.Gateway.Reachable || report.Gateway.Mode != "local" {
		t.Errorf("gateway snapshot = %+v, want a reachable local gateway", report.Gateway)
	}
	if !report.Runtime.Known || report.Runtime.Registered == nil || *report.Runtime.Registered != 0 {
		t.Errorf("runtime counts = %+v, want known with 0 registered", report.Runtime)
	}
}

func TestStatusActiveSessionSnapshot(t *testing.T) {
	ts, _ := testGateway(t)
	registerTestSession(t, ts.URL, "sess-active", "session", "omp", "/work/dir")
	report, err := status(context.Background(), statusOptions{
		URL: ts.URL, Session: "sess-active", Source: sourceFlag, Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("status failed: %v", err)
	}
	if report.Identity.State != identityActive {
		t.Fatalf("identity state = %q, want active", report.Identity.State)
	}
	if report.Identity.Harness != "omp" || report.Identity.Workspace != "/work/dir" {
		t.Errorf("identity = %+v, want the registered harness and workspace", report.Identity)
	}
	if report.Identity.Source != sourceFlag {
		t.Errorf("source = %q, want flag", report.Identity.Source)
	}
	if report.Gateway.Protocol != supportedProtocol() || report.Gateway.SupportedProtocol != supportedProtocol() {
		t.Errorf("protocol snapshot = %q/%q, want both %q", report.Gateway.Protocol, report.Gateway.SupportedProtocol, supportedProtocol())
	}
}

func TestStatusEndedSessionIsNotActive(t *testing.T) {
	ts, _ := testGateway(t)
	registerTestSession(t, ts.URL, "sess-ended", "session", "omp", "/work/dir")
	endTestSession(t, ts.URL, "sess-ended")
	report, err := status(context.Background(), statusOptions{URL: ts.URL, Session: "sess-ended", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("status failed: %v", err)
	}
	if report.Identity.State != identityEnded {
		t.Fatalf("identity state = %q, want ended", report.Identity.State)
	}
}

func TestStatusUnregisteredAndNonSessionIdentities(t *testing.T) {
	ts, _ := testGateway(t)
	report, err := status(context.Background(), statusOptions{URL: ts.URL, Session: "sess-unknown", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("status failed: %v", err)
	}
	if report.Identity.State != identityNotRegistered {
		t.Fatalf("identity state = %q, want not_registered", report.Identity.State)
	}

	registerTestSession(t, ts.URL, "agent-1", "agent", "omp", "/work/dir")
	report, err = status(context.Background(), statusOptions{URL: ts.URL, Session: "agent-1", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("status failed: %v", err)
	}
	if report.Identity.State != identityNotSession {
		t.Fatalf("identity state = %q, want not_a_session", report.Identity.State)
	}
}

func TestStatusGatewayDownIsASnapshotNotAnError(t *testing.T) {
	report, err := status(context.Background(), statusOptions{URL: closedPort(t), Timeout: time.Second})
	if err != nil {
		t.Fatalf("status returned an error for a down gateway: %v", err)
	}
	if report.Gateway.Reachable {
		t.Error("gateway reported reachable")
	}
	if report.Gateway.Error == "" {
		t.Error("gateway snapshot carries no error fact")
	}
	if report.Identity.State != identityNoIdentity {
		t.Errorf("identity state = %q, want no_identity", report.Identity.State)
	}
	if report.Runtime.Known {
		t.Errorf("runtime counts must be unknown, not zero, when the gateway did not answer: %+v", report.Runtime)
	}
}

func TestStatusCLIReadsSessionFromEnvironment(t *testing.T) {
	ts, _ := testGateway(t)
	registerTestSession(t, ts.URL, "sess-env", "session", "omp", "/work/dir")
	t.Setenv("AMG_SESSION_ID", "sess-env")
	t.Setenv("AMG_URL", ts.URL)

	var runErr error
	out := captureStdout(t, func() { runErr = runStatus([]string{"--json"}) })
	if runErr != nil {
		t.Fatalf("runStatus failed: %v", runErr)
	}
	var report StatusReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("stdout is not a status report: %v\n%s", err, out)
	}
	if report.Schema != statusSchema {
		t.Errorf("schema = %q, want %q", report.Schema, statusSchema)
	}
	if report.Identity.Source != sourceEnv {
		t.Errorf("source = %q, want env", report.Identity.Source)
	}
	if report.Identity.State != identityActive {
		t.Errorf("identity state = %q, want active", report.Identity.State)
	}
}

func TestStatusRejectsUnreadableTokenFile(t *testing.T) {
	err := runStatus([]string{"--json", "--token-file", t.TempDir() + "/missing-token"})
	if err == nil || !strings.Contains(err.Error(), "token file") {
		t.Fatalf("runStatus with a missing token file = %v, want a token file error", err)
	}
}

func TestStatusHumanDefaultOutput(t *testing.T) {
	routes := map[string]fixtureResponse{
		"/api/v1/hello": {body: helloBody(t, supportedProtocol(), "local")},
		"/api/v1/subscribers": {body: `[
			{"id":"sess-1","kind":"session","title":"s1","harness":"omp","workspace":"/work/repo","status":"active","connected":true,"owner_id":"repo.luna"},
			{"id":"sess-2","kind":"session","title":"s2","harness":"codex","workspace":"/work/repo","status":"ended","connected":false},
			{"id":"repo.luna","kind":"agent","title":"Luna","harness":"omp","workspace":"/work/repo","status":"active","connected":false}
		]`},
		"/api/v1/runtimes": {body: `[
			{"id":"rt-mac","name":"Local Mac","enabled":true,"online":true,"harnesses":["omp","codex"]},
			{"id":"rt-gpu","name":"GPU Box","enabled":true,"online":false,"harnesses":["omp"],"error":"connection refused"}
		]`},
		"/api/v1/channels": {body: `[
			{"app_id":"lark","app_name":"Lark","supported":true,"modes":["core"],"resources":[
				{"resource_id":"feishu_chat_1","name":"Team Chat","owner_id":"repo.luna","bound":true,"verified":true},
				{"resource_id":"feishu_chat_2","name":"Ops Chat","bound":false,"verified":false}
			]},
			{"app_id":"notes","app_name":"Notes","supported":false,"modes":[]}
		]`},
		"/api/v1/groups": {body: `{"groups":[{"id":"grp-1","status":"active"},{"id":"grp-2","status":"active"}]}`},
		"/api/v1/overview": {body: `{"available":true,"totals":{"needs_you":3}}`},
		"/api/v1/diagnostics/summary": {body: `{
			"vault":{"state":"ready"},
			"mail_holds":{"held_total":4,"by_owner":{"repo.luna":2,"other":2}},
			"tasks":{"active":5,"preparing":1,"orphaned_24h":0,"pending_effects":0,"unknown_effects":0},
			"triggers_24h":{"failed":0,"unknown":0,"ids":[]},
			"storage":{"sqlite_ok":true,"jetstream_ok":true,"stream_msgs":42,"stream_bytes":4096,"checkpoint_seq":42,"last_seq":42},
			"unread":{"total":7}
		}`},
	}
	ts := fixtureServer(t, routes)
	t.Setenv("AMG_SESSION_ID", "sess-1")
	t.Setenv("AMG_URL", ts.URL)

	var runErr error
	out := captureStdout(t, func() { runErr = runStatus(nil) })
	if runErr != nil {
		t.Fatalf("runStatus failed: %v", runErr)
	}
	for _, want := range []string{
		"1. Connection & Identity",
		"source: env",
		"sess-1",
		"owner: repo.luna",
		"2. Agents & Sessions",
		"1 active (1 live endpoint), 1 ended",
		"1 registered",
		"4 total (2 mine)",
		"3. Online Runners / Runtimes",
		"1/2 online",
		"rt-mac",
		"rt-gpu",
		"connection refused",
		"4. Channels",
		"lark (Lark): supported=yes  bound=1  verified=1",
		"feishu_chat_1 (Team Chat) -> repo.luna  [verified]",
		"feishu_chat_2 (Ops Chat) -> unbound  [unbound]",
		"5. Active Work & Attention",
		"5 active (1 preparing)",
		"2 active",
		"Unread:    7",
		"Needs You: 3",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("human status output missing %q:\n%s", want, out)
		}
	}
}

func TestStatusJSONIncludesNewSectionsAndGraceful404(t *testing.T) {
	routes := map[string]fixtureResponse{
		"/api/v1/hello":       {body: helloBody(t, supportedProtocol(), "local")},
		"/api/v1/subscribers": {body: `[{"id":"sess-1","kind":"session","harness":"omp","workspace":"/w","status":"active","connected":true,"owner_id":"repo.luna"}]`},
		"/api/v1/runtimes":    {body: `[{"id":"rt-1","enabled":true,"online":true,"harnesses":["omp"]}]`},
		"/api/v1/channels":    {body: `[]`},
		"/api/v1/groups":      {body: `{"groups":[{"id":"grp-1","status":"active"}]}`},
		// /api/v1/diagnostics/summary and /api/v1/overview intentionally 404
	}
	ts := fixtureServer(t, routes)
	var runErr error
	out := captureStdout(t, func() {
		runErr = runStatus([]string{"--json", "--url", ts.URL, "--session", "sess-1"})
	})
	if runErr != nil {
		t.Fatalf("runStatus failed: %v", runErr)
	}
	var report StatusReport
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("stdout is not valid JSON: %v\n%s", err, out)
	}
	if report.ConfigSource != "flag" {
		t.Errorf("config_source = %q, want flag", report.ConfigSource)
	}
	if report.Sessions == nil || report.Sessions.ActiveSessions != 1 || report.Sessions.ConnectedSessions != 1 {
		t.Errorf("sessions = %+v, want 1 active connected", report.Sessions)
	}
	if report.Sessions.MailHoldsTotal != nil {
		t.Errorf("mail_holds_total should be nil on 404, got %v", *report.Sessions.MailHoldsTotal)
	}
	if len(report.Runtime.Runtimes) != 1 || report.Runtime.Runtimes[0].ID != "rt-1" {
		t.Errorf("runtimes = %+v, want [rt-1]", report.Runtime.Runtimes)
	}
	if report.Work == nil || report.Work.ActiveGroups == nil || *report.Work.ActiveGroups != 1 {
		t.Errorf("work = %+v, want active_groups=1", report.Work)
	}
	if report.Work.ActiveTasks != nil || report.Work.NeedsYou != nil {
		t.Errorf("work = %+v, expected nil tasks/needs_you when endpoints 404", report.Work)
	}
}

func TestStatusHumanOutputGatewayDownExitsZero(t *testing.T) {
	var runErr error
	out := captureStdout(t, func() {
		runErr = runStatus([]string{"--url", closedPort(t), "--timeout", "1s"})
	})
	if runErr != nil {
		t.Fatalf("status must exit 0 even when gateway is down, got %v", runErr)
	}
	if !strings.Contains(out, "unreachable") || !strings.Contains(out, "3. Online Runners / Runtimes") {
		t.Errorf("unexpected down-gateway human output:\n%s", out)
	}
}

// The snapshot must drop the whole userinfo block, including a credential that
// carries a raw '@' and a URL that will not parse.
func TestStatusRedactsWholeURLUserinfo(t *testing.T) {
	const secret = "fac24-super-secret-token"
	const tail = "pass-tail"
	ts, _ := testGateway(t)
	host := strings.TrimPrefix(ts.URL, "http://")
	for _, gateway := range []string{
		"http://probe:" + secret + "@" + tail + "@" + host,
		"http://probe:p%40ss@" + host,
		"http://probe:" + secret + "@" + tail + "@" + host + ":notaport",
		"http://probe:%ZZ@" + host,
	} {
		var runErr error
		out := captureStdout(t, func() { runErr = runStatus([]string{"--json", "--url", gateway}) })
		if runErr != nil {
			t.Fatalf("runStatus failed: %v", runErr)
		}
		for _, leaked := range []string{secret, tail, "p%40ss", "p@ss", "%ZZ"} {
			if strings.Contains(out, leaked) {
				t.Errorf("status printed %q from --url", leaked)
			}
		}
		var report StatusReport
		if err := json.Unmarshal([]byte(out), &report); err != nil {
			t.Fatalf("stdout is not a status report: %v", err)
		}
		if strings.Contains(report.Gateway.URL, "@") {
			t.Errorf("gateway.url still carries userinfo: %q", report.Gateway.URL)
		}
	}
}
