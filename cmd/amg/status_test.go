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

func TestStatusRequiresJSONFlag(t *testing.T) {
	err := runStatus([]string{"--url", "http://127.0.0.1:17890"})
	if err == nil || !strings.Contains(err.Error(), "--json") {
		t.Fatalf("runStatus without --json = %v, want a --json error", err)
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
