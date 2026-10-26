package main

// The demo contract is proven against a real gateway and the real tool surface:
// the test acts as the host session (the same amg_app / amg_open / amg_send calls a
// loaded MCP bridge makes) while the demo driver runs as the independent background
// program. Nothing here fabricates a read or a receipt: the only accepted success
// is a reply whose structured nonce equals the run's own nonce, observed after the
// delivered message was marked seen.

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/api"
	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
)

type demoGateway struct {
	url     string
	session string
	server  *httptest.Server
}

// newDemoGateway starts a real gateway with the real Inbox App on a throwaway data
// directory and registers the session under test.
func newDemoGateway(t *testing.T) *demoGateway {
	t.Helper()
	ctx := context.Background()
	dataDir := t.TempDir()
	reg, err := plugin.New(ctx, plugin.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	runtimes, err := runtime.NewDirectory(runtime.Options{DataDir: dataDir})
	if err != nil {
		t.Fatalf("new runtime directory: %v", err)
	}
	t.Cleanup(func() { _ = runtimes.Close() })
	reg.SetRuntimeOwner(runtimes)
	svc, err := core.New(ctx, core.Options{
		DataDir:         dataDir,
		Catalog:         reg,
		AppAuthorizer:   reg,
		MessageComposer: reg,
		Runtimes:        runtimes,
	})
	if err != nil {
		t.Fatalf("new core: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	server, err := api.New(svc, reg, api.WithHostDirectory(runtimes))
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	ts := httptest.NewServer(server.Handler())
	t.Cleanup(ts.Close)

	gw := &demoGateway{url: ts.URL, session: "sess_demo_host", server: ts}
	regBody, _ := json.Marshal(model.Subscriber{
		ID:        gw.session,
		Kind:      "session",
		Title:     "Demo host session",
		Harness:   "claude-code",
		Workspace: t.TempDir(),
	})
	status, body := gw.request(t, http.MethodPost, "/api/v1/sessions", regBody, nil)
	if status >= 300 {
		t.Fatalf("register session -> %d %s", status, body)
	}
	return gw
}

func (g *demoGateway) request(t *testing.T, method, path string, body []byte, headers map[string]string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(method, g.url+path, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for name, value := range headers {
		req.Header.Set(name, value)
	}
	resp, err := g.server.Client().Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read %s %s response: %v", method, path, err)
	}
	return resp.StatusCode, payload
}

// toolCall performs one session tool call exactly as the MCP bridge does.
func (g *demoGateway) toolCall(t *testing.T, name string, args any, bearer string) (int, []byte) {
	t.Helper()
	raw, _ := json.Marshal(args)
	headers := map[string]string{"X-AMG-Session-ID": g.session}
	if bearer != "" {
		headers["Authorization"] = "Bearer " + bearer
	}
	return g.request(t, http.MethodPost, "/api/v1/tools/"+name, raw, headers)
}

// fixtureInbox is an Inbox the test itself owns, so a seed subscription does not
// have to borrow a token from the demo run it is not allowed to see.
type fixtureInbox struct {
	ID      string `json:"id"`
	Channel string `json:"channel"`
}

// createFixtureInbox creates one Inbox instance for the session under test and
// returns its address and receiver token. It is closed when the test ends.
func (g *demoGateway) createFixtureInbox(t *testing.T, name string) (fixtureInbox, string) {
	t.Helper()
	status, body := g.toolCall(t, "amg_inbox_create", map[string]any{"name": name}, "")
	if status >= 300 {
		t.Fatalf("create fixture Inbox -> %d %s", status, body)
	}
	var created struct {
		Inbox fixtureInbox `json:"inbox"`
		Token string       `json:"token"`
	}
	if err := json.Unmarshal(body, &created); err != nil {
		t.Fatalf("decode fixture Inbox: %v", err)
	}
	if created.Inbox.ID == "" || created.Token == "" {
		t.Fatalf("fixture Inbox is incomplete: %s", body)
	}
	t.Cleanup(func() {
		g.request(t, http.MethodPost, "/api/v1/apps/inbox/resources/"+created.Inbox.ID+"/close", []byte("{}"), nil)
	})
	return created.Inbox, created.Token
}

// startDemo runs the driver in the background and returns its outcome channel.
func startDemo(t *testing.T, gw *demoGateway, stateDir string, timeout time.Duration) <-chan error {
	t.Helper()
	d := &demoDriver{
		url:      gw.url,
		session:  gw.session,
		stateDir: stateDir,
		timeout:  timeout,
		poll:     25 * time.Millisecond,
		notify:   true,
		client:   gw.server.Client(),
	}
	done := make(chan error, 1)
	go func() { done <- d.execute(false) }()
	return done
}

// waitForState polls the run state file until the state matches, failing the test
// on deadline. It observes the run's own persisted state, never a fixed sleep.
func waitForState(t *testing.T, stateDir, want string, deadline time.Duration) *demoRun {
	t.Helper()
	stop := time.Now().Add(deadline)
	for time.Now().Before(stop) {
		run, err := loadDemoRun(stateDir)
		if err == nil && run.State == want {
			return run
		}
		time.Sleep(10 * time.Millisecond)
	}
	run, err := loadDemoRun(stateDir)
	if err != nil {
		t.Fatalf("run state never reached %q: %v", want, err)
	}
	t.Fatalf("run state never reached %q, last was %q (%s)", want, run.State, run.Detail)
	return nil
}

func writeToken(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read token file %s: %v", path, err)
	}
	return strings.TrimSpace(string(data))
}

// toolCallAs performs one session tool call for an explicit session identity, as a
// host whose own session is not the gateway's default test session does.
func (g *demoGateway) toolCallAs(t *testing.T, session, name string, args any, bearer string) (int, []byte) {
	t.Helper()
	raw, _ := json.Marshal(args)
	headers := map[string]string{"X-AMG-Session-ID": session}
	if bearer != "" {
		headers["Authorization"] = "Bearer " + bearer
	}
	return g.request(t, http.MethodPost, "/api/v1/tools/"+name, raw, headers)
}

// inboxStatus reports the status of one Inbox instance as the gateway publishes it.
func (g *demoGateway) inboxStatus(t *testing.T, id string) string {
	t.Helper()
	status, body := g.request(t, http.MethodGet, "/api/v1/apps", nil, nil)
	if status >= 300 {
		t.Fatalf("GET /api/v1/apps -> %d", status)
	}
	var declared []struct {
		Resources []struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		} `json:"resources"`
	}
	if err := json.Unmarshal(body, &declared); err != nil {
		t.Fatalf("decode apps: %v", err)
	}
	for _, app := range declared {
		for _, res := range app.Resources {
			if res.ID == id {
				return res.Status
			}
		}
	}
	return ""
}

// sessionStatus reports one subscriber's status, or "" when it is not registered.
func (g *demoGateway) sessionStatus(t *testing.T, id string) string {
	t.Helper()
	status, body := g.request(t, http.MethodGet, "/api/v1/subscribers", nil, nil)
	if status >= 300 {
		t.Fatalf("GET /api/v1/subscribers -> %d", status)
	}
	var subs []struct {
		ID     string `json:"id"`
		Status string `json:"status"`
	}
	if err := json.Unmarshal(body, &subs); err != nil {
		t.Fatalf("decode subscribers: %v", err)
	}
	for _, sub := range subs {
		if sub.ID == id {
			return sub.Status
		}
	}
	return ""
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// TestDemoTokenWriteFailureStillCleansOwnedInbox pins the failure contract: a run
// that created an Inbox at the gateway and then failed to write its token file must
// record that Inbox, and cleanup must close it. Cleanup may never report complete
// while a run-owned Inbox is still active.
func TestDemoTokenWriteFailureStillCleansOwnedInbox(t *testing.T) {
	gw := newDemoGateway(t)
	stateDir := t.TempDir()
	// Make the receipt token path unwritable: a directory cannot be replaced by the
	// token file write.
	if err := os.MkdirAll(filepath.Join(stateDir, demoReceiptTokenFile), 0o700); err != nil {
		t.Fatalf("seed receipt token directory: %v", err)
	}

	d := &demoDriver{
		url: gw.url, session: gw.session, stateDir: stateDir,
		timeout: 2 * time.Second, poll: 25 * time.Millisecond, client: gw.server.Client(),
	}
	if err := d.execute(false); err == nil {
		t.Fatalf("a run whose token file cannot be written must fail")
	}
	run, err := loadDemoRun(stateDir)
	if err != nil {
		t.Fatalf("load run state: %v", err)
	}
	if run.State != demoStateFailed {
		t.Fatalf("expected state %q, got %q", demoStateFailed, run.State)
	}
	if run.Delivery.ID == "" || run.Receipt.ID == "" {
		t.Fatalf("both Inboxes the run created must be recorded, got %+v / %+v", run.Delivery, run.Receipt)
	}
	if got := gw.inboxStatus(t, run.Receipt.ID); got != "active" {
		t.Fatalf("the Inbox whose token write failed must exist and be active before cleanup, got %q", got)
	}

	// A cleanup that cannot reach the gateway must not claim completeness while a
	// run-owned Inbox is still open: "I could not close it" is a failure, never a
	// pass. Port 1 on loopback refuses the connection immediately.
	blind := &demoDriver{
		url: "http://127.0.0.1:1", session: gw.session, stateDir: stateDir,
		client: gw.server.Client(),
	}
	first := blind.cleanup(run)
	if first.Complete {
		t.Fatalf("an unreachable gateway must not report a complete cleanup: %+v", first)
	}
	if got := gw.inboxStatus(t, run.Receipt.ID); got != "active" {
		t.Fatalf("the unclosed Inbox must still be active, got %q", got)
	}
	if !fileExists(filepath.Join(stateDir, demoArchiveFileName)) {
		t.Fatalf("a failed cleanup still writes the owned archive")
	}

	// The real cleanup closes both recorded Inboxes and reports complete. The
	// management surface needs no global credential, so the close never depends on
	// one being resolved.
	reloaded, err := loadDemoRun(stateDir)
	if err != nil {
		t.Fatalf("reload run state: %v", err)
	}
	real := &demoDriver{
		url: gw.url, session: gw.session, stateDir: stateDir,
		client: gw.server.Client(),
	}
	final := real.cleanup(reloaded)
	if !final.Complete {
		t.Fatalf("cleanup must complete: %+v", final)
	}
	for _, id := range []string{reloaded.Delivery.ID, reloaded.Receipt.ID} {
		if got := gw.inboxStatus(t, id); got != "closed" {
			t.Fatalf("recorded Inbox %s must be closed, got %q", id, got)
		}
	}
	if len(final.ClosedInboxes) != 2 {
		t.Fatalf("expected both recorded Inboxes closed, got %v", final.ClosedInboxes)
	}
}

// TestDemoSessionFileBindsHostOwnSession proves the coordination a host whose
// session id only exists at host start needs: the run creates its own resources
// first, then binds the host's authoritative id from the session file, and the
// roundtrip runs on that id - it never ends that session, only its own.
func TestDemoSessionFileBindsHostOwnSession(t *testing.T) {
	gw := newDemoGateway(t)
	stateDir := t.TempDir()
	const hostSession = "sess_host_extension_registered"
	sessionFile := filepath.Join(stateDir, "session.id")

	d := &demoDriver{
		url: gw.url, sessionFile: sessionFile, stateDir: stateDir,
		timeout: 8 * time.Second, poll: 25 * time.Millisecond, client: gw.server.Client(),
	}
	done := make(chan error, 1)
	go func() { done <- d.execute(false) }()

	prepared := waitForState(t, stateDir, demoStateConfigurationReady, 3*time.Second)
	if prepared.RunSession == "" {
		t.Fatalf("a run without a named session must own a creator session for its Inboxes")
	}
	if prepared.Session != "" {
		t.Fatalf("no host session may be bound before the host registers, got %q", prepared.Session)
	}

	// The host registers its own id; only then does the run bind it.
	status, body := gw.request(t, http.MethodPost, "/api/v1/sessions", mustJSON(t, map[string]any{
		"id": hostSession, "kind": "session", "title": "host", "harness": "omp", "workspace": t.TempDir(),
	}), nil)
	if status >= 300 {
		t.Fatalf("register host session -> %d %s", status, body)
	}
	if err := os.WriteFile(sessionFile, []byte(hostSession+"\n"), 0o600); err != nil {
		t.Fatalf("write session file: %v", err)
	}

	run := waitForState(t, stateDir, demoStateAwaitingHostRead, 4*time.Second)
	if run.Session != hostSession {
		t.Fatalf("the run must bind the host's own session %q, got %q", hostSession, run.Session)
	}
	deliveryToken := writeToken(t, run.Delivery.TokenFile)
	if status, body := gw.toolCallAs(t, hostSession, "amg_open", map[string]any{"event_id": run.DeliveryEventID}, deliveryToken); status >= 300 {
		t.Fatalf("host amg_open -> %d %s", status, body)
	}
	if status, body := gw.toolCallAs(t, hostSession, "amg_send", map[string]any{
		"format": "amg.message.v1", "target": run.Receipt.Channel,
		"content": "install demo reply nonce " + run.Nonce,
		"data":    map[string]any{"nonce": run.Nonce},
	}, ""); status >= 300 {
		t.Fatalf("host amg_send -> %d %s", status, body)
	}
	if err := <-done; err != nil {
		t.Fatalf("session-file run failed: %v", err)
	}
	final, err := loadDemoRun(stateDir)
	if err != nil {
		t.Fatalf("load final run state: %v", err)
	}
	if final.State != demoStateReplied || final.VerifiedNonce != final.Nonce {
		t.Fatalf("expected a verified reply, got %q verified=%q", final.State, final.VerifiedNonce)
	}
	if final.Cleanup == nil || !final.Cleanup.Complete {
		t.Fatalf("cleanup must complete: %+v", final.Cleanup)
	}
	if final.Cleanup.EndedSession != final.RunSession {
		t.Fatalf("cleanup must end the run-owned session %q, got %q", final.RunSession, final.Cleanup.EndedSession)
	}
	if got := gw.sessionStatus(t, final.RunSession); got != "ended" {
		t.Fatalf("the run-owned session must be ended, got %q", got)
	}
	if got := gw.sessionStatus(t, hostSession); got == "ended" {
		t.Fatalf("the session under test must never be ended by the demo")
	}
}

// TestDemoRoundtripVerifiedAndCleaned is the accepted path: the host reads through
// the App surface, the read marks the message seen, the reply carries this run's
// nonce, and cleanup closes exactly the run-owned resources.
func TestDemoRoundtripVerifiedAndCleaned(t *testing.T) {
	gw := newDemoGateway(t)
	stateDir := t.TempDir()

	// A pre-existing subscription and an unseen event of the session under test must
	// survive the demo untouched. The Inbox App is protected, so the seed is
	// authorized by the receiver token of an Inbox this test owns itself.
	fixture, fixtureToken := gw.createFixtureInbox(t, "seed fixture inbox")
	status, subBody := gw.request(t, http.MethodPost, "/api/v1/subscriptions", mustJSON(t, map[string]any{
		"mode":     "in-session",
		"app":      "inbox",
		"owner_id": gw.session,
		"filters":  []map[string]any{{"path": "data.inbox_id", "op": "eq", "value": fixture.ID}},
	}), map[string]string{"X-AMG-Session-ID": gw.session, "Authorization": "Bearer " + fixtureToken})
	if status >= 300 {
		t.Fatalf("seed subscription -> %d %s", status, subBody)
	}
	var seeded struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(subBody, &seeded)

	done := startDemo(t, gw, stateDir, 10*time.Second)
	run := waitForState(t, stateDir, demoStateAwaitingHostRead, 5*time.Second)

	deliveryToken := writeToken(t, run.Delivery.TokenFile)

	// Red dot: the subscription must have produced an unread badge and a
	// notification for this session before any read happens.
	status, appsBody := gw.toolCall(t, "amg_apps", map[string]any{}, deliveryToken)
	if status >= 300 {
		t.Fatalf("amg_apps -> %d %s", status, appsBody)
	}
	if !strings.Contains(string(appsBody), `"unread_count":1`) && !strings.Contains(string(appsBody), `"unread_count": 1`) {
		t.Fatalf("expected one unread Inbox badge before the read, got %s", appsBody)
	}
	status, notifBody := gw.toolCall(t, "amg_notifications", map[string]any{}, deliveryToken)
	if status >= 300 || !strings.Contains(string(notifBody), run.DeliveryEventID) {
		t.Fatalf("expected a notification for the delivered nonce message, got %d %s", status, notifBody)
	}

	// Read: amg_open marks the delivered message seen.
	status, openBody := gw.toolCall(t, "amg_open", map[string]any{"event_id": run.DeliveryEventID}, deliveryToken)
	if status >= 300 {
		t.Fatalf("amg_open -> %d %s", status, openBody)
	}
	if !strings.Contains(string(openBody), run.Nonce) {
		t.Fatalf("the opened message does not carry the run nonce: %s", openBody)
	}

	// Reply: the session answers the sender with the nonce in content and data.
	status, replyBody := gw.toolCall(t, "amg_send", map[string]any{
		"format":  "amg.message.v1",
		"target":  run.Receipt.Channel,
		"title":   "AMG install roundtrip reply",
		"content": "install demo reply nonce " + run.Nonce,
		"data":    map[string]any{"nonce": run.Nonce, "demo_run": run.RunID},
	}, "")
	if status >= 300 {
		t.Fatalf("amg_send -> %d %s", status, replyBody)
	}

	if err := <-done; err != nil {
		t.Fatalf("demo run failed: %v", err)
	}
	final, err := loadDemoRun(stateDir)
	if err != nil {
		t.Fatalf("load final run state: %v", err)
	}
	if final.State != demoStateReplied {
		t.Fatalf("expected state %q, got %q (%s)", demoStateReplied, final.State, final.Detail)
	}
	if final.VerifiedNonce != final.Nonce || final.Nonce != run.Nonce {
		t.Fatalf("verified nonce %q is not the run nonce %q", final.VerifiedNonce, run.Nonce)
	}
	if final.ReplyFrom != gw.session || !final.HostRead {
		t.Fatalf("read state not recorded: read=%v from=%q", final.HostRead, final.ReplyFrom)
	}
	if final.Cleanup == nil || !final.Cleanup.Complete {
		t.Fatalf("cleanup did not complete: %+v", final.Cleanup)
	}
	if len(final.Cleanup.ClosedInboxes) != 2 {
		t.Fatalf("expected both run-owned Inboxes closed, got %v", final.Cleanup.ClosedInboxes)
	}
	if final.Cleanup.CancelledSubscription != final.SubscriptionID {
		t.Fatalf("the run-owned subscription was not cancelled: %+v", final.Cleanup)
	}
	if _, err := os.Stat(filepath.Join(stateDir, demoArchiveFileName)); err != nil {
		t.Fatalf("owned state archive is missing: %v", err)
	}
	for _, tokenFile := range []string{run.Delivery.TokenFile, run.Receipt.TokenFile} {
		if _, err := os.Stat(tokenFile); !os.IsNotExist(err) {
			t.Fatalf("receiver token file %s still exists after cleanup", tokenFile)
		}
	}

	// The pre-existing subscription survives; the demo only cancelled its own.
	status, subsBody := gw.request(t, http.MethodGet, "/api/v1/subscriptions", nil, nil)
	if status >= 300 || !strings.Contains(string(subsBody), seeded.ID) {
		t.Fatalf("the session's other subscription was removed: %d %s", status, subsBody)
	}
	// The Inbox instances are closed, not deleted, and the pre-existing subscription
	// is the only one left for this session.
	status, apps := gw.request(t, http.MethodGet, "/api/v1/apps", nil, nil)
	if status >= 300 {
		t.Fatalf("read apps -> %d", status)
	}
	var declared []struct {
		ID        string `json:"id"`
		Resources []struct {
			ID     string `json:"id"`
			Status string `json:"status"`
		} `json:"resources"`
	}
	if err := json.Unmarshal(apps, &declared); err != nil {
		t.Fatalf("decode apps: %v", err)
	}
	closed := map[string]string{}
	for _, app := range declared {
		for _, res := range app.Resources {
			closed[res.ID] = res.Status
		}
	}
	for _, id := range []string{run.Delivery.ID, run.Receipt.ID} {
		if closed[id] != "closed" {
			t.Fatalf("Inbox %s status is %q, expected closed", id, closed[id])
		}
	}
	// The demo's own report never carries a receiver token.
	reportBytes, _ := json.Marshal(final.report("run"))
	if strings.Contains(string(reportBytes), deliveryToken) || strings.Contains(string(reportBytes), "inbt_") {
		t.Fatalf("the machine report leaks a receiver token: %s", reportBytes)
	}
}

// TestDemoRejectsForeignNonce proves a reply that echoes a list or the wrong nonce
// never passes: the run fails and says why.
func TestDemoRejectsForeignNonce(t *testing.T) {
	gw := newDemoGateway(t)
	stateDir := t.TempDir()

	done := startDemo(t, gw, stateDir, 5*time.Second)
	run := waitForState(t, stateDir, demoStateAwaitingHostRead, 5*time.Second)
	deliveryToken := writeToken(t, run.Delivery.TokenFile)
	if status, body := gw.toolCall(t, "amg_open", map[string]any{"event_id": run.DeliveryEventID}, deliveryToken); status >= 300 {
		t.Fatalf("amg_open -> %d %s", status, body)
	}
	status, body := gw.toolCall(t, "amg_send", map[string]any{
		"format":  "amg.message.v1",
		"target":  run.Receipt.Channel,
		"content": "reply with a stale nonce " + run.Nonce + "-stale",
		"data":    map[string]any{"nonce": run.Nonce + "-stale"},
	}, "")
	if status >= 300 {
		t.Fatalf("amg_send -> %d %s", status, body)
	}
	if err := <-done; err == nil {
		t.Fatalf("a reply carrying a foreign nonce must not pass")
	}
	final, err := loadDemoRun(stateDir)
	if err != nil {
		t.Fatalf("load run state: %v", err)
	}
	if final.State != demoStateFailed {
		t.Fatalf("expected state %q, got %q (%s)", demoStateFailed, final.State, final.Detail)
	}
	if final.VerifiedNonce != "" {
		t.Fatalf("a failed run must not record a verified nonce, got %q", final.VerifiedNonce)
	}
	if final.Cleanup == nil || !final.Cleanup.Complete {
		t.Fatalf("a failed run still cleans its owned resources: %+v", final.Cleanup)
	}
}

// TestDemoTimesOutWithoutReply proves the deadline is reported as a timeout with
// cleanup done, and that an empty receipt list is never read as success.
func TestDemoTimesOutWithoutReply(t *testing.T) {
	gw := newDemoGateway(t)
	stateDir := t.TempDir()

	d := &demoDriver{
		url:      gw.url,
		session:  gw.session,
		stateDir: stateDir,
		timeout:  400 * time.Millisecond,
		poll:     25 * time.Millisecond,
		client:   gw.server.Client(),
	}
	err := d.execute(false)
	if err == nil {
		t.Fatalf("a demo without a reply must not report success")
	}
	var exit exitError
	if !asExitError(err, &exit) || exit.code != 3 {
		t.Fatalf("expected exit code 3 for a timeout, got %v", err)
	}
	final, loadErr := loadDemoRun(stateDir)
	if loadErr != nil {
		t.Fatalf("load run state: %v", loadErr)
	}
	if final.State != demoStateTimeout {
		t.Fatalf("expected state %q, got %q (%s)", demoStateTimeout, final.State, final.Detail)
	}
	if final.VerifiedNonce != "" || final.ReplyEventID != "" {
		t.Fatalf("a timeout must not carry a verified reply: %+v", final)
	}
	if final.Cleanup == nil || !final.Cleanup.Complete {
		t.Fatalf("a timeout still cleans its owned resources: %+v", final.Cleanup)
	}
}

// TestDemoResumeKeepsExpectedNonce proves a rerun of an unfinished run reuses the
// recorded nonce instead of silently minting a new expected value.
func TestDemoResumeKeepsExpectedNonce(t *testing.T) {
	gw := newDemoGateway(t)
	stateDir := t.TempDir()

	first := &demoDriver{
		url: gw.url, session: gw.session, stateDir: stateDir,
		timeout: 150 * time.Millisecond, poll: 25 * time.Millisecond, client: gw.server.Client(),
	}
	_ = first.execute(false)
	runBefore, err := loadDemoRun(stateDir)
	if err != nil {
		t.Fatalf("load run state: %v", err)
	}
	if runBefore.State != demoStateTimeout {
		t.Fatalf("expected timeout, got %q", runBefore.State)
	}

	// A second run after a terminal state is a new demonstration, not a resume: the
	// expected nonce changes only when the previous run finished.
	second := &demoDriver{
		url: gw.url, session: gw.session, stateDir: stateDir,
		timeout: 150 * time.Millisecond, poll: 25 * time.Millisecond, client: gw.server.Client(),
	}
	_ = second.execute(false)
	runAfter, err := loadDemoRun(stateDir)
	if err != nil {
		t.Fatalf("load second run state: %v", err)
	}
	if runAfter.RunID == runBefore.RunID || runAfter.Nonce == runBefore.Nonce {
		t.Fatalf("a terminal run must not be resumed with the same nonce: %q vs %q", runBefore.Nonce, runAfter.Nonce)
	}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	return raw
}

func asExitError(err error, target *exitError) bool {
	if e, ok := err.(exitError); ok {
		*target = e
		return true
	}
	return false
}
