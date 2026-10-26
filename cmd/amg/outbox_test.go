package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/outbox"
)

const cliSendPayload = `{"format":"amg.message.v1","target":"inbox.inb_cli","content":"offline hello","data":{"order_id":9007199254740993}}`

func mustRunOffline(t *testing.T, args ...string) string {
	t.Helper()
	var out string
	var runErr error
	out = captureStdout(t, func() { runErr = run(args) })
	if runErr != nil {
		t.Fatalf("run %v: %v", args, runErr)
	}
	return out
}

func decodeAck(t *testing.T, raw string) offlineAck {
	t.Helper()
	var ack offlineAck
	if err := json.Unmarshal([]byte(raw), &ack); err != nil {
		t.Fatalf("ack %q does not decode: %v", raw, err)
	}
	return ack
}

func TestOfflineEnqueueAckIsALocalQueueNotASend(t *testing.T) {
	dir := t.TempDir()
	out := mustRunOffline(t,
		"tool", "amg_send", "--offline",
		"--outbox-dir", dir,
		"--session", "sess_cli",
		"--json", cliSendPayload,
	)
	ack := decodeAck(t, out)
	if !ack.Enqueued || ack.Delivery != "local-queued" || ack.State != outbox.StatePending {
		t.Fatalf("ack = %+v, want a durable local enqueue", ack)
	}
	if !strings.Contains(ack.Note, "not a Hub send") {
		t.Fatalf("ack must say the gateway has not seen the message: %+v", ack)
	}
	if ack.Entry.OperationID == "" || ack.Entry.PayloadHash == "" || ack.Entry.PayloadBytes == 0 {
		t.Fatalf("ack lost the operation identity: %+v", ack.Entry)
	}
	if ack.Entry.Target != "inbox.inb_cli" {
		t.Fatalf("ack target = %q", ack.Entry.Target)
	}
	if ack.QueueBytes == 0 {
		t.Fatalf("ack must report the committed queue size: %+v", ack)
	}
	if ack.OutboxDir != dir {
		t.Fatalf("ack outbox dir = %q, want %q", ack.OutboxDir, dir)
	}

	statusRaw := mustRunOffline(t, "outbox", "status", "--outbox-dir", dir)
	var status outboxStatus
	if err := json.Unmarshal([]byte(statusRaw), &status); err != nil {
		t.Fatalf("status %q does not decode: %v", statusRaw, err)
	}
	if status.Counts[outbox.StatePending] != 1 || len(status.Entries) != 1 {
		t.Fatalf("status = %+v, want one pending entry", status)
	}
	for _, leaked := range []string{"offline hello", "9007199254740993"} {
		if strings.Contains(statusRaw, leaked) {
			t.Fatalf("status leaked the queued payload: %s", statusRaw)
		}
	}
}

func TestOfflineRejectsEverythingButAmgSend(t *testing.T) {
	dir := t.TempDir()
	err := run([]string{"tool", "amg_apps", "--offline", "--outbox-dir", dir, "--session", "sess_cli", "--json", "{}"})
	if err == nil || !strings.Contains(err.Error(), "amg_send") {
		t.Fatalf("offline on another tool = %v, want an amg_send-only refusal", err)
	}
	err = run([]string{"tool", "amg_send", "--offline", "--outbox-dir", dir, "--json", cliSendPayload})
	if err == nil || !strings.Contains(err.Error(), "session") {
		t.Fatalf("offline without a session = %v, want a session requirement", err)
	}
	err = run([]string{"tool", "amg_send", "--session", "sess_cli", "--outbox-dir", dir, "--json", cliSendPayload})
	if err == nil || !strings.Contains(err.Error(), "--offline") {
		t.Fatalf("--outbox-dir without --offline = %v, want an opt-in refusal", err)
	}
}

func TestOfflineRejectsAWrongTopLevelCommand(t *testing.T) {
	dir := t.TempDir()
	err := run([]string{"session", "amg_send", "--offline", "--outbox-dir", dir, "--session", "sess_cli", "--json", cliSendPayload})
	if err == nil || !strings.Contains(err.Error(), "tool amg_send") {
		t.Fatalf("misplaced --offline = %v, want a refusal naming `tool amg_send`", err)
	}
	statusRaw := mustRunOffline(t, "outbox", "status", "--outbox-dir", dir)
	var status outboxStatus
	if err := json.Unmarshal([]byte(statusRaw), &status); err != nil {
		t.Fatalf("status does not decode: %v", err)
	}
	if len(status.Entries) != 0 {
		t.Fatalf("a misplaced command wrote the queue: %+v", status)
	}
}

func TestOfflineInvalidPayloadLeavesTheQueueUntouched(t *testing.T) {
	dir := t.TempDir()
	err := run([]string{
		"tool", "amg_send", "--offline", "--outbox-dir", dir, "--session", "sess_cli",
		"--json", `{"format":"amg.message.v1","target":"inbox.inb_cli"}`,
	})
	if err == nil {
		t.Fatal("a payload without content must be refused")
	}
	err = run([]string{
		"tool", "amg_send", "--offline", "--outbox-dir", dir, "--session", "sess_cli",
		"--json", `{"format":"amg.message.v1","target":"inbox.inb_cli","content":"x","from":"spoofed"}`,
	})
	if err == nil {
		t.Fatal("a forged sender must be refused")
	}
	statusRaw := mustRunOffline(t, "outbox", "status", "--outbox-dir", dir)
	var status outboxStatus
	if err := json.Unmarshal([]byte(statusRaw), &status); err != nil {
		t.Fatalf("status does not decode: %v", err)
	}
	if len(status.Entries) != 0 {
		t.Fatalf("rejected payloads changed the queue: %+v", status)
	}
}

// fakeFlushGateway records what a flush put on the wire and answers like Core.
type fakeFlushGateway struct {
	server    *httptest.Server
	sessionID []string
	operation []string
	tokens    []string
	payloads  []string
	found     bool
}

func newFakeFlushGateway(t *testing.T) *fakeFlushGateway {
	t.Helper()
	gateway := &fakeFlushGateway{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/operations/receipt", func(w http.ResponseWriter, r *http.Request) {
		gateway.sessionID = append(gateway.sessionID, r.Header.Get("X-AMG-Session-ID"))
		gateway.operation = append(gateway.operation, r.Header.Get("Idempotency-Key"))
		gateway.tokens = append(gateway.tokens, r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"found":%t,"matches":0,"retention_seconds":3600}`, gateway.found)
	})
	mux.HandleFunc("POST /api/v1/tools/amg_send", func(w http.ResponseWriter, r *http.Request) {
		gateway.sessionID = append(gateway.sessionID, r.Header.Get("X-AMG-Session-ID"))
		gateway.operation = append(gateway.operation, r.Header.Get("Idempotency-Key"))
		gateway.tokens = append(gateway.tokens, r.Header.Get("Authorization"))
		body := make([]byte, 0)
		buf := make([]byte, 4096)
		for {
			n, err := r.Body.Read(buf)
			body = append(body, buf[:n]...)
			if err != nil {
				break
			}
		}
		gateway.payloads = append(gateway.payloads, string(body))
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"id":"evt_cli_%d"}`, len(gateway.payloads))
	})
	gateway.server = httptest.NewServer(mux)
	t.Cleanup(gateway.server.Close)
	return gateway
}

func TestOutboxFlushReplaysThePersistedOperationIdentity(t *testing.T) {
	dir := t.TempDir()
	ack := decodeAck(t, mustRunOffline(t,
		"tool", "amg_send", "--offline", "--outbox-dir", dir, "--session", "sess_cli",
		"--json", cliSendPayload,
	))
	tokenPath := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenPath, []byte("fresh-bearer-token\n"), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}
	gateway := newFakeFlushGateway(t)

	out := mustRunOffline(t,
		"outbox", "flush", "--outbox-dir", dir,
		"--url", gateway.server.URL, "--token-file", tokenPath,
	)
	var report outboxFlushOutput
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("flush report %q does not decode: %v", out, err)
	}
	if report.Confirmed != 1 || report.Processed != 1 || report.Stopped != "" {
		t.Fatalf("report = %+v, want one confirmation", report)
	}
	if len(gateway.operation) != 2 {
		t.Fatalf("wire calls = %v, want a receipt then a send", gateway.operation)
	}
	for _, operation := range gateway.operation {
		if operation != ack.Entry.OperationID {
			t.Fatalf("wire operation = %q, want the persisted %q", operation, ack.Entry.OperationID)
		}
	}
	for _, session := range gateway.sessionID {
		if session != "sess_cli" {
			t.Fatalf("wire session = %q, want the queued caller", session)
		}
	}
	for _, token := range gateway.tokens {
		if token != "Bearer fresh-bearer-token" {
			t.Fatalf("wire token = %q, want the token read at flush time", token)
		}
	}

	statusRaw := mustRunOffline(t, "outbox", "status", "--outbox-dir", dir)
	var status outboxStatus
	if err := json.Unmarshal([]byte(statusRaw), &status); err != nil {
		t.Fatalf("status does not decode: %v", err)
	}
	if status.Counts[outbox.StateConfirmed] != 1 || status.Entries[0].ConfirmedEventID == "" {
		t.Fatalf("status = %+v, want a confirmed entry", status)
	}
	if strings.Contains(statusRaw, "fresh-bearer-token") {
		t.Fatalf("status leaked the credential: %s", statusRaw)
	}

	// The credential is read per flush and never written into the queue.
	files, err := filepath.Glob(filepath.Join(dir, "**", "*"))
	if err != nil {
		t.Fatalf("glob queue: %v", err)
	}
	for _, file := range files {
		info, err := os.Stat(file)
		if err != nil || info.IsDir() {
			continue
		}
		raw, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		if strings.Contains(string(raw), "fresh-bearer-token") {
			t.Fatalf("the queue persisted the credential in %s", file)
		}
	}
}

func TestOutboxFlushSameContentDifferentOperationsAreIndependent(t *testing.T) {
	dir := t.TempDir()
	first := decodeAck(t, mustRunOffline(t,
		"tool", "amg_send", "--offline", "--outbox-dir", dir, "--session", "sess_cli", "--json", cliSendPayload,
	))
	second := decodeAck(t, mustRunOffline(t,
		"tool", "amg_send", "--offline", "--outbox-dir", dir, "--session", "sess_cli", "--json", cliSendPayload,
	))
	if first.Entry.OperationID == second.Entry.OperationID {
		t.Fatal("two explicit offline sends must be two operations with distinct identities")
	}
	gateway := newFakeFlushGateway(t)
	out := mustRunOffline(t, "outbox", "flush", "--outbox-dir", dir, "--url", gateway.server.URL)
	var report outboxFlushOutput
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("flush report does not decode: %v", err)
	}
	if report.Confirmed != 2 || len(gateway.payloads) != 2 {
		t.Fatalf("report = %+v, sends = %d; both operations must be delivered", report, len(gateway.payloads))
	}
	distinct := map[string]bool{}
	for _, operation := range gateway.operation {
		distinct[operation] = true
	}
	if len(distinct) != 2 {
		t.Fatalf("wire operations = %v, want two distinct identities", gateway.operation)
	}
}

func TestOutboxFlushLimitCapsWithoutBackgroundRetry(t *testing.T) {
	dir := t.TempDir()
	for i := range 3 {
		mustRunOffline(t,
			"tool", "amg_send", "--offline", "--outbox-dir", dir, "--session", "sess_cli",
			"--json", fmt.Sprintf(`{"format":"amg.message.v1","target":"inbox.inb_cli","content":"msg %d"}`, i),
		)
	}
	gateway := newFakeFlushGateway(t)
	out := mustRunOffline(t, "outbox", "flush", "--outbox-dir", dir, "--url", gateway.server.URL, "--limit", "2")
	var report outboxFlushOutput
	if err := json.Unmarshal([]byte(out), &report); err != nil {
		t.Fatalf("flush report does not decode: %v", err)
	}
	if report.Processed != 2 || report.Confirmed != 2 {
		t.Fatalf("report = %+v, want the cap honoured", report)
	}
	statusRaw := mustRunOffline(t, "outbox", "status", "--outbox-dir", dir)
	var status outboxStatus
	if err := json.Unmarshal([]byte(statusRaw), &status); err != nil {
		t.Fatalf("status does not decode: %v", err)
	}
	if status.Counts[outbox.StatePending] != 1 || status.Counts[outbox.StateConfirmed] != 2 {
		t.Fatalf("status = %+v, want one entry left for an explicit next run", status.Counts)
	}
}
