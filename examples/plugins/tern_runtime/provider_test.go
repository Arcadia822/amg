package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// localCreateRequest builds one valid local create request.
func localCreateRequest(home, instruction string) RuntimeCreateRequest {
	return RuntimeCreateRequest{
		RequestID:   "rtreq_0123456789abcdef01234567",
		TriggerID:   "trg_1",
		Runtime:     RuntimeIDLocal,
		Harness:     "omp",
		Workspace:   filepath.Join(home, "workspace"),
		Instruction: instruction,
		GatewayURL:  "http://127.0.0.1:60037",
		Event: RuntimeEvent{
			ID:      "evt_1",
			AppID:   "inbox",
			Type:    "inbox.message",
			Channel: "inbox.res-1",
			Summary: RuntimeSummary{Title: "Build failed", Body: "job 7"},
		},
	}
}

func TestCreateSessionRejectionsHappenBeforeAnyNativeMutation(t *testing.T) {
	logPath := enableInvocationLog(t)
	fakeExtension(t)
	script := writeFakeTern(t, fakeTernOptions{
		Listing: emptyListingJSON(),
		Tree:    emptyTreeJSON(),
		Create:  `{"session":17,"tab":18,"block":19}`,
	})

	cases := []struct {
		name string
		req  RuntimeCreateRequest
	}{
		{"missing request id", RuntimeCreateRequest{Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/ws"}},
		{"unknown runtime", RuntimeCreateRequest{RequestID: "rtreq_x", Runtime: "local", Harness: "omp", Workspace: "/tmp/ws"}},
		{"unsupported harness", RuntimeCreateRequest{RequestID: "rtreq_x", Runtime: RuntimeIDLocal, Harness: "claude", Workspace: "/tmp/ws"}},
		{"blank workspace", RuntimeCreateRequest{RequestID: "rtreq_x", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "   "}},
		{"relative workspace", RuntimeCreateRequest{RequestID: "rtreq_x", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "workspace"}},
		{"home-relative workspace", RuntimeCreateRequest{RequestID: "rtreq_x", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "~/workspace"}},
		{"unsafe request id", RuntimeCreateRequest{RequestID: "has space", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/ws"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))
			res, err := provider.HandleCreateSession(context.Background(), tc.req)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.Status != RuntimeStatusRejected {
				t.Fatalf("expected a rejection, got %q (%s)", res.Status, res.Error)
			}
			// A rejection before any dispatch owns no native session, so nothing
			// may be recorded for it and nothing native may have run.
			if _, ok := journal.GetRecord(tc.req.RequestID); ok && tc.req.RequestID != "" {
				t.Errorf("a pre-dispatch rejection must not write a journal record")
			}
			if invocations := readInvocations(t, logPath); len(invocations) != 0 {
				t.Errorf("a pre-dispatch rejection ran a native command: %v", invocations)
			}
		})
	}
}

func TestCreateSessionRejectsOversizedInputBeforeDispatch(t *testing.T) {
	logPath := enableInvocationLog(t)
	fakeExtension(t)
	provider, journal, _ := newTestProvider(t, withLocalTern("/nonexistent/tern", nil))

	req := localCreateRequest(t.TempDir(), strings.Repeat("x", maxInitialInputBytes+1))
	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusRejected {
		t.Fatalf("expected a rejection for an input above the provider's bound, got %q", res.Status)
	}

	rec, ok := journal.GetRecord(req.RequestID)
	if !ok || rec.State != RuntimeStatusRejected {
		t.Fatalf("an oversized input rejection must be recorded as a rejection, got %+v", rec)
	}
	if invocations := readInvocations(t, logPath); len(invocations) != 0 {
		t.Errorf("an oversized input must be refused before any native command: %v", invocations)
	}
}

func TestCreateSessionRejectsUnreachableTarget(t *testing.T) {
	fakeExtension(t)
	provider, journal, _ := newTestProvider(t, withLocalTern("/nonexistent/tern", nil))

	req := localCreateRequest(t.TempDir(), "do the thing")
	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusRejected {
		t.Fatalf("expected a rejection for an unreachable target, got %q (%s)", res.Status, res.Error)
	}
	if rec, ok := journal.GetRecord(req.RequestID); !ok || rec.State != RuntimeStatusRejected {
		t.Errorf("an unreachable target must be recorded as a rejection, got %+v", rec)
	}
}

func TestLocalCreatePersistsObservedNativeFactsAndReportsTheRealArgv(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakeExtension(t)
	logPath := enableInvocationLog(t)

	req := localCreateRequest(home, "do the thing")
	sessionName, err := TernSessionName(req.RequestID)
	if err != nil {
		t.Fatalf("failed to derive the session name: %v", err)
	}

	// The stand-in behaves like a real target: no session exists until `new` runs,
	// so the create cannot collide with the fixture that describes its result.
	script := writeFakeTern(t, fakeTernOptions{
		Listing:       listingJSON(sessionName, 360777252865, 360777252867, req.Workspace),
		Tree:          treeJSON(360777252867, req.Workspace),
		Create:        `{"session":360777252865,"tab":360777252866,"block":360777252867}`,
		CreatedMarker: filepath.Join(t.TempDir(), "created"),
	})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, [][2]string{{"HTTPS_PROXY", "http://proxy.example:3128"}}))

	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusCreated {
		t.Fatalf("expected a created receipt, got %q (%s)", res.Status, res.Error)
	}

	wantRef := fmt.Sprintf("tern://%s/session/%s/block/%d", RuntimeIDLocal, sessionName, 360777252867)
	if res.SessionRef != wantRef {
		t.Errorf("session ref = %q, want %q", res.SessionRef, wantRef)
	}

	var entry RuntimeEntry
	if err := json.Unmarshal(res.Entry, &entry); err != nil {
		t.Fatalf("entry is not a runtime entry: %v", err)
	}
	wantEntry := []string{"/fake/local/tern", "ctl", "session", "switch", sessionName}
	if entry.Kind != "command" || !equalStrings(entry.Command, wantEntry) {
		t.Errorf("entry = %+v, want a command %v", entry, wantEntry)
	}

	rec, ok := journal.GetRecord(req.RequestID)
	if !ok {
		t.Fatalf("expected a journal record")
	}
	if rec.State != RuntimeStatusCreated || rec.NativeSessionID != 360777252865 || rec.NativeBlockID != 360777252867 {
		t.Errorf("recorded facts are not the observed native ones: %+v", rec)
	}

	// This run's own files are private where they must be.
	runDir := filepath.Join(home, RemoteDirectory, sessionName)
	for _, name := range []string{"omp/index.ts", "shared/hints.ts", "shared/endpoint.ts", "shared/sse.ts", "shared/tool_specs.ts", "shared/turn_hold.ts", "amg-session.yaml", "initial-input.md", "launch.sh"} {
		if _, err := os.Stat(filepath.Join(runDir, name)); err != nil {
			t.Errorf("expected the deployed %s: %v", name, err)
		}
	}
	overlay, err := os.ReadFile(filepath.Join(runDir, "amg-session.yaml"))
	if err != nil {
		t.Fatalf("failed to read the overlay: %v", err)
	}
	if string(overlay) != "autoResume: false\n" {
		t.Errorf("the overlay must be exactly the documented one-key document, got %q", overlay)
	}
	inputInfo, err := os.Stat(filepath.Join(runDir, "initial-input.md"))
	if err != nil {
		t.Fatalf("failed to stat the initial input: %v", err)
	}
	if mode := inputInfo.Mode().Perm(); mode != 0600 {
		t.Errorf("the initial input must be private, got %o", mode)
	}
	input, err := os.ReadFile(filepath.Join(runDir, "initial-input.md"))
	if err != nil {
		t.Fatalf("failed to read the initial input: %v", err)
	}
	if !strings.Contains(string(input), "do the thing") {
		t.Errorf("the initial input must carry the instruction, got %q", input)
	}

	// The launch script is this run's environment, and it is private: it may hold
	// a credential.
	launchPath := filepath.Join(runDir, "launch.sh")
	launchInfo, err := os.Stat(launchPath)
	if err != nil {
		t.Fatalf("failed to stat the launch script: %v", err)
	}
	if mode := launchInfo.Mode().Perm(); mode != 0600 {
		t.Errorf("the launch script must be private, got %o", mode)
	}
	launchBody, err := os.ReadFile(launchPath)
	if err != nil {
		t.Fatalf("failed to read the launch script: %v", err)
	}
	launchText := string(launchBody)
	for _, want := range []string{
		"export AMG_URL=" + req.GatewayURL,
		"export AMG_TRIGGER_ID=" + req.TriggerID,
		"export AMG_RUNTIME_ID=" + req.Runtime,
		"export AMG_HARNESS=omp",
		"export AMG_WORKSPACE=" + req.Workspace,
		"export HTTPS_PROXY=http://proxy.example:3128",
		"exec /fake/omp -e " + filepath.Join(runDir, "omp", "index.ts"),
		"--config " + filepath.Join(runDir, "amg-session.yaml"),
		"@" + filepath.Join(runDir, "initial-input.md"),
	} {
		if !strings.Contains(launchText, want) {
			t.Errorf("the launch script is missing %q:\n%s", want, launchText)
		}
	}

	// The native command names the interpreter and the script, and nothing else.
	created := findInvocation(t, logPath, "new")
	wantArgv := []string{
		"new", "session", sessionName,
		"--cwd", req.Workspace,
		"--keep-open", "--json", "--",
		"/bin/sh", launchPath,
	}
	if !equalStrings(created, wantArgv) {
		t.Errorf("create argv\n got %v\nwant %v", created, wantArgv)
	}

	// The invariant that keeps this run's environment out of every process
	// listing and out of the pane listing: no native command line may carry an
	// environment assignment or a credential-bearing value.
	for _, invocation := range readInvocations(t, logPath) {
		for _, arg := range invocation {
			if strings.Contains(arg, "HTTPS_PROXY=") || strings.Contains(arg, "proxy.example") {
				t.Errorf("a credential-bearing value reached a native command line: %v", invocation)
			}
			if strings.HasPrefix(arg, "AMG_") {
				t.Errorf("an AMG environment assignment reached a native command line: %v", invocation)
			}
		}
	}
}

func TestCreateStaysUnknownWhenTheObservedBlockIsNotTheReportedOne(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakeExtension(t)

	req := localCreateRequest(home, "do the thing")
	sessionName, _ := TernSessionName(req.RequestID)
	const reportedSession = int64(360777252865)
	const reportedBlock = int64(360777252867)
	const observedBlock = int64(360777252869)
	script := writeFakeTern(t, fakeTernOptions{
		// The session exists, but the observed block is not the block the creation
		// reply named: the ambiguity is settled as unresolved, never as created.
		Listing:       listingJSON(sessionName, reportedSession, observedBlock, req.Workspace),
		Tree:          treeJSON(observedBlock, req.Workspace),
		Create:        fmt.Sprintf(`{"session":%d,"tab":360777252866,"block":%d}`, reportedSession, reportedBlock),
		CreatedMarker: filepath.Join(t.TempDir(), "created"),
	})
	provider, journal, journalPath := newTestProvider(t, withLocalTern(script, nil))

	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Fatalf("expected unknown, got %q (%s)", res.Status, res.Error)
	}
	// The dispatch is a recorded fact and is kept; the reported identity from the
	// creation reply is committed into the journal before observation, so an
	// unconfirmed observation retains the reported identity without claiming a receipt.
	rec, _ := journal.GetRecord(req.RequestID)
	if rec == nil || rec.State != journalStateDispatched {
		t.Errorf("a dispatched but unconfirmed create must stay dispatched, got %+v", rec)
	}
	if rec == nil || rec.NativeSessionID != reportedSession || rec.NativeBlockID != reportedBlock {
		t.Errorf("a dispatched create must persist the reported identity: got session=%d block=%d, want %d/%d",
			rec.NativeSessionID, rec.NativeBlockID, reportedSession, reportedBlock)
	}
	if rec != nil && rec.SessionRef != "" {
		t.Errorf("an unconfirmed create must claim no session ref, got %q", rec.SessionRef)
	}

	// Consecutive request_status still queries the target where the observed block is
	// observedBlock (not reportedBlock), so it must remain unknown and must NOT adopt
	// observedBlock.
	statusRes, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: req.Runtime,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected request_status error: %v", err)
	}
	if statusRes.Status != RuntimeStatusUnknown {
		t.Fatalf("request_status must remain unknown when observed block mismatch persists, got %q (%s)", statusRes.Status, statusRes.Error)
	}
	if statusRes.SessionRef != "" {
		t.Errorf("request_status must not issue a receipt for mismatched block: got %q", statusRes.SessionRef)
	}

	afterStatusRec, _ := journal.GetRecord(req.RequestID)
	if afterStatusRec == nil || afterStatusRec.NativeSessionID != reportedSession || afterStatusRec.NativeBlockID != reportedBlock {
		t.Errorf("request_status must not rewrite the reported identity: got session=%d block=%d, want %d/%d",
			afterStatusRec.NativeSessionID, afterStatusRec.NativeBlockID, reportedSession, reportedBlock)
	}

	// Reload the journal from disk to simulate provider restart and verify again.
	reloadedJournal, err := NewJournal(journalPath)
	if err != nil {
		t.Fatalf("failed to reload journal: %v", err)
	}
	reloadedProvider := &Provider{
		config:  provider.config,
		client:  provider.client,
		journal: reloadedJournal,
	}
	reloadedStatusRes, err := reloadedProvider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: req.Runtime,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected request_status error after reload: %v", err)
	}
	if reloadedStatusRes.Status != RuntimeStatusUnknown {
		t.Fatalf("request_status after journal reload must still be unknown, got %q (%s)", reloadedStatusRes.Status, reloadedStatusRes.Error)
	}
	if reloadedStatusRes.SessionRef != "" {
		t.Errorf("request_status after reload must not adopt block B: got sessionRef %q", reloadedStatusRes.SessionRef)
	}
	reloadedRec, _ := reloadedJournal.GetRecord(req.RequestID)
	if reloadedRec == nil || reloadedRec.NativeSessionID != reportedSession || reloadedRec.NativeBlockID != reportedBlock {
		t.Errorf("reloaded record must keep original reported ids: got session=%d block=%d, want %d/%d",
			reloadedRec.NativeSessionID, reloadedRec.NativeBlockID, reportedSession, reportedBlock)
	}
}

func TestCreateStaysUnknownWhenTheSessionCannotBeReObserved(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakeExtension(t)

	req := localCreateRequest(home, "do the thing")
	script := writeFakeTern(t, fakeTernOptions{
		Listing: emptyListingJSON(),
		Tree:    emptyTreeJSON(),
		Create:  `{"session":360777252865,"tab":360777252866,"block":360777252867}`,
	})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))

	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Fatalf("expected unknown when the created session cannot be observed, got %q (%s)", res.Status, res.Error)
	}
	if res.Status == RuntimeStatusRejected {
		t.Errorf("a dispatched creation may never be reported as a rejection")
	}
	rec, _ := journal.GetRecord(req.RequestID)
	if rec == nil || rec.State != journalStateDispatched {
		t.Errorf("a dispatched but unconfirmed create must stay dispatched, got %+v", rec)
	}
	if rec == nil || rec.NativeSessionID != 360777252865 || rec.NativeBlockID != 360777252867 {
		t.Errorf("a dispatched create must persist the reported identity even if unconfirmed: got session=%d block=%d", rec.NativeSessionID, rec.NativeBlockID)
	}
	if rec != nil && rec.SessionRef != "" {
		t.Errorf("an unconfirmed create must claim no session ref, got %+v", rec)
	}
}

// TestBootstrapDeploymentFailureRejectsWithoutAdoptingASession pins the boundary
// between bootstrapping this run's own files and dispatching the session: a
// deployment failure happens before any session create was dispatched, so it is a
// rejection, and a session that already carries this request's name is never
// adopted — it is somebody else's.
func TestBootstrapDeploymentFailureRejectsWithoutAdoptingASession(t *testing.T) {
	// A HOME that is a regular file makes this run's owned directory impossible to
	// create, so the very first deployment fails.
	homeFile := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(homeFile, []byte("x"), 0o600); err != nil {
		t.Fatalf("failed to build the fixture: %v", err)
	}
	t.Setenv("HOME", homeFile)
	fakeExtension(t)
	logPath := enableInvocationLog(t)

	req := localCreateRequest(t.TempDir(), "do the thing")
	sessionName, _ := TernSessionName(req.RequestID)
	script := writeFakeTern(t, fakeTernOptions{
		Listing: listingJSON(sessionName, 555, 556, req.Workspace),
		Tree:    treeJSON(556, req.Workspace),
		Create:  `{"session":555,"tab":556,"block":556}`,
		// The name is free until a create is dispatched, so the deployment failure
		// below is what refuses this request — not a name collision.
		CreatedMarker: filepath.Join(t.TempDir(), "created"),
	})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))

	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusRejected {
		t.Fatalf("a bootstrap deployment failure must be a rejection, got %q (%s)", res.Status, res.Error)
	}
	if res.SessionRef != "" || len(res.Entry) != 0 {
		t.Errorf("a bootstrap failure must claim nothing: ref=%q entry=%s", res.SessionRef, res.Entry)
	}

	for _, invocation := range readInvocations(t, logPath) {
		if len(invocation) > 0 && invocation[0] == "new" {
			t.Fatalf("no session may be created after a bootstrap failure: %v", invocation)
		}
	}

	rec, _ := journal.GetRecord(req.RequestID)
	if rec == nil || rec.State != RuntimeStatusRejected {
		t.Fatalf("expected a recorded rejection, got %+v", rec)
	}
	if rec.NativeSessionID != 0 || rec.NativeBlockID != 0 || rec.SessionRef != "" {
		t.Errorf("a bootstrap failure must not adopt the existing session: %+v", rec)
	}
}

func TestRequestStatusStaysUnknownWhenTheNativeSessionIsAbsent(t *testing.T) {
	fakeExtension(t)
	script := writeFakeTern(t, fakeTernOptions{Listing: emptyListingJSON(), Tree: emptyTreeJSON()})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))

	req := RuntimeCreateRequest{RequestID: "rtreq_absent", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/ws"}
	sessionName, _ := TernSessionName(req.RequestID)
	if _, err := journal.RecordAttempt(req, sessionName); err != nil {
		t.Fatalf("failed to record the attempt: %v", err)
	}

	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDLocal,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Fatalf("an absent native session is not proof of anything: expected unknown, got %q", res.Status)
	}
	if rec, _ := journal.GetRecord(req.RequestID); rec == nil || rec.State != journalStateAttempt {
		t.Errorf("request_status must not promote a record it could not settle, got %+v", rec)
	}
}

// TestRequestStatusRefusesToAdoptASessionForARequestThatNeverDispatched pins the
// boundary that keeps a rejected or crashed-before-dispatch request from ending up
// owning somebody else's session: a write-ahead attempt is not evidence that a
// session was created, so a name-matching live session is never adopted.
func TestRequestStatusRefusesToAdoptASessionForARequestThatNeverDispatched(t *testing.T) {
	fakeExtension(t)
	req := RuntimeCreateRequest{RequestID: "rtreq_observed", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/ws"}
	sessionName, _ := TernSessionName(req.RequestID)
	script := writeFakeTern(t, fakeTernOptions{
		Listing: listingJSON(sessionName, 42, 43, req.Workspace),
		Tree:    treeJSON(43, req.Workspace),
	})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))
	if _, err := journal.RecordAttempt(req, sessionName); err != nil {
		t.Fatalf("failed to record the attempt: %v", err)
	}

	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDLocal,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Fatalf("an undispatched attempt must stay unknown, got %q (%s)", res.Status, res.Error)
	}
	if res.SessionRef != "" || len(res.Entry) != 0 {
		t.Errorf("an undispatched attempt must claim no receipt: ref=%q entry=%s", res.SessionRef, res.Entry)
	}

	rec, _ := journal.GetRecord(req.RequestID)
	if rec == nil || rec.State != journalStateAttempt {
		t.Fatalf("the record must not be promoted, got %+v", rec)
	}
	if rec.NativeSessionID != 0 || rec.NativeBlockID != 0 || rec.SessionRef != "" {
		t.Errorf("an undispatched attempt must not adopt a native identity: %+v", rec)
	}
}

// TestRequestStatusSettlesOnlyADispatchedRecordFromVerifiedEvidence is the other
// side of that boundary: once the dispatch is recorded, a session that is live in
// the frozen workspace settles it.
func TestRequestStatusSettlesOnlyADispatchedRecordFromVerifiedEvidence(t *testing.T) {
	fakeExtension(t)
	req := RuntimeCreateRequest{RequestID: "rtreq_dispatched", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/ws"}
	sessionName, _ := TernSessionName(req.RequestID)
	script := writeFakeTern(t, fakeTernOptions{
		Listing: listingJSON(sessionName, 42, 43, req.Workspace),
		Tree:    treeJSON(43, req.Workspace),
	})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))
	if _, err := journal.RecordAttempt(req, sessionName); err != nil {
		t.Fatalf("failed to record the attempt: %v", err)
	}
	if err := journal.RecordState(req.RequestID, journalStateDispatched, "", nil, ""); err != nil {
		t.Fatalf("failed to record the dispatch: %v", err)
	}

	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDLocal,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusCreated {
		t.Fatalf("a dispatched request with a verified live pane must settle as created, got %q (%s)", res.Status, res.Error)
	}
	wantRef := fmt.Sprintf("tern://%s/session/%s/block/43", RuntimeIDLocal, sessionName)
	if res.SessionRef != wantRef {
		t.Errorf("session ref = %q, want %q", res.SessionRef, wantRef)
	}

	rec, _ := journal.GetRecord(req.RequestID)
	if rec == nil || rec.State != RuntimeStatusCreated || rec.NativeSessionID != 42 || rec.NativeBlockID != 43 {
		t.Errorf("expected the verified native identity to be recorded, got %+v", rec)
	}
}

// TestRequestStatusNeverSubstitutesASameNamedSession covers the identity rule: a
// session that merely shares the name is a different session, so it neither
// settles this request nor rewrites the identity this request already recorded.
func TestRequestStatusNeverSubstitutesASameNamedSession(t *testing.T) {
	fakeExtension(t)
	req := RuntimeCreateRequest{RequestID: "rtreq_replaced", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/ws"}
	sessionName, _ := TernSessionName(req.RequestID)
	script := writeFakeTern(t, fakeTernOptions{
		Listing: listingJSON(sessionName, 100, 101, req.Workspace),
		Tree:    treeJSON(101, req.Workspace),
	})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))
	if _, err := journal.RecordAttempt(req, sessionName); err != nil {
		t.Fatalf("failed to record the attempt: %v", err)
	}
	entry, _ := json.Marshal(buildEntry("/fake/local/tern", sessionName))
	recordedRef := fmt.Sprintf("tern://%s/session/%s/block/9", RuntimeIDLocal, sessionName)
	if err := journal.RecordCreated(req.RequestID, 8, 9, recordedRef, entry, ""); err != nil {
		t.Fatalf("failed to record the creation: %v", err)
	}

	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDLocal,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Fatalf("a same-named session must not settle this request, got %q (%s)", res.Status, res.Error)
	}
	if res.SessionRef != recordedRef {
		t.Errorf("the recorded session ref was rewritten: got %q, want %q", res.SessionRef, recordedRef)
	}

	rec, _ := journal.GetRecord(req.RequestID)
	if rec == nil || rec.NativeSessionID != 8 || rec.NativeBlockID != 9 || rec.SessionRef != recordedRef {
		t.Errorf("the recorded native identity must never be rewritten: %+v", rec)
	}
}

// TestCreateRefusesANameThatIsAlreadyTaken pins the pre-dispatch collision guard:
// a session that already carries this request's name is not this request's, so
// nothing is dispatched on top of it and no identity is claimed for it.
func TestCreateRefusesANameThatIsAlreadyTaken(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakeExtension(t)
	logPath := enableInvocationLog(t)

	req := localCreateRequest(home, "do the thing")
	sessionName, _ := TernSessionName(req.RequestID)
	// No CreatedMarker: the session is there from the start, as a user's own or a
	// leftover from something this provider never recorded.
	script := writeFakeTern(t, fakeTernOptions{
		Listing: listingJSON(sessionName, 777, 778, req.Workspace),
		Tree:    treeJSON(778, req.Workspace),
		Create:  `{"session":777,"tab":778,"block":778}`,
	})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))

	res, err := provider.HandleCreateSession(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusRejected {
		t.Fatalf("a taken name must be refused before dispatch, got %q (%s)", res.Status, res.Error)
	}
	for _, invocation := range readInvocations(t, logPath) {
		if len(invocation) > 0 && invocation[0] == "new" {
			t.Fatalf("no session may be created on a taken name: %v", invocation)
		}
	}

	rec, _ := journal.GetRecord(req.RequestID)
	if rec == nil || rec.State != RuntimeStatusRejected {
		t.Fatalf("expected a recorded rejection, got %+v", rec)
	}
	if rec.NativeSessionID != 0 || rec.NativeBlockID != 0 || rec.SessionRef != "" {
		t.Errorf("a refused collision must claim nothing: %+v", rec)
	}
}

// TestRequestStatusClaimsADispatchedSessionOnlyWithLaunchEvidence pins what makes
// a dispatched-but-unrecorded create claimable: the block's own command line must
// name this run's private launch material. A session that only shares the name —
// and whose block is running somebody's shell — is not this request's.
func TestRequestStatusClaimsADispatchedSessionOnlyWithLaunchEvidence(t *testing.T) {
	fakeExtension(t)

	cases := []struct {
		name   string
		block  fakeBlock
		status string
	}{
		{"this run's launch material", fakeBlock{ID: 43, CWD: "/tmp/ws"}, RuntimeStatusCreated},
		{"another program under the same name", fakeBlock{ID: 43, CWD: "/tmp/ws", Command: "zsh -l"}, RuntimeStatusUnknown},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := RuntimeCreateRequest{RequestID: "rtreq_evidence", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/ws"}
			sessionName, _ := TernSessionName(req.RequestID)
			script := writeFakeTern(t, fakeTernOptions{
				Listing: listingJSONWithBlocks(sessionName, 42, tc.block),
				Tree:    treeJSONWithPanes(fakePane{ID: tc.block.ID, CWD: tc.block.CWD}),
			})
			provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))
			if _, err := journal.RecordAttempt(req, sessionName); err != nil {
				t.Fatalf("failed to record the attempt: %v", err)
			}
			if err := journal.RecordState(req.RequestID, journalStateDispatched, "", nil, ""); err != nil {
				t.Fatalf("failed to record the dispatch: %v", err)
			}

			res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
				RuntimeID: RuntimeIDLocal,
				RequestID: req.RequestID,
			})
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if res.Status != tc.status {
				t.Fatalf("status = %q (%s), want %q", res.Status, res.Error, tc.status)
			}
		})
	}
}

// TestRequestStatusVerifiesTheRecordedBlockWhereverItMoved pins that a recorded
// block is looked up among the session's blocks: a tab or block that merely moved
// is still verified, and is never rebound to whatever is first now.
func TestRequestStatusVerifiesTheRecordedBlockWhereverItMoved(t *testing.T) {
	fakeExtension(t)
	req := RuntimeCreateRequest{RequestID: "rtreq_moved", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/ws"}
	sessionName, _ := TernSessionName(req.RequestID)
	// The recorded block is the second one now, and the first is somebody's shell.
	script := writeFakeTern(t, fakeTernOptions{
		Listing: listingJSONWithBlocks(sessionName, 8,
			fakeBlock{ID: 11, CWD: "/tmp/ws", Command: "zsh -l"},
			fakeBlock{ID: 9, CWD: "/tmp/ws"},
		),
		Tree: treeJSONWithPanes(fakePane{ID: 11, CWD: "/tmp/ws"}, fakePane{ID: 9, CWD: "/tmp/ws"}),
	})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))
	if _, err := journal.RecordAttempt(req, sessionName); err != nil {
		t.Fatalf("failed to record the attempt: %v", err)
	}
	entry, _ := json.Marshal(buildEntry("/fake/local/tern", sessionName))
	recordedRef := fmt.Sprintf("tern://%s/session/%s/block/9", RuntimeIDLocal, sessionName)
	if err := journal.RecordCreated(req.RequestID, 8, 9, recordedRef, entry, ""); err != nil {
		t.Fatalf("failed to record the creation: %v", err)
	}

	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDLocal,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusCreated {
		t.Fatalf("the recorded block is still there, so the session must settle: got %q (%s)", res.Status, res.Error)
	}
	if res.SessionRef != recordedRef {
		t.Errorf("session ref = %q, want the recorded %q", res.SessionRef, recordedRef)
	}
}

// TestRequestStatusDoesNotRebindWhenTheRecordedBlockIsGone is the other half:
// with the recorded block gone, the session is not re-bound to the block that
// happens to be first now, and the recorded identity stays as it was.
func TestRequestStatusDoesNotRebindWhenTheRecordedBlockIsGone(t *testing.T) {
	fakeExtension(t)
	req := RuntimeCreateRequest{RequestID: "rtreq_gone", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/ws"}
	sessionName, _ := TernSessionName(req.RequestID)
	script := writeFakeTern(t, fakeTernOptions{
		Listing: listingJSONWithBlocks(sessionName, 8, fakeBlock{ID: 11, CWD: "/tmp/ws", Command: "zsh -l"}),
		Tree:    treeJSONWithPanes(fakePane{ID: 11, CWD: "/tmp/ws"}),
	})
	provider, journal, _ := newTestProvider(t, withLocalTern(script, nil))
	if _, err := journal.RecordAttempt(req, sessionName); err != nil {
		t.Fatalf("failed to record the attempt: %v", err)
	}
	entry, _ := json.Marshal(buildEntry("/fake/local/tern", sessionName))
	recordedRef := fmt.Sprintf("tern://%s/session/%s/block/9", RuntimeIDLocal, sessionName)
	if err := journal.RecordCreated(req.RequestID, 8, 9, recordedRef, entry, ""); err != nil {
		t.Fatalf("failed to record the creation: %v", err)
	}

	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDLocal,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Fatalf("a session without the recorded block must stay unknown, got %q (%s)", res.Status, res.Error)
	}
	if res.SessionRef != recordedRef {
		t.Errorf("the recorded session ref must not be rewritten: got %q", res.SessionRef)
	}
	rec, _ := journal.GetRecord(req.RequestID)
	if rec == nil || rec.NativeBlockID != 9 {
		t.Errorf("the recorded block must not be rebound: %+v", rec)
	}
}

func TestRequestStatusIsUnknownForUnrecordedAndCrossRuntimeRequests(t *testing.T) {
	provider, journal, _ := newTestProvider(t)

	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDLocal,
		RequestID: "rtreq_never_seen",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Errorf("an unrecorded request must answer unknown, got %q", res.Status)
	}

	req := RuntimeCreateRequest{RequestID: "rtreq_other", Runtime: RuntimeIDHostC1, Harness: "omp", Workspace: "/tmp/ws"}
	sessionName, _ := TernSessionName(req.RequestID)
	if _, err := journal.RecordAttempt(req, sessionName); err != nil {
		t.Fatalf("failed to record the attempt: %v", err)
	}

	res, err = provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDLocal,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Errorf("a request recorded for another runtime must not be settled here, got %q", res.Status)
	}
}

func TestRequestStatusIsInconclusiveWhenTheTargetCannotBeRead(t *testing.T) {
	provider, journal, _ := newTestProvider(t, withLocalTern("/nonexistent/tern", nil))

	req := RuntimeCreateRequest{RequestID: "rtreq_unreadable", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/ws"}
	sessionName, _ := TernSessionName(req.RequestID)
	if _, err := journal.RecordAttempt(req, sessionName); err != nil {
		t.Fatalf("failed to record the attempt: %v", err)
	}

	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDLocal,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Errorf("unreadable native evidence must be inconclusive, got %q", res.Status)
	}
}

func TestCreatedRecordKeepsItsDiagnosticAndIsNeverRejected(t *testing.T) {
	fakeExtension(t)
	req := RuntimeCreateRequest{RequestID: "rtreq_diag", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/ws"}
	sessionName, _ := TernSessionName(req.RequestID)
	const note = "session created but the initial instruction was not delivered"

	// The target cannot be read: a recorded created claim stays unknown with both
	// diagnostics visible, and is never downgraded to a rejection.
	provider, journal, _ := newTestProvider(t, withLocalTern("/nonexistent/tern", nil))
	if _, err := journal.RecordAttempt(req, sessionName); err != nil {
		t.Fatalf("failed to record the attempt: %v", err)
	}
	entry, _ := json.Marshal(buildEntry("/fake/local/tern", sessionName))
	ref := fmt.Sprintf("tern://%s/session/%s/block/9", RuntimeIDLocal, sessionName)
	if err := journal.RecordCreated(req.RequestID, 8, 9, ref, entry, note); err != nil {
		t.Fatalf("failed to record the creation: %v", err)
	}

	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDLocal,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusUnknown {
		t.Fatalf("expected unknown while the target cannot be read, got %q", res.Status)
	}
	if !strings.Contains(res.Error, note) {
		t.Errorf("the recorded diagnostic was lost: %q", res.Error)
	}
	if res.SessionRef != ref || len(res.Entry) == 0 {
		t.Errorf("a recorded receipt must stay visible while unresolved: ref=%q entry=%s", res.SessionRef, res.Entry)
	}

	// The same request against a target that does observe the session re-asserts
	// its created claim together with the diagnostic it recorded.
	observing, obJournal, _ := newTestProvider(t, withLocalTern(
		writeFakeTern(t, fakeTernOptions{
			Listing: listingJSON(sessionName, 8, 9, req.Workspace),
			Tree:    treeJSON(9, req.Workspace),
		}), nil))
	if _, err := obJournal.RecordAttempt(req, sessionName); err != nil {
		t.Fatalf("failed to record the attempt: %v", err)
	}
	if err := obJournal.RecordCreated(req.RequestID, 8, 9, ref, entry, note); err != nil {
		t.Fatalf("failed to record the creation: %v", err)
	}
	res, err = observing.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDLocal,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Status != RuntimeStatusCreated {
		t.Fatalf("expected the observed session to re-assert created, got %q (%s)", res.Status, res.Error)
	}
	if res.Error != note {
		t.Errorf("the recorded diagnostic was erased by the success write: %q", res.Error)
	}
}

func TestReadOnlyAnswersAreNotBlockedByAnInFlightCreate(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakeExtension(t)

	gate := filepath.Join(t.TempDir(), "gate")
	release := filepath.Join(t.TempDir(), "release")
	t.Setenv("FAKE_TERN_GATE", gate)
	t.Setenv("FAKE_TERN_RELEASE", release)

	req := localCreateRequest(home, "do the thing")
	sessionName, _ := TernSessionName(req.RequestID)
	script := writeFakeTern(t, fakeTernOptions{
		Listing: listingJSON(sessionName, 17, 19, req.Workspace),
		Tree:    treeJSON(19, req.Workspace),
		NewBody: "\t: > \"$FAKE_TERN_GATE\"\n" +
			"\twhile [ ! -f \"$FAKE_TERN_RELEASE\" ]; do sleep 0.05; done\n" +
			"\techo '{\"session\":17,\"tab\":18,\"block\":19}'\n",
		CreatedMarker: filepath.Join(t.TempDir(), "created"),
	})
	provider, _, _ := newTestProvider(t, withLocalTern(script, nil))

	type answered struct {
		res RuntimeCreateResult
		err error
	}
	created := make(chan answered, 1)
	go func() {
		res, err := provider.HandleCreateSession(context.Background(), req)
		created <- answered{res, err}
	}()

	// Wait for the create to provably reach its native dispatch.
	awaitFile(t, gate, probeHangGuard)

	// A read-only query for the same request may only report that the creation is
	// in flight, and may not promote anything.
	start := time.Now()
	res, err := provider.HandleRequestStatus(context.Background(), RuntimeRequestStatusParams{
		RuntimeID: RuntimeIDLocal,
		RequestID: req.RequestID,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("an in-flight answer took %v", elapsed)
	}
	if res.Status != RuntimeStatusUnknown || !strings.Contains(res.Error, "still in flight") {
		t.Errorf("an in-flight creation must answer unknown with its reason, got %q (%s)", res.Status, res.Error)
	}

	// Another Runtime's probe is answered while the creation is still running.
	status, elapsed := probeStatus(t, provider, RuntimeIDLocal)
	if !status.Online {
		t.Errorf("the target should still answer while a creation runs: %+v", status)
	}
	if elapsed > statusAnswerBudget {
		t.Errorf("probe took %v, above the budget %v", elapsed, statusAnswerBudget)
	}

	// Release the create and let it settle.
	if err := os.WriteFile(release, nil, 0o600); err != nil {
		t.Fatalf("failed to release the create: %v", err)
	}
	select {
	case got := <-created:
		if got.err != nil {
			t.Fatalf("unexpected error from the creation: %v", got.err)
		}
		if got.res.Status != RuntimeStatusCreated {
			t.Errorf("expected the released creation to settle as created, got %q (%s)", got.res.Status, got.res.Error)
		}
	case <-time.After(probeHangGuard):
		t.Fatalf("the creation did not settle after it was released")
	}
}

// TestLaunchScriptExportsThisRunsEnvironmentAndExecsTheHarness pins the shape of
// the only place this run's environment exists. The script is data: every value is
// a single-quoted shell word, so a value can never end an export or the exec, and
// the exec tail keeps the native order the Harness expects.
func TestLaunchScriptExportsThisRunsEnvironmentAndExecsTheHarness(t *testing.T) {
	script := string(launchScript(
		[][2]string{{"AMG_URL", "http://gw"}, {"NO_PROXY", "localhost,127.0.0.1"}},
		"/fake/omp",
		[]string{"--model", "fast"},
		"/run/omp/index.ts",
		"/run/amg-session.yaml",
		"/run/initial-input.md",
	))

	if strings.Count(script, "export ") != 2 {
		t.Errorf("expected exactly the composed environment to be exported:\n%s", script)
	}
	for _, want := range []string{
		"export AMG_URL=http://gw\n",
		// A comma is not safe unquoted, so it must be carried as data.
		"export NO_PROXY='localhost,127.0.0.1'\n",
		"exec /fake/omp -e /run/omp/index.ts --model fast --config /run/amg-session.yaml @/run/initial-input.md\n",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("launch script is missing %q:\n%s", want, script)
		}
	}

	// The exec tail must carry no separator of its own: a second `--` would push
	// the file argument through as literal message text instead of reading it.
	for _, line := range strings.Split(script, "\n") {
		if strings.HasPrefix(line, "exec") && strings.Contains(line, "-- ") {
			t.Errorf("the exec tail must not carry a separator: %s", line)
		}
	}
}

// TestValidateEnvValuesRefusesAValueThatCouldNotTravelAsOneLine covers the one
// input a value has to satisfy to be written into the script at all.
func TestValidateEnvValuesRefusesAValueThatCouldNotTravelAsOneLine(t *testing.T) {
	if err := validateEnvValues([][2]string{{"NO_PROXY", "localhost,127.0.0.1"}}); err != nil {
		t.Fatalf("a single-line value must be accepted: %v", err)
	}

	for _, bad := range []string{"two\nlines", "carriage\rreturn", "nul\x00byte"} {
		err := validateEnvValues([][2]string{{"HTTPS_PROXY", bad}})
		if err == nil {
			t.Errorf("the value %q must be refused", bad)
			continue
		}
		if !strings.Contains(err.Error(), "HTTPS_PROXY") {
			t.Errorf("the diagnostic must name the variable: %q", err.Error())
		}
		if strings.Contains(err.Error(), bad) {
			t.Errorf("the diagnostic must not echo the value: %q", err.Error())
		}
	}
}

func TestBuildEntryOpensTheSessionThroughTheLocalTern(t *testing.T) {
	entry := buildEntry("/Applications/Tern.app/Contents/MacOS/tern", "amg-rtreq_x")
	if entry.Kind != "command" {
		t.Fatalf("entry kind = %q, want command", entry.Kind)
	}
	want := []string{"/Applications/Tern.app/Contents/MacOS/tern", "ctl", "session", "switch", "amg-rtreq_x"}
	if !equalStrings(entry.Command, want) {
		t.Fatalf("entry command = %v, want %v", entry.Command, want)
	}
	for _, arg := range entry.Command {
		if arg == "focus" || arg == "ssh" {
			t.Errorf("the entry must open the session through ctl, got %v", entry.Command)
		}
	}
}

func TestComposeOperatorMessageStatesEachFactOnce(t *testing.T) {
	req := RuntimeCreateRequest{
		Instruction: "do the thing",
		Event: RuntimeEvent{
			ID:      "evt-42",
			AppID:   "inbox",
			Type:    "inbox.message",
			Channel: "inbox.res-1",
			Summary: RuntimeSummary{Title: "Build failed", Body: "job 7"},
		},
	}
	msg := composeOperatorMessage(req)
	for _, want := range []string{"evt-42", "Build failed", "job 7", "do the thing"} {
		if !strings.Contains(msg, want) {
			t.Errorf("operator message missing %q: %q", want, msg)
		}
	}
	if strings.Count(msg, "evt-42") != 1 {
		t.Errorf("event id must appear exactly once: %q", msg)
	}
	if strings.Count(msg, "do the thing") != 1 {
		t.Errorf("instruction must appear exactly once: %q", msg)
	}
}

func TestShellQuoteEscapesMetacharacters(t *testing.T) {
	if got := shellQuote("plain/path"); got != "plain/path" {
		t.Errorf("plain path should not be quoted, got %q", got)
	}
	if got := shellQuote("foo; rm -rf /"); got != "'foo; rm -rf /'" {
		t.Errorf("dangerous value must be fully single-quoted, got %q", got)
	}
	if got := shellQuote("it's"); got != `'it'\''s'` {
		t.Errorf("embedded single quote must be escaped, got %q", got)
	}
}

func TestFirstJSONObjectFindsTheDocumentAfterDiagnostics(t *testing.T) {
	out := []byte("warning: something happened\n{\"session\":1,\"tab\":2,\"block\":3}\ntrailing noise\n")
	body, ok := firstJSONObject(out)
	if !ok {
		t.Fatalf("expected a JSON object in %q", out)
	}
	if string(body) != `{"session":1,"tab":2,"block":3}` {
		t.Errorf("unexpected object %q", body)
	}

	// A nested object and a brace inside a string must not end the document early.
	nested := []byte(`{"a":{"b":1},"c":"} not the end"}`)
	body, ok = firstJSONObject(nested)
	if !ok || string(body) != string(nested) {
		t.Errorf("unexpected object %q (ok=%v)", body, ok)
	}

	if _, ok := firstJSONObject([]byte("no json here")); ok {
		t.Errorf("text without an object must not report one")
	}
}

// findInvocation returns the recorded arguments of the first native invocation
// whose verb is verb. A shell records "$@", which excludes the script's own
// path, so the verb is the first recorded element.
func findInvocation(t *testing.T, logPath, verb string) []string {
	t.Helper()
	for _, invocation := range readInvocations(t, logPath) {
		if len(invocation) > 0 && invocation[0] == verb {
			return invocation
		}
	}
	t.Fatalf("no %q invocation was recorded", verb)
	return nil
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Extension bundle fixtures. The shipped entrypoint imports `../shared/hints.js`
// and `../shared/endpoint.js`, and the endpoint imports `./sse.js`, so a bundle is
// complete only when all five files are present.
const (
	fixtureIndexBody     = "export default async function () {}\n"
	fixtureHintsBody     = "export const TEST_HINT = 1;\n"
	fixtureEndpointBody  = "export const TEST_ENDPOINT = 1;\n"
	fixtureSseBody       = "export const TEST_SSE = 1;\n"
	fixtureToolSpecsBody = "export const TEST_TOOL_SPECS = 1;\n"
	fixtureTurnHoldBody  = "export const TEST_TURN_HOLD = 1;\n"
)

// completeExtensionFiles is the full file set of a bundle, keyed by the path each
// file takes relative to the extensions directory.
func completeExtensionFiles() map[string]string {
	return map[string]string{
		"omp/index.ts":         fixtureIndexBody,
		"shared/hints.ts":      fixtureHintsBody,
		"shared/endpoint.ts":   fixtureEndpointBody,
		"shared/sse.ts":        fixtureSseBody,
		"shared/tool_specs.ts": fixtureToolSpecsBody,
		"shared/turn_hold.ts":  fixtureTurnHoldBody,
	}
}

// bundleContents keys a bundle's files by the path each one takes, so a test can
// compare the whole set instead of counting fields.
func bundleContents(bundle ExtensionBundle) map[string]string {
	out := map[string]string{}
	for _, file := range bundle.files() {
		out[file.Path] = string(file.Content)
	}
	return out
}

// writeExtensionFixture writes the given files under a fresh extensions directory
// laid out like the shipped one and returns the entrypoint path.
func writeExtensionFixture(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for rel, content := range files {
		target := filepath.Join(dir, "extensions", filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(target), 0755); err != nil {
			t.Fatalf("failed to create the fixture dir for %s: %v", rel, err)
		}
		if err := os.WriteFile(target, []byte(content), 0644); err != nil {
			t.Fatalf("failed to write the fixture %s: %v", rel, err)
		}
	}
	return filepath.Join(dir, "extensions", "omp", "index.ts")
}

func TestLoadExtensionContentFailsClosed(t *testing.T) {
	// An explicit path that cannot be read must fail instead of silently falling
	// back to anything else.
	t.Setenv("AMG_OMP_EXTENSION_PATH", filepath.Join(t.TempDir(), "missing-extension.ts"))
	if _, err := loadExtensionContent(); err == nil {
		t.Errorf("an unreadable AMG_OMP_EXTENSION_PATH must fail, not fall back")
	}

	// Every shared module the entrypoint imports belongs to the bundle. A missing
	// one must fail here, before a session exists, instead of reaching the target
	// and surfacing there as `Cannot find module '../shared/endpoint.js'`.
	for _, missing := range []string{"shared/hints.ts", "shared/endpoint.ts", "shared/sse.ts", "shared/tool_specs.ts", "shared/turn_hold.ts"} {
		files := completeExtensionFiles()
		delete(files, missing)
		t.Setenv("AMG_OMP_EXTENSION_PATH", writeExtensionFixture(t, files))
		if _, err := loadExtensionContent(); err == nil {
			t.Errorf("a bundle without %s must fail, not deploy incomplete", missing)
		}
	}

	// An empty shared module is as unusable as a missing one.
	emptySse := completeExtensionFiles()
	emptySse["shared/sse.ts"] = ""
	t.Setenv("AMG_OMP_EXTENSION_PATH", writeExtensionFixture(t, emptySse))
	if _, err := loadExtensionContent(); err == nil {
		t.Errorf("a bundle with an empty shared/sse.ts must fail")
	}

	// The default shipped bundle is the real extension and carries every module it
	// imports.
	t.Setenv("AMG_OMP_EXTENSION_PATH", "")
	shipped, err := loadExtensionContent()
	if err != nil {
		t.Fatalf("shipped extension bundle must be readable: %v", err)
	}
	for _, file := range shipped.files() {
		if len(file.Content) == 0 {
			t.Errorf("the shipped bundle must carry %s", file.Path)
		}
	}

	// An explicitly configured bundle is used verbatim, for every file.
	t.Setenv("AMG_OMP_EXTENSION_PATH", writeExtensionFixture(t, completeExtensionFiles()))
	explicit, err := loadExtensionContent()
	if err != nil {
		t.Fatalf("explicit extension should be read: %v", err)
	}
	got := bundleContents(explicit)
	for path, want := range completeExtensionFiles() {
		if got[path] != want {
			t.Errorf("%s was not used verbatim: got %q, want %q", path, got[path], want)
		}
	}
}

func TestDeployExtensionSessionIsolation(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	client := NewTernClient()
	target := TargetConfig{ID: RuntimeIDLocal}
	const sessionOne = "test-session-1"
	const sessionTwo = "test-session-2"

	first := ExtensionBundle{
		IndexContent:     []byte("export default function sessionOne() {}\n"),
		HintsContent:     []byte("export const VERSION = 'session-1';\n"),
		EndpointContent:  []byte("export const VERSION = 'session-1';\n"),
		SseContent:       []byte("export const VERSION = 'session-1';\n"),
		ToolSpecsContent: []byte(fixtureToolSpecsBody),
		TurnHoldContent:  []byte(fixtureTurnHoldBody),
	}
	second := ExtensionBundle{
		IndexContent:     []byte("export default function sessionTwo() {}\n"),
		HintsContent:     []byte("export const VERSION = 'session-2';\n"),
		EndpointContent:  []byte("export const VERSION = 'session-2';\n"),
		SseContent:       []byte("export const VERSION = 'session-2';\n"),
		ToolSpecsContent: []byte(fixtureToolSpecsBody),
		TurnHoldContent:  []byte(fixtureTurnHoldBody),
	}

	entryOne, err := client.DeployExtension(context.Background(), target, sessionOne, first)
	if err != nil {
		t.Fatalf("DeployExtension sessionOne failed: %v", err)
	}
	entryTwo, err := client.DeployExtension(context.Background(), target, sessionTwo, second)
	if err != nil {
		t.Fatalf("DeployExtension sessionTwo failed: %v", err)
	}
	if entryOne == entryTwo {
		t.Fatalf("expected different extension paths for distinct sessions, got %q", entryOne)
	}

	// Each session's directory holds that session's own bundle, file by file.
	for _, run := range []struct {
		session string
		bundle  ExtensionBundle
	}{{sessionOne, first}, {sessionTwo, second}} {
		for _, file := range run.bundle.files() {
			deployed := filepath.Join(home, ".amg/extensions/tern_runtime", run.session, filepath.FromSlash(file.Path))
			got, err := os.ReadFile(deployed)
			if err != nil {
				t.Errorf("session %s: expected the deployed %s: %v", run.session, file.Path, err)
				continue
			}
			if string(got) != string(file.Content) {
				t.Errorf("session %s: %s holds another session's content: got %q, want %q", run.session, file.Path, got, file.Content)
			}
		}
	}

	legacyShared := filepath.Join(home, ".amg/extensions/tern_runtime", "shared", "hints.ts")
	if _, err := os.Stat(legacyShared); err == nil {
		t.Errorf("legacy shared path %q must not exist; dependencies must be per-session", legacyShared)
	}
}

func TestDeployOwnedFileDisallowsEscape(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	client := NewTernClient()
	target := TargetConfig{ID: RuntimeIDLocal}
	const sessionName = "test-session-escape"

	for _, bad := range []string{
		"../shared/hints.ts",
		"../../escape.txt",
		"/etc/passwd",
		"omp/../../escape.txt",
		"..",
		".",
	} {
		_, err := client.deployOwnedFile(context.Background(), target, sessionName, bad, 0o644, []byte("danger"))
		if err == nil {
			t.Errorf("deployOwnedFile should reject escaping path %q, but succeeded", bad)
		}
	}
}

func TestDeployExtensionRejectsIncompleteBundle(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)

	client := NewTernClient()
	target := TargetConfig{ID: RuntimeIDLocal}
	const sessionName = "test-session-incomplete"

	complete := ExtensionBundle{
		IndexContent:     []byte(fixtureIndexBody),
		HintsContent:     []byte(fixtureHintsBody),
		EndpointContent:  []byte(fixtureEndpointBody),
		SseContent:       []byte(fixtureSseBody),
		ToolSpecsContent: []byte(fixtureToolSpecsBody),
		TurnHoldContent:  []byte(fixtureTurnHoldBody),
	}
	for _, incomplete := range []struct {
		file  string
		clear func(*ExtensionBundle)
	}{
		{file: "omp/index.ts", clear: func(b *ExtensionBundle) { b.IndexContent = nil }},
		{file: "shared/hints.ts", clear: func(b *ExtensionBundle) { b.HintsContent = nil }},
		{file: "shared/endpoint.ts", clear: func(b *ExtensionBundle) { b.EndpointContent = nil }},
		{file: "shared/sse.ts", clear: func(b *ExtensionBundle) { b.SseContent = []byte{} }},
		{file: "shared/tool_specs.ts", clear: func(b *ExtensionBundle) { b.ToolSpecsContent = []byte{} }},
		{file: "shared/turn_hold.ts", clear: func(b *ExtensionBundle) { b.TurnHoldContent = []byte{} }},
	} {
		bundle := complete
		incomplete.clear(&bundle)
		if _, err := client.DeployExtension(context.Background(), target, sessionName, bundle); err == nil {
			t.Errorf("expected a bundle without %s to be refused", incomplete.file)
		}
	}

	// A refused bundle writes nothing: no partial tree is left for a Harness to
	// load later.
	if _, err := os.Stat(filepath.Join(home, ".amg/extensions/tern_runtime", sessionName)); err == nil {
		t.Errorf("a refused bundle must not create the session directory")
	}

	// The complete bundle is the positive control.
	if _, err := client.DeployExtension(context.Background(), target, sessionName, complete); err != nil {
		t.Errorf("the complete bundle must deploy: %v", err)
	}
}
