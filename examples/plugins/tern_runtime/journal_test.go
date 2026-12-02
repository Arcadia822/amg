package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

func TestJournalIsPrivateAndSurvivesReload(t *testing.T) {
	_, journal, journalPath := newTestProvider(t)

	info, err := os.Stat(journalPath)
	if err != nil {
		t.Fatalf("failed to stat journal: %v", err)
	}
	if mode := info.Mode().Perm(); mode != 0600 {
		t.Fatalf("expected journal mode 0600, got %o", mode)
	}

	req := RuntimeCreateRequest{
		RequestID: "rtreq_0123456789abcdef01234567",
		TriggerID: "trg_1",
		Runtime:   RuntimeIDLocal,
		Harness:   "omp",
		Workspace: "/tmp/ws",
	}
	sessionName, err := TernSessionName(req.RequestID)
	if err != nil {
		t.Fatalf("failed to derive session name: %v", err)
	}
	if _, err := journal.RecordAttempt(req, sessionName); err != nil {
		t.Fatalf("failed to record attempt: %v", err)
	}

	reloaded, err := NewJournal(journalPath)
	if err != nil {
		t.Fatalf("failed to reload journal: %v", err)
	}
	rec, ok := reloaded.GetRecord(req.RequestID)
	if !ok {
		t.Fatalf("expected the attempt to survive a reload")
	}
	if rec.State != journalStateAttempt || rec.SessionName != sessionName {
		t.Errorf("unexpected reloaded record: state=%q session=%q", rec.State, rec.SessionName)
	}
	// A local write-ahead record must never claim a native identity it has not
	// seen: Tern assigns those.
	if rec.NativeSessionID != 0 || rec.NativeBlockID != 0 {
		t.Errorf("an attempt must carry no native ids, got session=%d block=%d", rec.NativeSessionID, rec.NativeBlockID)
	}

	entry, err := json.Marshal(RuntimeEntry{Kind: "command", Command: []string{"/fake/local/tern", "ctl", "session", "switch", sessionName}})
	if err != nil {
		t.Fatalf("failed to encode entry: %v", err)
	}
	if err := reloaded.RecordCreated(req.RequestID, 360777252865, 360777252867, "tern://"+RuntimeIDHostC1+"/session/"+sessionName+"/block/360777252867", entry, ""); err != nil {
		t.Fatalf("failed to record creation: %v", err)
	}

	after, _ := reloaded.GetRecord(req.RequestID)
	if after.State != RuntimeStatusCreated {
		t.Errorf("expected state created, got %q", after.State)
	}
	if after.NativeSessionID != 360777252865 || after.NativeBlockID != 360777252867 {
		t.Errorf("expected the observed native ids, got session=%d block=%d", after.NativeSessionID, after.NativeBlockID)
	}
	if len(after.Entry) == 0 || after.SessionRef == "" {
		t.Errorf("a created record must carry its entry and session ref")
	}
}

func TestNewJournalRefusesDamagedLedger(t *testing.T) {
	cases := []struct {
		name    string
		content string
	}{
		{"empty file", ""},
		{"whitespace only", "   \n\t"},
		{"malformed json", "{not json"},
		{"not an array", `{"request_id":"rtreq_1"}`},
		{"null ledger", "null"},
		{"record without id", `[{"state":"created"}]`},
		{"duplicate request ids", `[{"request_id":"rtreq_1"},{"request_id":"rtreq_1"}]`},
		{"one native session under two requests", `[{"request_id":"rtreq_1","session_name":"amg-a"},{"request_id":"rtreq_2","session_name":"amg-a"}]`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "ledger.journal")
			if err := os.WriteFile(path, []byte(tc.content), 0600); err != nil {
				t.Fatalf("failed to write fixture ledger: %v", err)
			}
			if _, err := NewJournal(path); err == nil {
				t.Errorf("an existing %s ledger must fail initialization, not start a new one", tc.name)
			}
		})
	}

	// Only a genuinely absent file starts an empty ledger.
	freshPath := filepath.Join(t.TempDir(), "fresh.journal")
	journal, err := NewJournal(freshPath)
	if err != nil {
		t.Fatalf("a missing journal file should initialize: %v", err)
	}
	if _, ok := journal.GetRecord("anything"); ok {
		t.Errorf("a new ledger must start empty")
	}
	if info, statErr := os.Stat(freshPath); statErr != nil || info.Mode().Perm() != 0600 {
		t.Errorf("a new ledger must exist with 0600 (info=%v err=%v)", info, statErr)
	}
}

func TestRecordAttemptRefusesCrossRuntimeAndNameCollisions(t *testing.T) {
	_, journal, _ := newTestProvider(t)

	first := RuntimeCreateRequest{RequestID: "rtreq_1", Runtime: RuntimeIDLocal, Harness: "omp"}
	name, _ := TernSessionName(first.RequestID)
	if _, err := journal.RecordAttempt(first, name); err != nil {
		t.Fatalf("unexpected error for the first attempt: %v", err)
	}

	// The same request id under another runtime would relabel one native session
	// as belonging to two targets.
	crossRuntime := RuntimeCreateRequest{RequestID: "rtreq_1", Runtime: RuntimeIDHostC1, Harness: "omp"}
	if _, err := journal.RecordAttempt(crossRuntime, name); err == nil {
		t.Errorf("expected a cross-runtime request_id collision to be rejected")
	}

	// A second request must not be allowed to claim an already-used native name.
	second := RuntimeCreateRequest{RequestID: "rtreq_2", Runtime: RuntimeIDLocal, Harness: "omp"}
	if _, err := journal.RecordAttempt(second, name); err == nil {
		t.Errorf("expected a native session-name collision to be rejected")
	}

	// A name this provider could not safely use as its own directory name is
	// refused as well.
	if _, err := journal.RecordAttempt(second, "../escape"); err == nil {
		t.Errorf("expected an invalid native session name to be rejected")
	}
}

func TestRecordAttemptRollsBackWhenPersistenceFails(t *testing.T) {
	_, journal, journalPath := newTestProvider(t)

	first := RuntimeCreateRequest{RequestID: "rtreq_first", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/a"}
	firstName, _ := TernSessionName(first.RequestID)
	if _, err := journal.RecordAttempt(first, firstName); err != nil {
		t.Fatalf("failed to record the first attempt: %v", err)
	}

	// Make persistence impossible by removing the ledger's directory.
	if err := os.RemoveAll(filepath.Dir(journalPath)); err != nil {
		t.Fatalf("failed to remove the ledger directory: %v", err)
	}

	second := RuntimeCreateRequest{RequestID: "rtreq_second", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/b"}
	secondName, _ := TernSessionName(second.RequestID)
	if _, err := journal.RecordAttempt(second, secondName); err == nil {
		t.Fatalf("an attempt that cannot be persisted must fail")
	}

	// A failed write-ahead record must not be claimed in memory: the caller was
	// told the attempt is not durable, so nothing may later look recorded.
	if _, ok := journal.GetRecord(second.RequestID); ok {
		t.Errorf("a failed attempt left an in-memory record that was never durable")
	}

	// The previously committed ledger is untouched.
	if rec, ok := journal.GetRecord(first.RequestID); !ok || rec.State != journalStateAttempt {
		t.Errorf("the previously committed record was disturbed: %v", rec)
	}
}
func TestRecordDispatchedIdentityPersistsAndRefusesConflict(t *testing.T) {
	_, journal, journalPath := newTestProvider(t)

	req := RuntimeCreateRequest{RequestID: "rtreq_dispatch_id", Runtime: RuntimeIDLocal, Harness: "omp", Workspace: "/tmp/a"}
	name, _ := TernSessionName(req.RequestID)
	if _, err := journal.RecordAttempt(req, name); err != nil {
		t.Fatalf("failed to record attempt: %v", err)
	}

	if err := journal.RecordDispatchedIdentity(req.RequestID, 100, 200); err != nil {
		t.Fatalf("failed to record dispatched identity: %v", err)
	}

	rec, ok := journal.GetRecord(req.RequestID)
	if !ok || rec == nil {
		t.Fatalf("record not found")
	}
	if rec.State != journalStateDispatched || rec.NativeSessionID != 100 || rec.NativeBlockID != 200 {
		t.Errorf("unexpected record after dispatch identity: %+v", rec)
	}

	// Repeated identical call preserves identity
	if err := journal.RecordDispatchedIdentity(req.RequestID, 100, 200); err != nil {
		t.Errorf("identical dispatched identity should succeed: %v", err)
	}

	// Conflicting session or block id is refused
	if err := journal.RecordDispatchedIdentity(req.RequestID, 101, 200); err == nil {
		t.Errorf("conflicting session id must be refused")
	}
	if err := journal.RecordDispatchedIdentity(req.RequestID, 100, 201); err == nil {
		t.Errorf("conflicting block id must be refused")
	}

	// Survives reload from disk
	reloaded, err := NewJournal(journalPath)
	if err != nil {
		t.Fatalf("failed to reload journal: %v", err)
	}
	reloadedRec, ok := reloaded.GetRecord(req.RequestID)
	if !ok || reloadedRec == nil {
		t.Fatalf("reloaded record not found")
	}
	if reloadedRec.State != journalStateDispatched || reloadedRec.NativeSessionID != 100 || reloadedRec.NativeBlockID != 200 {
		t.Errorf("unexpected reloaded record: %+v", reloadedRec)
	}
}

func TestJournalSharedSessionAllowsSameSessionNameWithUniqueDeployKeys(t *testing.T) {
	_, journal, journalPath := newTestProvider(t)

	req1 := RuntimeCreateRequest{RequestID: "rtreq_s1", Runtime: RuntimeIDLocal, Harness: "agy", Workspace: "/tmp/fac"}
	req2 := RuntimeCreateRequest{RequestID: "rtreq_s2", Runtime: RuntimeIDLocal, Harness: "agy", Workspace: "/tmp/fac"}
	req3 := RuntimeCreateRequest{RequestID: "rtreq_s3", Runtime: RuntimeIDLocal, Harness: "agy", Workspace: "/tmp/fac"}

	if _, err := journal.RecordAttemptWithSession(req1, "FAC-Tasks", "amg-rtreq_s1", true); err != nil {
		t.Fatalf("first shared attempt failed: %v", err)
	}
	if _, err := journal.RecordAttemptWithSession(req2, "FAC-Tasks", "amg-rtreq_s2", true); err != nil {
		t.Fatalf("second shared attempt on same FAC-Tasks failed: %v", err)
	}
	// Duplicate deployKey must still be rejected!
	if _, err := journal.RecordAttemptWithSession(req3, "FAC-Tasks", "amg-rtreq_s1", true); err == nil {
		t.Fatalf("expected duplicate deployKey to be rejected")
	}
	// Shared session must NOT collide with an existing exclusive session name, and vice versa.
	exclReq := RuntimeCreateRequest{RequestID: "rtreq_excl_1", Runtime: RuntimeIDLocal, Harness: "agy", Workspace: "/tmp/fac"}
	if _, err := journal.RecordAttemptWithSession(exclReq, "amg-rtreq_excl_1", "amg-rtreq_excl_1", false); err != nil {
		t.Fatalf("exclusive attempt failed: %v", err)
	}
	if _, err := journal.RecordAttemptWithSession(req3, "amg-rtreq_excl_1", "amg-rtreq_s3", true); err == nil {
		t.Fatalf("expected shared session colliding with existing exclusive session to be rejected")
	}

	reloaded, err := NewJournal(journalPath)
	if err != nil {
		t.Fatalf("reload shared journal failed: %v", err)
	}
	if r1, ok := reloaded.GetRecord(req1.RequestID); !ok || !r1.SharedSession || r1.DeployKey != "amg-rtreq_s1" {
		t.Fatalf("unexpected r1: %+v", r1)
	}
	if r2, ok := reloaded.GetRecord(req2.RequestID); !ok || !r2.SharedSession || r2.DeployKey != "amg-rtreq_s2" {
		t.Fatalf("unexpected r2: %+v", r2)
	}
}
