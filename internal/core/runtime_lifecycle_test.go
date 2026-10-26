package core

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/arcadia/amg/internal/model"
)

// lifecycleRuntimeDirectory is the runtime boundary double these lifecycle tests
// use. It answers one creation request and one status query about an original request
// id exactly as the test arranges, and records both sides - how many creation
// requests were ever issued, and which original request id a reconciliation asked
// about - because those are the boundary facts: a lost answer may be queried again,
// but a creation request must never be re-issued.
type lifecycleRuntimeDirectory struct {
	mu      sync.Mutex
	create  func(model.RuntimeCreateRequest) (model.RuntimeCreateResult, error)
	status  func(runtimeID, requestID string) (model.RuntimeCreateResult, error)
	created []model.RuntimeCreateRequest
	queried []lifecycleRequestQuery
}

// lifecycleRequestQuery is one status query: which runtime was asked, and about which
// original request id.
type lifecycleRequestQuery struct {
	RuntimeID string
	RequestID string
}

func (d *lifecycleRuntimeDirectory) Runtime(id string) (model.RuntimeSpec, bool) {
	if id != testRuntimeID {
		return model.RuntimeSpec{}, false
	}
	return model.RuntimeSpec{ID: id, Name: id, Enabled: true}, true
}

func (d *lifecycleRuntimeDirectory) Runtimes() []model.RuntimeSpec {
	spec, _ := d.Runtime(testRuntimeID)
	return []model.RuntimeSpec{spec}
}

func (d *lifecycleRuntimeDirectory) CreateRuntimeSession(_ context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
	d.mu.Lock()
	d.created = append(d.created, req)
	create := d.create
	d.mu.Unlock()
	if create == nil {
		return model.RuntimeCreateResult{}, errors.New("this double must never be asked to create a session")
	}
	return create(req)
}

func (d *lifecycleRuntimeDirectory) RuntimeRequestStatus(_ context.Context, runtimeID, requestID string) (model.RuntimeCreateResult, error) {
	d.mu.Lock()
	d.queried = append(d.queried, lifecycleRequestQuery{RuntimeID: runtimeID, RequestID: requestID})
	status := d.status
	d.mu.Unlock()
	if status == nil {
		return model.RuntimeCreateResult{Status: model.RuntimeStatusUnknown}, nil
	}
	return status(runtimeID, requestID)
}

// creationRequests reports how many creation requests this double was asked for.
func (d *lifecycleRuntimeDirectory) creationRequests() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.created)
}

// statusQueries reports every original request id a reconciliation asked about.
func (d *lifecycleRuntimeDirectory) statusQueries() []lifecycleRequestQuery {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]lifecycleRequestQuery(nil), d.queried...)
}

// launchNewSessionOnce wires one new-session subscription and ingests one matching
// event, so a trigger row is created and dispatched. Nothing about the outcome is
// returned: each test observes the row after the delivery path settles.
func launchNewSessionOnce(t *testing.T, svc *Service, agentID string) {
	t.Helper()
	ctx := context.Background()
	if err := svc.PutAgent(ctx, model.Subscriber{ID: agentID, Title: "Agent"}, model.AgentSettings{
		Runtime: testRuntimeID, Harness: "omp", Workspace: "/tmp/lifecycle-ws",
	}); err != nil {
		t.Fatalf("failed to put agent: %v", err)
	}
	subscribeNewSession(t, svc, agentID, model.Subscription{App: "github"})
	if _, err := svc.Ingest(ctx, model.Event{AppID: "github", Source: model.Source{Platform: "github", Verified: true}, Type: "push", Channel: "main",
		Summary: model.Summary{Title: "Push", Body: "lifecycle"},
		Data:    json.RawMessage(`{"n":1}`)}); err != nil {
		t.Fatalf("failed to ingest event: %v", err)
	}
}

// triggerForAgent reads the single trigger one launch created, through the Service
// API: what an operator can see is what these tests assert.
func triggerForAgent(t *testing.T, svc *Service, agentID string) model.Trigger {
	t.Helper()
	triggers, err := svc.Triggers(context.Background(), agentID)
	if err != nil {
		t.Fatalf("failed to list triggers: %v", err)
	}
	if len(triggers) != 1 {
		t.Fatalf("expected exactly one trigger, got %d", len(triggers))
	}
	return triggers[0]
}

// TestLateLaunchDiagnosticKeepsRegisteredSession verifies the registration/answer
// race in the direction the previous guard missed: a Harness registered first, and
// the runtime's answer arrives afterwards. Only registration proves that a session
// started, so such an answer may never downgrade the row or replace the authoritative
// session id - but its diagnostic is still worth recording, and it may never erase a
// diagnostic the row already records.
func TestLateLaunchDiagnosticKeepsRegisteredSession(t *testing.T) {
	const registeredSession = "sess_late_answer"
	cases := []struct {
		name       string
		answer     func() (model.RuntimeCreateResult, error)
		diagnostic string
	}{
		{
			name: "delivered transport error",
			answer: func() (model.RuntimeCreateResult, error) {
				return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{
					Dispatched: true, Err: errors.New("connection reset after write"),
				}
			},
			diagnostic: "connection reset after write",
		},
		{
			name: "rejection",
			answer: func() (model.RuntimeCreateResult, error) {
				return model.RuntimeCreateResult{
					Status: model.RuntimeStatusRejected, Error: "runtime refused the late answer",
				}, nil
			},
			diagnostic: "runtime refused the late answer",
		},
		{
			name: "unanswerable outcome",
			answer: func() (model.RuntimeCreateResult, error) {
				return model.RuntimeCreateResult{
					Status: model.RuntimeStatusUnknown, Error: "runtime cannot state the session",
				}, nil
			},
			diagnostic: "runtime cannot state the session",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runtimes := &lifecycleRuntimeDirectory{}
			svc := newTestService(t, Options{Runtimes: runtimes})
			agentID := "agent_late_answer"
			runtimes.create = func(req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
				// The Harness registers before the runtime answers, which is the
				// ordering a real provider can produce: the session is authoritative
				// before anything is known about how the dispatch went.
				if _, err := svc.RegisterSession(context.Background(), model.Subscriber{
					ID: registeredSession, Title: "Late", Harness: "omp", Workspace: "/tmp/lifecycle-ws",
					TriggerID: req.TriggerID,
				}); err != nil {
					return model.RuntimeCreateResult{}, err
				}
				return tc.answer()
			}
			launchNewSessionOnce(t, svc, agentID)

			// Wait for the late answer itself: the registration already settled the
			// status, so the diagnostic is what proves the answer was recorded.
			status, sessionID, receiptRef, _ := waitForTrigger(t, svc, func(_, _, _, diagnostic string) bool {
				return strings.Contains(diagnostic, tc.diagnostic)
			})
			if status != TriggerStatusStarted {
				t.Fatalf("a late answer must never downgrade a started trigger, got %q", status)
			}
			if sessionID != registeredSession {
				t.Fatalf("the authoritative session id must survive a late answer, got %q", sessionID)
			}
			if receiptRef != "" {
				t.Fatalf("an answer that names no session must not record a receipt, got %q", receiptRef)
			}
			trigger := triggerForAgent(t, svc, agentID)
			if trigger.Status != TriggerStatusStarted || trigger.SessionID != registeredSession {
				t.Fatalf("the Service API must report the started session, got status=%q session=%q", trigger.Status, trigger.SessionID)
			}
			if !strings.Contains(trigger.Error, tc.diagnostic) {
				t.Fatalf("the late diagnostic must be visible on the trigger, got %q", trigger.Error)
			}
			if n := runtimes.creationRequests(); n != 1 {
				t.Fatalf("a late answer must never cause another creation request, got %d", n)
			}

			// The writers the delivery path uses are also the guard against a silent
			// write: an answer that carries no diagnostic may not erase the recorded
			// one, and a first receipt is still recorded without touching the session.
			svc.recordLaunchFailure(trigger.ID, "")
			svc.recordLaunchOutcome(trigger.ID, model.RuntimeCreateResult{
				Status: model.RuntimeStatusCreated, SessionRef: "rt-late-receipt", Entry: validEntry(),
			})
			settled := triggerForAgent(t, svc, agentID)
			if settled.Status != TriggerStatusStarted || settled.SessionID != registeredSession {
				t.Fatalf("a late receipt must never downgrade the registered session, got status=%q session=%q", settled.Status, settled.SessionID)
			}
			if !strings.Contains(settled.Error, tc.diagnostic) {
				t.Fatalf("an empty diagnostic must not erase the recorded one, got %q", settled.Error)
			}
			if settled.RuntimeSessionRef != "rt-late-receipt" {
				t.Fatalf("a first receipt must still be recorded, got %q", settled.RuntimeSessionRef)
			}
			if string(settled.Entry) != string(validEntry()) {
				t.Fatalf("the first receipt's entry must be recorded, got %s", settled.Entry)
			}
		})
	}
}

// TestUnknownLaunchReconciledByOriginalRequestOnly verifies restart recovery of a
// persisted unknown outcome: the row is resolved by querying the ORIGINAL request id
// it records, a receipt stays a receipt, a rejection fails the row, and whatever the
// runtime cannot state leaves it unknown. No creation request is ever issued again,
// so a restart can never re-execute a historical launch.
func TestUnknownLaunchReconciledByOriginalRequestOnly(t *testing.T) {
	cases := []struct {
		name           string
		answer         func(runtimeID, requestID string) (model.RuntimeCreateResult, error)
		wantStatus     string
		wantDiagnostic string
		wantReceiptRef string
	}{
		{
			name: "receipt",
			answer: func(string, string) (model.RuntimeCreateResult, error) {
				return model.RuntimeCreateResult{
					Status: model.RuntimeStatusCreated, SessionRef: "rt-reconciled", Entry: validEntry(),
				}, nil
			},
			wantStatus:     TriggerStatusLaunching,
			wantReceiptRef: "rt-reconciled",
		},
		{
			name: "rejection",
			answer: func(string, string) (model.RuntimeCreateResult, error) {
				return model.RuntimeCreateResult{Status: model.RuntimeStatusRejected, Error: "runtime is offline"}, nil
			},
			wantStatus:     TriggerStatusFailed,
			wantDiagnostic: "runtime is offline",
		},
		{
			// An answer with nothing to say may never erase the diagnostic the row
			// already records, so the expectation is the seeded one below.
			name: "rejection without a reason",
			answer: func(string, string) (model.RuntimeCreateResult, error) {
				return model.RuntimeCreateResult{Status: model.RuntimeStatusRejected}, nil
			},
			wantStatus: TriggerStatusFailed,
		},
		{
			name: "unanswerable",
			answer: func(string, string) (model.RuntimeCreateResult, error) {
				return model.RuntimeCreateResult{Status: model.RuntimeStatusUnknown}, nil
			},
			wantStatus:     TriggerStatusUnknown,
			wantDiagnostic: unknownLaunchOutcome,
		},
		{
			name: "unreachable runtime",
			answer: func(string, string) (model.RuntimeCreateResult, error) {
				return model.RuntimeCreateResult{}, errors.New("dial herdr: connection refused")
			},
			wantStatus:     TriggerStatusUnknown,
			wantDiagnostic: "dial herdr: connection refused",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			const agentID = "agent_lost_answer"
			triggerID, requestID, seededDiagnostic := seedUnknownTrigger(t, dir, agentID)

			reconciled := &lifecycleRuntimeDirectory{status: tc.answer}
			svc := newTestService(t, Options{DataDir: dir, Runtimes: reconciled})

			queries := reconciled.statusQueries()
			if len(queries) != 1 {
				t.Fatalf("a reconciliation must ask exactly once about the lost request, got %+v", queries)
			}
			if queries[0].RuntimeID != testRuntimeID || queries[0].RequestID != requestID {
				t.Fatalf("a reconciliation must ask the original request id only, got %+v", queries[0])
			}
			if n := reconciled.creationRequests(); n != 0 {
				t.Fatalf("a reconciliation must never issue a creation request, got %d", n)
			}

			status, sessionID, receiptRef, diagnostic := readTrigger(t, svc, triggerID)
			if status != tc.wantStatus {
				t.Fatalf("expected the reconciled row to be %q, got %q (error %q)", tc.wantStatus, status, diagnostic)
			}
			if sessionID != "" {
				t.Fatalf("only a Harness registration may bind a session, got %q", sessionID)
			}
			if receiptRef != tc.wantReceiptRef {
				t.Fatalf("expected the row to record receipt %q, got %q", tc.wantReceiptRef, receiptRef)
			}
			if tc.wantDiagnostic == "" {
				// An answer with nothing to say leaves the recorded diagnostic
				// exactly as it was.
				if diagnostic != seededDiagnostic {
					t.Fatalf("an answer with no diagnostic must not erase the recorded one, got %q, want %q", diagnostic, seededDiagnostic)
				}
			} else if !strings.Contains(diagnostic, tc.wantDiagnostic) {
				t.Fatalf("expected a diagnostic containing %q, got %q", tc.wantDiagnostic, diagnostic)
			}

			if tc.wantReceiptRef == "" {
				return
			}
			// A receipt is a creation fact, never a started session: the resolved row
			// is again awaiting the Harness registration that alone starts it.
			trigger := triggerForAgent(t, svc, agentID)
			if string(trigger.Entry) != string(validEntry()) {
				t.Fatalf("the reconciled receipt's entry must be recorded, got %s", trigger.Entry)
			}
			if _, err := svc.RegisterSession(context.Background(), model.Subscriber{
				ID: "sess_reconciled", Title: "Reconciled", Harness: "omp", Workspace: "/tmp/lifecycle-ws",
				TriggerID: triggerID,
			}); err != nil {
				t.Fatalf("failed to register the session: %v", err)
			}
			status, sessionID, _, _ = readTrigger(t, svc, triggerID)
			if status != TriggerStatusStarted || sessionID != "sess_reconciled" {
				t.Fatalf("a reconciled receipt must leave the row awaiting its registration, got status=%q session=%q", status, sessionID)
			}
		})
	}
}

// seedUnknownTrigger leaves one trigger the way a crash mid-dispatch does: the
// creation request reached the runtime, the runtime's answer never came back, and the
// row records the original request id that is the only handle on the outcome. It
// returns the trigger id, that request id, and the diagnostic the row carries.
func seedUnknownTrigger(t *testing.T, dir, agentID string) (triggerID, requestID, diagnostic string) {
	t.Helper()
	const lostAnswer = "connection reset after write"
	lost := &lifecycleRuntimeDirectory{create: func(model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
		return model.RuntimeCreateResult{}, model.RuntimeDeliveryError{Dispatched: true, Err: errors.New(lostAnswer)}
	}}
	svc := newTestService(t, Options{DataDir: dir, Runtimes: lost})
	launchNewSessionOnce(t, svc, agentID)
	status, _, _, diagnostic := waitForTrigger(t, svc, func(_, _, _, diagnostic string) bool {
		return strings.Contains(diagnostic, lostAnswer)
	})
	if status != TriggerStatusUnknown {
		t.Fatalf("an answer nobody received must be recorded as unknown, got %q", status)
	}
	trigger := triggerForAgent(t, svc, agentID)
	if trigger.RuntimeRequestID == "" {
		t.Fatalf("an unknown outcome must record the original request id")
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("failed to close the first service: %v", err)
	}
	return trigger.ID, trigger.RuntimeRequestID, diagnostic
}

// TestRepeatLaunchReceiptIsIdempotentAndConflictKeepsRecordedOne verifies that a
// receipt is recorded once and never rewrites the fact it recorded: the same receipt
// again changes nothing, and a receipt naming a different session keeps the recorded
// session and reports the disagreement on the row instead of replacing it.
func TestRepeatLaunchReceiptIsIdempotentAndConflictKeepsRecordedOne(t *testing.T) {
	const recordedRef = "rt-recorded"
	cases := []struct {
		name    string
		answer  model.RuntimeCreateResult
		wantErr []string
	}{
		{
			name: "identical receipt",
			answer: model.RuntimeCreateResult{
				Status: model.RuntimeStatusCreated, SessionRef: recordedRef, Entry: validEntry(),
			},
		},
		{
			name: "conflicting receipt",
			answer: model.RuntimeCreateResult{
				Status: model.RuntimeStatusCreated, SessionRef: "rt-impostor", Entry: validEntry(),
			},
			wantErr: []string{"runtime_receipt_conflict", recordedRef, "rt-impostor"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			const agentID = "agent_receipt"
			first := &lifecycleRuntimeDirectory{create: func(model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
				return model.RuntimeCreateResult{
					Status: model.RuntimeStatusCreated, SessionRef: recordedRef, Entry: validEntry(),
				}, nil
			}}
			svc := newTestService(t, Options{DataDir: dir, Runtimes: first})
			launchNewSessionOnce(t, svc, agentID)
			status, _, _, _ := waitForTrigger(t, svc, func(_, _, receiptRef, _ string) bool {
				return receiptRef == recordedRef
			})
			if status != TriggerStatusLaunching {
				t.Fatalf("a receipt is not a started session, got status %q", status)
			}
			recorded := triggerForAgent(t, svc, agentID)
			if string(recorded.Entry) != string(validEntry()) {
				t.Fatalf("the first receipt's entry must be recorded, got %s", recorded.Entry)
			}
			if err := svc.Close(); err != nil {
				t.Fatalf("failed to close the first service: %v", err)
			}

			// The process restarts and asks the same original request again.
			second := &lifecycleRuntimeDirectory{status: func(string, string) (model.RuntimeCreateResult, error) {
				return tc.answer, nil
			}}
			restarted := newTestService(t, Options{DataDir: dir, Runtimes: second})
			answer := triggerForAgent(t, restarted, agentID)
			if answer.RuntimeSessionRef != recordedRef {
				t.Fatalf("the recorded session must stay authoritative, got %q", answer.RuntimeSessionRef)
			}
			if string(answer.Entry) != string(validEntry()) {
				t.Fatalf("the recorded entry must stay authoritative, got %s", answer.Entry)
			}
			if answer.Status != TriggerStatusLaunching || answer.SessionID != "" {
				t.Fatalf("a receipt never resolves the trigger, got status=%q session=%q", answer.Status, answer.SessionID)
			}
			for _, want := range tc.wantErr {
				if !strings.Contains(answer.Error, want) {
					t.Fatalf("the conflict must name %q, got %q", want, answer.Error)
				}
			}
			if len(tc.wantErr) == 0 && answer.Error != "" {
				t.Fatalf("an identical repeat receipt must record nothing new, got error %q", answer.Error)
			}
			if n := second.creationRequests(); n != 0 {
				t.Fatalf("asking the original request again must never create a session, got %d", n)
			}
		})
	}
}

// TestReceiptConflictKeepsEarlierDiagnostic verifies that a receipt conflict is a
// merged diagnostic, never a replacement: a known instruction-delivery fault recorded
// with the first receipt survives a conflicting receipt from the original-request
// lookup, the conflict names both session refs, and a repeat of the same conflicting
// receipt records nothing new.
func TestReceiptConflictKeepsEarlierDiagnostic(t *testing.T) {
	const recordedRef = "rt-recorded"
	const priorDiagnostic = "session created but initial instruction was not delivered: prompt rejected"
	dir := t.TempDir()
	const agentID = "agent_receipt_diag"
	first := &lifecycleRuntimeDirectory{create: func(model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
		return model.RuntimeCreateResult{
			Status:     model.RuntimeStatusCreated,
			SessionRef: recordedRef,
			Entry:      validEntry(),
			Error:      priorDiagnostic,
		}, nil
	}}
	svc := newTestService(t, Options{DataDir: dir, Runtimes: first})
	launchNewSessionOnce(t, svc, agentID)
	// The delivery path is asynchronous, so the first receipt is observed settled
	// before the row that records it is asserted.
	waitForTrigger(t, svc, func(_, _, receiptRef, _ string) bool {
		return receiptRef == recordedRef
	})
	recorded := triggerForAgent(t, svc, agentID)
	if recorded.RuntimeSessionRef != recordedRef {
		t.Fatalf("the first receipt must be recorded, got %q", recorded.RuntimeSessionRef)
	}
	if !strings.Contains(recorded.Error, priorDiagnostic) {
		t.Fatalf("the instruction-delivery fault must be recorded, got %q", recorded.Error)
	}
	if err := svc.Close(); err != nil {
		t.Fatalf("failed to close the first service: %v", err)
	}

	// The gateway restarts and the original request lookup answers with a receipt
	// naming a different session than the recorded one. The recorded receipt, its
	// entry and the delivery fault all survive, and the conflict is merged after
	// them.
	conflicting := &lifecycleRuntimeDirectory{status: func(string, string) (model.RuntimeCreateResult, error) {
		return model.RuntimeCreateResult{
			Status:     model.RuntimeStatusCreated,
			SessionRef: "rt-impostor",
			Entry:      validEntry(),
		}, nil
	}}
	restarted := newTestService(t, Options{DataDir: dir, Runtimes: conflicting})
	conflicted := triggerForAgent(t, restarted, agentID)
	if conflicted.RuntimeSessionRef != recordedRef {
		t.Fatalf("the recorded receipt must survive the conflict, got %q", conflicted.RuntimeSessionRef)
	}
	if string(conflicted.Entry) != string(validEntry()) {
		t.Fatalf("the recorded entry must survive the conflict, got %s", conflicted.Entry)
	}
	if !strings.Contains(conflicted.Error, priorDiagnostic) {
		t.Fatalf("the earlier instruction-delivery fault must survive the receipt conflict, got %q", conflicted.Error)
	}
	for _, want := range []string{"runtime_receipt_conflict", recordedRef, "rt-impostor"} {
		if !strings.Contains(conflicted.Error, want) {
			t.Fatalf("the receipt conflict must name %q, got %q", want, conflicted.Error)
		}
	}

	// The same conflicting answer again changes nothing: no duplicate conflict
	// note, no duplicated delivery fault.
	if err := restarted.Close(); err != nil {
		t.Fatalf("failed to close the restarted service: %v", err)
	}
	repeat := &lifecycleRuntimeDirectory{status: func(string, string) (model.RuntimeCreateResult, error) {
		return model.RuntimeCreateResult{
			Status:     model.RuntimeStatusCreated,
			SessionRef: "rt-impostor",
			Entry:      validEntry(),
		}, nil
	}}
	again := newTestService(t, Options{DataDir: dir, Runtimes: repeat})
	repeated := triggerForAgent(t, again, agentID)
	if repeated.Error != conflicted.Error {
		t.Fatalf("an identical conflicting receipt must record nothing new, got %q vs %q", repeated.Error, conflicted.Error)
	}
}
