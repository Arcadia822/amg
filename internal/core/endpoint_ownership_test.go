package core

import (
	"context"
	"errors"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

func TestEndpointOwnershipSurvivesGatewayRestart(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	first := newTestService(t, Options{DataDir: dataDir})
	if _, err := first.RegisterSession(ctx, model.Subscriber{ID: "surviving-process"}); err != nil {
		t.Fatal(err)
	}
	stale := attachTestEndpoint(t, first, "surviving-process")
	current := attachTestEndpoint(t, first, "surviving-process")
	heartbeat, err := first.EndpointHeartbeat(ctx, current.SessionID, current.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second := newTestService(t, Options{DataDir: dataDir})
	fact, err := second.SessionFact(ctx, current.SessionID)
	if err != nil || fact.EndpointOnline || fact.Status == "ended" {
		t.Fatalf("restart changed durable lifecycle or retained reachability: %+v %v", fact, err)
	}
	if err := second.AcknowledgeEndpointHeartbeat(ctx, current.SessionID, current.Generation, heartbeat.ChallengeID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("restart retained an old heartbeat lease: %v", err)
	}
	if _, err := second.AttachEndpointGeneration(ctx, stale.SessionID, stale.Generation); !errors.Is(err, ErrInvalid) {
		t.Fatalf("superseded process reclaimed ownership after restart: %v", err)
	}
	resumed, err := second.AttachEndpointGeneration(ctx, current.SessionID, current.Generation)
	if err != nil {
		t.Fatalf("surviving process could not reconnect: %v", err)
	}
	if resumed.Generation != current.Generation {
		t.Fatal("restart changed the surviving process's ownership")
	}
	if err := second.AcknowledgeEndpointHeartbeat(ctx, current.SessionID, current.Generation, heartbeat.ChallengeID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("reconnect revived a pre-restart challenge: %v", err)
	}
	fresh, err := second.EndpointHeartbeat(ctx, resumed.SessionID, resumed.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if err := second.AcknowledgeEndpointHeartbeat(ctx, resumed.SessionID, resumed.Generation, fresh.ChallengeID); err != nil {
		t.Fatalf("surviving process could not renew its lease: %v", err)
	}
	if err := second.EndSessionGeneration(ctx, resumed.SessionID, resumed.Generation); err != nil {
		t.Fatal(err)
	}
	if _, err := second.AttachEndpointGeneration(ctx, resumed.SessionID, resumed.Generation); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("ended session revived: %v", err)
	}
}

func TestEndpointReconnectRetainsOwnerAndReplacesOnlyItsStream(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "reconnecting-process"}); err != nil {
		t.Fatal(err)
	}
	original := attachTestEndpoint(t, svc, "reconnecting-process")
	heartbeat, err := svc.EndpointHeartbeat(ctx, original.SessionID, original.Generation)
	if err != nil {
		t.Fatal(err)
	}
	interrupted, err := svc.AttachEndpointGeneration(ctx, original.SessionID, original.Generation)
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := svc.AttachEndpointGeneration(ctx, original.SessionID, original.Generation)
	if err != nil {
		t.Fatalf("retry after an unobserved committed attach failed: %v", err)
	}
	if resumed.Generation != original.Generation || interrupted.Generation != original.Generation {
		t.Fatal("transport reconnect rotated process ownership")
	}
	if !endpointDone(original) || !endpointDone(interrupted) || endpointDone(resumed) {
		t.Fatal("reconnect did not replace the previous streams")
	}
	for _, stream := range []*EndpointStream{original, interrupted} {
		if err := svc.DetachEndpoint(ctx, stream); err != nil {
			t.Fatal(err)
		}
	}
	fact, err := svc.SessionFact(ctx, resumed.SessionID)
	if err != nil || !fact.EndpointOnline || endpointDone(resumed) {
		t.Fatalf("a delayed same-owner detach silenced the resumed stream: %+v %v", fact, err)
	}
	if err := svc.AcknowledgeEndpointHeartbeat(ctx, original.SessionID, original.Generation, heartbeat.ChallengeID); !errors.Is(err, ErrInvalid) {
		t.Fatalf("reconnect retained an old stream's heartbeat challenge: %v", err)
	}
	replacement := attachTestEndpoint(t, svc, original.SessionID)
	if replacement.Generation == original.Generation || !endpointDone(resumed) {
		t.Fatal("a replacement process did not take new ownership")
	}
	if _, err := svc.AttachEndpointGeneration(ctx, original.SessionID, original.Generation); !errors.Is(err, ErrInvalid) {
		t.Fatalf("superseded process reclaimed the replacement: %v", err)
	}
	if err := svc.EndSessionGeneration(ctx, original.SessionID, original.Generation); !errors.Is(err, ErrInvalid) {
		t.Fatalf("superseded process finalized the replacement: %v", err)
	}
}

func TestEndpointClaimSurvivesRestartWithoutLearnedGeneration(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	first := newTestService(t, Options{DataDir: dir})
	const id = "unobserved-owner"
	if _, err := first.RegisterSession(ctx, model.Subscriber{ID: id}); err != nil {
		t.Fatal(err)
	}
	initial, err := first.AttachEndpointOwnership(ctx, id, "", "process-a")
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second := newTestService(t, Options{DataDir: dir})
	recovered, err := second.AttachEndpointOwnership(ctx, id, "", "process-a")
	if err != nil || recovered.Generation != initial.Generation {
		t.Fatalf("restart lost the unobserved acquisition: %+v %v", recovered, err)
	}
	replacement, err := second.AttachEndpointOwnership(ctx, id, "", "process-b")
	if err != nil {
		t.Fatal(err)
	}
	if replacement.Generation == initial.Generation || !endpointDone(recovered) {
		t.Fatal("replacement did not take separate ownership")
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
	third := newTestService(t, Options{DataDir: dir})
	if _, err := third.AttachEndpointOwnership(ctx, id, "", "process-a"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("superseded claim became a new acquisition after restart: %v", err)
	}
	if err := third.EndSessionOwnership(ctx, id, "", "process-a"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("superseded claim finalized replacement after restart: %v", err)
	}
	current, err := third.AttachEndpointOwnership(ctx, id, replacement.Generation, "process-b")
	if err != nil || current.Generation != replacement.Generation {
		t.Fatalf("current acquisition failed to reconnect: %+v %v", current, err)
	}
	if err := third.EndSessionOwnership(ctx, id, current.Generation, "unknown-process"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("unknown claim finalized a current generation: %v", err)
	}
	if err := third.EndSessionOwnership(ctx, id, initial.Generation, "process-b"); !errors.Is(err, ErrInvalid) {
		t.Fatalf("mismatched proof finalized the current owner: %v", err)
	}
	if err := third.EndSessionOwnership(ctx, id, "", "process-b"); err != nil {
		t.Fatalf("current acquisition could not finalize without learned headers: %v", err)
	}
	if !endpointDone(current) {
		t.Fatal("explicit finalization left the current stream open")
	}
	if err := third.Close(); err != nil {
		t.Fatal(err)
	}
	fourth := newTestService(t, Options{DataDir: dir})
	if _, err := fourth.AttachEndpointOwnership(ctx, id, "", "process-c"); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("new claim revived a durably ended session: %v", err)
	}
}

func TestEndpointClaimAndObservationCommitAtomically(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	const id = "atomic-owner"
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: id}); err != nil {
		t.Fatal(err)
	}
	original := attachTestEndpoint(t, svc, id)
	if _, err := svc.db.ExecContext(ctx, `CREATE TRIGGER fail_claim_observation BEFORE UPDATE OF endpoint_generation ON subscribers BEGIN SELECT RAISE(ABORT, 'observation failed'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.AttachEndpointOwnership(ctx, id, "", "failed-process"); err == nil {
		t.Fatal("acquisition ignored a failed observation commit")
	}
	if endpointDone(original) {
		t.Fatal("failed acquisition replaced the live stream")
	}
	if _, err := svc.db.ExecContext(ctx, `DROP TRIGGER fail_claim_observation`); err != nil {
		t.Fatal(err)
	}
	stream, err := svc.AttachEndpointOwnership(ctx, id, "", "failed-process")
	if err != nil || stream.Generation == original.Generation {
		t.Fatalf("failed acquisition left a partial receipt: %+v %v", stream, err)
	}
}
