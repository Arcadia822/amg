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
