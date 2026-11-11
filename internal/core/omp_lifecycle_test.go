package core

import (
	"context"
	"errors"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

func TestOMPReplacementFencesDelayedTransportCallbacks(t *testing.T) {
	ctx := context.Background()
	svc := newTestService(t, Options{})
	original, err := svc.RegisterSession(ctx, model.Subscriber{ID: "real-omp-id", Harness: "omp", Workspace: "/worker"})
	if err != nil {
		t.Fatal(err)
	}
	a := attachTestEndpoint(t, svc, original.ID)
	resumed, err := svc.RegisterSession(ctx, model.Subscriber{ID: original.ID, Harness: "omp", Workspace: "/worker"})
	if err != nil || resumed.ID != original.ID || !resumed.CreatedAt.Equal(original.CreatedAt) {
		t.Fatalf("resume changed durable identity: %+v %v", resumed, err)
	}
	b := attachTestEndpoint(t, svc, original.ID)
	if !endpointDone(a) || endpointDone(b) {
		t.Fatal("replacement must own exactly one endpoint")
	}
	if err := svc.DetachEndpoint(ctx, a); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.AttachEndpointGeneration(ctx, original.ID, a.Generation); !errors.Is(err, ErrInvalid) {
		t.Fatalf("old process reclaimed replacement: %v", err)
	}
	if err := svc.EndSessionGeneration(ctx, original.ID, a.Generation); !errors.Is(err, ErrInvalid) {
		t.Fatalf("late finalization ended replacement: %v", err)
	}
	fact, err := svc.SessionFact(ctx, original.ID)
	if err != nil || fact.Status == "ended" || !fact.EndpointOnline || endpointDone(b) {
		t.Fatalf("late cleanup affected current process: %+v %v", fact, err)
	}
	if err := svc.DetachEndpoint(ctx, b); err != nil {
		t.Fatal(err)
	}
	c, err := svc.AttachEndpointGeneration(ctx, original.ID, b.Generation)
	if err != nil {
		t.Fatalf("ordinary active reconnect refused: %v", err)
	}
	if err := svc.EndSessionGeneration(ctx, original.ID, c.Generation); err != nil {
		t.Fatal(err)
	}
	if !endpointDone(c) {
		t.Fatal("explicit finalization left endpoint live")
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: original.ID}); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("ended session revived: %v", err)
	}
	if _, err := svc.AttachEndpointGeneration(ctx, original.ID, c.Generation); !errors.Is(err, ErrAlreadyEnded) {
		t.Fatalf("ended endpoint revived: %v", err)
	}
}
