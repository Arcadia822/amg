package core

import (
	"context"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

func historicalInboxBadges(t *testing.T, svc *Service, ctx context.Context, subscriberID string) []model.AppBadge {
	t.Helper()
	badges, err := svc.Apps(ctx, subscriberID)
	if err != nil {
		t.Fatalf("badges: %v", err)
	}
	return badges
}
