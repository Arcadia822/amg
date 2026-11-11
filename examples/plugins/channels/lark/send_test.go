package main

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
)

func newDeliveringBridge(t *testing.T, platform *fakelark.Server, app *fakeApp) *bridge {
	t.Helper()
	if app == nil {
		app = newFakeApp()
	}
	b := &bridge{
		logger: channel.NewLogger(&testWriter{t: t}),
		cfg:    config{appID: "cli_test", appSecret: "fake-app-secret", domain: platform.URL()},
		app:    mustLoadApp(t),
	}
	var resourceErr error
	b.resource, resourceErr = concreteResource(b.cfg)
	if resourceErr != nil {
		t.Fatal(resourceErr)
	}
	b.api = lark.NewClient(b.cfg.appID, b.cfg.appSecret,
		lark.WithOpenBaseUrl(b.cfg.domain),
		lark.WithLogger(b.logger),
		lark.WithLogLevel(larkcore.LogLevelInfo),
		lark.WithReqTimeout(sendBudget),
	)
	b.tokens = newTokenSource(&http.Client{Timeout: sendBudget}, b.cfg.domain, b.cfg.appID, b.cfg.appSecret)
	b.bindScope(app)
	t.Cleanup(b.unbindScope)
	return b
}

func TestTenantTokenIsCachedAndInvalidated(t *testing.T) {
	platform := fakelark.New(t)
	b := newDeliveringBridge(t, platform, newFakeApp())
	first, err := b.tokens.get(context.Background())
	if err != nil {
		t.Fatalf("fetch token: %v", err)
	}
	second, err := b.tokens.get(context.Background())
	if err != nil {
		t.Fatalf("cached token: %v", err)
	}
	if first != second || platform.TokenCalls() != 1 {
		t.Fatalf("a cached token must be reused (calls=%d)", platform.TokenCalls())
	}
	b.tokens.invalidate()
	if _, err := b.tokens.get(context.Background()); err != nil {
		t.Fatalf("fetch token after invalidate: %v", err)
	}
	if platform.TokenCalls() != 2 {
		t.Fatalf("an invalidated token must be fetched again, calls=%d", platform.TokenCalls())
	}
}

func TestThreadSendReportsPlatformOutcome(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode fakelark.SendMode
		want string
	}{
		{"refused", fakelark.SendBusinessRefusal, "was refused"},
		{"server error", fakelark.SendServerError, "unknown outcome"},
		{"lost response", fakelark.SendDropAfterRead, "unknown outcome"},
		{"missing receipt", fakelark.SendNoMessageID, "returned no message id"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			platform := fakelark.New(t)
			platform.SetSendMode(tc.mode)
			b := newDeliveringBridge(t, platform, newFakeApp())
			token, err := b.tokens.get(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			_, _, err = b.sendLaneRoot(context.Background(), token, "ou_owner", "hello", "send-outcome")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
			if len(platform.Sends()) != 1 {
				t.Fatalf("a failed send must not be retried, got %+v", platform.Sends())
			}
		})
	}
}

func TestTenantTokenRefusalIsNotASend(t *testing.T) {
	platform := fakelark.New(t)
	platform.SetTokenMode(fakelark.SendBusinessRefusal)
	b := newDeliveringBridge(t, platform, newFakeApp())
	_, err := b.tokens.get(context.Background())
	if err == nil {
		t.Fatal("a refused credential must be an error")
	}
	if len(platform.Sends()) != 0 {
		t.Fatal("a credential failure must not produce a message request")
	}
}
