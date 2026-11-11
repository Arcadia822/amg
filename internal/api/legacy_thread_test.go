package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/pkg/model"
)

type legacyIsolationCatalog struct {
	*stubCatalog
	calls int
}

func (c *legacyIsolationCatalog) ManageResource(ctx context.Context, app, resource, action string) (any, error) {
	c.calls++
	if access := model.AccessContextFrom(ctx); !access.Management || access.SessionID != "" || access.Token != "" {
		return nil, model.ErrForbidden
	}
	if app != "github" || resource != "concrete-feishu" || action != "legacy-isolation" {
		return nil, model.ErrForbidden
	}
	return model.LegacyThreadIsolation{Version: 1, Threads: map[string]model.LegacyThreadDenial{}}, nil
}

func TestLegacyPreservationHTTPRequiresTrustedManagementAndDeclaredResource(t *testing.T) {
	catalog := &legacyIsolationCatalog{stubCatalog: catalogFixture()}
	catalog.apps[0].Resources = []model.AppResource{{ID: "concrete-feishu", BindingMode: "explicit-owner"}}
	_, svc, session := newToolEnvWith(t, catalog)
	registry, err := plugin.New(context.Background(), plugin.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	server, err := New(svc, registry)
	if err != nil {
		t.Fatal(err)
	}
	for _, headers := range []map[string]string{{"X-AMG-Session-ID": session.ID}, {"Authorization": "Bearer arbitrary"}, {"X-AMG-Session-ID": "unknown"}} {
		req := httptest.NewRequest("POST", "/api/v1/apps/github/resources/concrete-feishu/legacy-isolation", nil)
		for key, value := range headers {
			req.Header.Set(key, value)
		}
		recorder := httptest.NewRecorder()
		server.Handler().ServeHTTP(recorder, req)
		if recorder.Code != http.StatusForbidden {
			t.Fatalf("untrusted preservation reached management: %d %s", recorder.Code, recorder.Body.String())
		}
	}
	if catalog.calls != 0 {
		t.Fatal("untrusted request reached provider")
	}
	ownerHTTPDo(t, server.Handler(), "POST", "/api/v1/apps/github/resources/foreign/legacy-isolation", "", "", http.StatusForbidden)
	if catalog.calls != 0 {
		t.Fatal("undeclared resource reached provider")
	}
	ownerHTTPDo(t, server.Handler(), "POST", "/api/v1/apps/github/resources/concrete-feishu/legacy-isolation", "", "", http.StatusOK)
	if catalog.calls != 1 {
		t.Fatalf("management did not reach provider exactly once: %d", catalog.calls)
	}
}
