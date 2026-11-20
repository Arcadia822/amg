package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/arcadia/amg/internal/plugin"
)

func schemaRequest(ifNoneMatch string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, "/api/v1/tool-schemas", nil)
	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}
	return req
}

// A session that already holds the catalog must be able to revalidate it with a
// single 304 instead of pulling the whole payload again over a thin uplink.
func TestToolSchemasRevalidatesWithETag(t *testing.T) {
	server := &Server{Plugins: &plugin.Registry{}}

	first := httptest.NewRecorder()
	server.toolSchemas(first, schemaRequest(""))
	if first.Code != http.StatusOK {
		t.Fatalf("first fetch status = %d, want 200", first.Code)
	}
	etag := first.Header().Get("ETag")
	if etag == "" {
		t.Fatal("first fetch carried no ETag")
	}
	var definitions []map[string]any
	if err := json.Unmarshal(first.Body.Bytes(), &definitions); err != nil {
		t.Fatalf("first fetch is not a JSON array: %v", err)
	}
	if len(definitions) == 0 {
		t.Fatal("first fetch returned no tool definitions")
	}

	second := httptest.NewRecorder()
	server.toolSchemas(second, schemaRequest(etag))
	if second.Code != http.StatusNotModified {
		t.Fatalf("revalidation status = %d, want 304", second.Code)
	}
	if second.Body.Len() != 0 {
		t.Fatalf("revalidation body = %q bytes, want empty", second.Body.String())
	}
}

// Invalidation re-renders the payload; an unchanged catalog keeps its validator,
// so the next plain fetch is a 200 whose ETag matches the one served before.
func TestInvalidateSchemasRerendersThePayload(t *testing.T) {
	server := &Server{Plugins: &plugin.Registry{}}
	before := httptest.NewRecorder()
	server.toolSchemas(before, schemaRequest(""))
	etag := before.Header().Get("ETag")

	server.invalidateSchemas()

	after := httptest.NewRecorder()
	server.toolSchemas(after, schemaRequest(""))
	if after.Code != http.StatusOK {
		t.Fatalf("status after invalidation = %d, want 200", after.Code)
	}
	if after.Body.Len() == 0 {
		t.Fatal("invalidation did not force the payload to be re-rendered")
	}
	if got := after.Header().Get("ETag"); got != etag {
		t.Fatalf("ETag changed for an unchanged catalog: %q != %q", got, etag)
	}
}

func TestEtagMatches(t *testing.T) {
	const etag = `"abc123"`
	for _, tc := range []struct {
		header string
		want   bool
	}{
		{header: "", want: false},
		{header: etag, want: true},
		{header: `"other", ` + etag, want: true},
		{header: `W/` + etag, want: true},
		{header: "*", want: true},
		{header: `"other"`, want: false},
	} {
		if got := etagMatches(tc.header, etag); got != tc.want {
			t.Errorf("etagMatches(%q) = %v, want %v", tc.header, got, tc.want)
		}
	}
}
