package api

import (
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func replyRequest(encoding string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, "/api/v1/tool-schemas", nil)
	if encoding != "" {
		req.Header.Set("Accept-Encoding", encoding)
	}
	return req
}

func replyBody(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	res := rec.Result()
	if res.Header.Get("Content-Encoding") != "gzip" {
		return rec.Body.String()
	}
	reader, err := gzip.NewReader(res.Body)
	if err != nil {
		t.Fatalf("gzip body is not readable: %v", err)
	}
	defer reader.Close()
	body, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("failed to decompress reply: %v", err)
	}
	return string(body)
}

func TestReplyCompressesLargeJSONOnlyWhenAccepted(t *testing.T) {
	payload := map[string]any{"items": strings.Repeat("tool-schema", 400)}
	plain, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	want := string(plain) + "\n"

	for _, tc := range []struct {
		name     string
		encoding string
		compress bool
	}{
		{"gzip accepted", "gzip, deflate, br", true},
		{"wildcard accepted", "*", true},
		{"gzip refused", "gzip;q=0", false},
		{"no header", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			reply(rec, replyRequest(tc.encoding), payload, nil)
			res := rec.Result()
			if got := res.Header.Get("Content-Encoding"); (got == "gzip") != tc.compress {
				t.Errorf("Content-Encoding = %q, want gzip=%v", got, tc.compress)
			}
			if res.Header.Get("Vary") != "Accept-Encoding" {
				t.Errorf("Vary = %q, want Accept-Encoding", res.Header.Get("Vary"))
			}
			if got := replyBody(t, rec); got != want {
				t.Errorf("decoded body differs from the plain JSON answer")
			}
			if tc.compress && rec.Body.Len() >= len(plain)/2 {
				t.Errorf("compressed body %d bytes is not substantially smaller than %d", rec.Body.Len(), len(plain))
			}
		})
	}
}

func TestReplyLeavesSmallAnswersUncompressed(t *testing.T) {
	rec := httptest.NewRecorder()
	reply(rec, replyRequest("gzip"), map[string]any{"ok": true}, nil)
	if got := rec.Result().Header.Get("Content-Encoding"); got != "" {
		t.Errorf("small answer was compressed: %q", got)
	}
	if got := rec.Body.String(); got != "{\"ok\":true}\n" {
		t.Errorf("body = %q", got)
	}
}

func TestReplyKeepsErrorStatusWhenCompressed(t *testing.T) {
	err := errors.New(strings.Repeat("catalog unavailable", 100))
	rec := httptest.NewRecorder()
	reply(rec, replyRequest("gzip"), nil, err)
	res := rec.Result()
	if res.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", res.StatusCode)
	}
	if res.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("large error answer was not compressed")
	}
	var decoded map[string]any
	if unmarshalErr := json.Unmarshal([]byte(replyBody(t, rec)), &decoded); unmarshalErr != nil {
		t.Fatalf("error answer is not JSON: %v", unmarshalErr)
	}
	if decoded["error"] != err.Error() {
		t.Errorf("compressed error answer lost its message")
	}
}
