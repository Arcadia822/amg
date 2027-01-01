package api

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
)

type streamSSEFrame struct {
	Event   string
	Data    string
	Comment string
}

func startSSEReader(t *testing.T, url string) (<-chan streamSSEFrame, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		cancel()
		t.Fatalf("stream status = %d, want 200", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		_ = resp.Body.Close()
		cancel()
		t.Fatalf("stream Content-Type = %q, want text/event-stream", ct)
	}

	frames := make(chan streamSSEFrame, 32)
	go func() {
		defer resp.Body.Close()
		defer close(frames)
		scanner := bufio.NewScanner(resp.Body)
		var cur streamSSEFrame
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				if cur.Event != "" || cur.Data != "" || cur.Comment != "" {
					select {
					case frames <- cur:
					case <-ctx.Done():
						return
					}
					cur = streamSSEFrame{}
				}
				continue
			}
			switch {
			case strings.HasPrefix(line, ":"):
				cur.Comment = strings.TrimSpace(strings.TrimPrefix(line, ":"))
			case strings.HasPrefix(line, "event:"):
				cur.Event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			case strings.HasPrefix(line, "data:"):
				cur.Data = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
			}
		}
	}()
	return frames, cancel
}

func newStreamTestServer(t *testing.T, debounce, keepalive time.Duration) (*Server, *httptest.Server) {
	t.Helper()
	svc, err := core.New(t.Context(), core.Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Close() })
	srv, err := New(svc, &plugin.Registry{})
	if err != nil {
		t.Fatal(err)
	}
	srv.streamDebounce = debounce
	srv.streamKeepalive = keepalive
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return srv, ts
}

func TestStreamIdleDoesNotEmitDataEvents(t *testing.T) {
	_, ts := newStreamTestServer(t, 50*time.Millisecond, 300*time.Millisecond)
	frames, cancel := startSSEReader(t, ts.URL+"/api/v1/stream")
	defer cancel()

	// Expect initial SSE comment without triggering data events.
	select {
	case frame := <-frames:
		if frame.Data != "" {
			t.Fatalf("expected comment on connect, got data frame: %+v", frame)
		}
		if frame.Comment != "connected" {
			t.Fatalf("initial comment = %q, want %q", frame.Comment, "connected")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial connected comment")
	}

	// Sit idle longer than the legacy 1s ticker; we should only see keepalive comments.
	deadline := time.After(1250 * time.Millisecond)
	keepalives := 0
	for {
		select {
		case frame, ok := <-frames:
			if !ok {
				t.Fatal("stream closed unexpectedly while idle")
			}
			if frame.Data != "" || frame.Event != "" {
				t.Fatalf("idle stream emitted unexpected event/data frame: %+v", frame)
			}
			if frame.Comment == "keepalive" {
				keepalives++
			}
		case <-deadline:
			if keepalives == 0 {
				t.Fatal("expected at least one keepalive comment while idle")
			}
			return
		}
	}
}

func TestStreamMutationEmitsChangeEvent(t *testing.T) {
	_, ts := newStreamTestServer(t, 40*time.Millisecond, 5*time.Second)
	frames, cancel := startSSEReader(t, ts.URL+"/api/v1/stream")
	defer cancel()

	// Drain initial connected comment.
	select {
	case <-frames:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial connected comment")
	}

	body := bytes.NewBufferString(`{"title":"Stream Agent","settings":{"harness":"codex","workspace":"/tmp"}}`)
	req, err := http.NewRequest(http.MethodPut, ts.URL+"/api/v1/agents/stream-agent", body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("PUT /api/v1/agents/stream-agent status = %d, want 200", resp.StatusCode)
	}

	select {
	case frame := <-frames:
		if frame.Event != "change" {
			t.Fatalf("event = %q, want %q (frame=%+v)", frame.Event, "change", frame)
		}
		var payload struct {
			Seq uint64 `json:"seq"`
		}
		if err := json.Unmarshal([]byte(frame.Data), &payload); err != nil {
			t.Fatalf("invalid change payload %q: %v", frame.Data, err)
		}
		if payload.Seq != 1 {
			t.Fatalf("change seq = %d, want 1", payload.Seq)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for change SSE event after mutation")
	}
}

func TestStreamCoalescesRapidMutations(t *testing.T) {
	srv, ts := newStreamTestServer(t, 120*time.Millisecond, 5*time.Second)
	frames, cancel := startSSEReader(t, ts.URL+"/api/v1/stream")
	defer cancel()

	// Drain initial connected comment.
	select {
	case <-frames:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial connected comment")
	}

	for i := 0; i < 5; i++ {
		srv.NotifyChange()
		time.Sleep(10 * time.Millisecond)
	}

	var received []streamSSEFrame
	deadline := time.After(450 * time.Millisecond)
loop:
	for {
		select {
		case frame := <-frames:
			if frame.Event == "change" {
				received = append(received, frame)
			}
		case <-deadline:
			break loop
		}
	}
	if len(received) != 1 {
		t.Fatalf("coalesced change frame count = %d, want 1 (frames=%+v)", len(received), received)
	}
	var payload struct {
		Seq uint64 `json:"seq"`
	}
	if err := json.Unmarshal([]byte(received[0].Data), &payload); err != nil {
		t.Fatalf("invalid change payload %q: %v", received[0].Data, err)
	}
	if payload.Seq != 5 {
		t.Fatalf("coalesced seq = %d, want 5", payload.Seq)
	}
}

func TestShouldNotifyChange(t *testing.T) {
	cases := []struct {
		method string
		path   string
		want   bool
	}{
		{http.MethodGet, "/api/v1/subscribers", false},
		{http.MethodPost, "/api/v1/sessions/s1/heartbeat", false},
		{http.MethodPost, "/api/v1/sessions/s1/endpoint/heartbeat", false},
		{http.MethodPost, "/api/v1/tools/amg_wait", false},
		{http.MethodPost, "/api/v1/tools/amg_apps", false},
		{http.MethodPost, "/api/v1/tools/amg_open", true},
		{http.MethodPost, "/api/v1/tools/amg_send", true},
		{http.MethodPut, "/api/v1/agents/a1", true},
		{http.MethodDelete, "/api/v1/subscriptions/sub1", true},
		{http.MethodPost, "/api/v1/dms", true},
		{http.MethodPost, "/webhook", true},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		if got := shouldNotifyChange(req); got != tc.want {
			t.Errorf("shouldNotifyChange(%s %s) = %v, want %v", tc.method, tc.path, got, tc.want)
		}
	}
}
