package plugin

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// TestStageUnrecognizedEventPreservesBytes pins the staging representation: the
// original body is kept losslessly in one of three encodings, the source is
// never upgraded to verified, and only a real provider delivery identity is
// accepted as a deduplication key.
func TestStageUnrecognizedEventPreservesBytes(t *testing.T) {
	now := time.Now().UTC()
	cases := []struct {
		name        string
		body        []byte
		contentType string
		encoding    string
		wantPayload string
	}{
		{"json", []byte(`{"a":1,"big":9007199254740993}`), "application/json", "json", `{"a":1,"big":9007199254740993}`},
		{"text", []byte("not json at all"), "text/plain", "text", `"not json at all"`},
		{"base64", []byte{0xff, 0xfe, 0x00, 0x01}, "", "base64", `"` + base64.StdEncoding.EncodeToString([]byte{0xff, 0xfe, 0x00, 0x01}) + `"`},
		{"empty", nil, "", "text", `""`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			headers := map[string]string{"Content-Type": tc.contentType}
			event := StageUnrecognizedEvent(headers, tc.body, tc.contentType, UnrecognizedFailure{Reason: UnrecognizedReasonNoPluginClaimed}, now)
			if event.AppID != UnrecognizedAppID || event.Type != UnrecognizedEventType {
				t.Fatalf("unexpected staged event identity: %+v", event)
			}
			if event.Source.Verified || event.Source.Platform != "webhook" {
				t.Fatalf("a staged request must stay unverified: %+v", event.Source)
			}
			var env UnrecognizedEnvelope
			if err := json.Unmarshal(event.Data, &env); err != nil {
				t.Fatalf("decode staged envelope: %v", err)
			}
			if env.PayloadEncoding != tc.encoding {
				t.Fatalf("expected encoding %q, got %q", tc.encoding, env.PayloadEncoding)
			}
			if string(env.Payload) != tc.wantPayload {
				t.Fatalf("expected payload %s, got %s", tc.wantPayload, env.Payload)
			}
			if _, err := NormalizeUnrecognizedEvent(event); err != nil {
				t.Fatalf("staged event must normalize: %v", err)
			}
		})
	}

	// Deduplication is never faked: identical bodies without a delivery identity
	// stay independent, and a real identity dedupes the same delivery.
	plain := StageUnrecognizedEvent(nil, []byte(`{"same":true}`), "", UnrecognizedFailure{Reason: UnrecognizedReasonNoPluginClaimed}, now)
	if plain.DedupKey != "" {
		t.Fatalf("expected no dedup key without a delivery identity, got %q", plain.DedupKey)
	}
	withIdentity := StageUnrecognizedEvent(map[string]string{"X-GitHub-Delivery": "d-9"}, []byte(`{"same":true}`), "application/json", UnrecognizedFailure{Reason: UnrecognizedReasonSchemaInvalid}, now)
	if withIdentity.DedupKey != "del:x-github-delivery:d-9" {
		t.Fatalf("unexpected delivery scoped dedup key %q", withIdentity.DedupKey)
	}
}

// TestUnrecognizedAppIsInSessionOnly pins the delivery declaration: the staging
// App can be watched by an in-session subscriber and can never launch a session,
// and it never raises a notification by default.
func TestUnrecognizedAppIsInSessionOnly(t *testing.T) {
	app, err := BuildUnrecognizedApp()
	if err != nil {
		t.Fatalf("build unrecognized app: %v", err)
	}
	if len(app.App.Delivery.Modes) != 1 || app.App.Delivery.Modes[0] != model.SubscriptionModeInSession {
		t.Fatalf("expected in-session-only delivery, got %+v", app.App.Delivery)
	}
	if app.App.Delivery.DefaultMode != model.SubscriptionModeInSession || app.App.Delivery.DefaultNotify {
		t.Fatalf("expected the in-session default with no notification, got %+v", app.App.Delivery)
	}
	if app.App.Delivery.SupportsMode(model.SubscriptionModeNewSession, UnrecognizedEventType) {
		t.Fatal("a staged request must never be able to launch a session")
	}
}

// TestNormalizeUnrecognizedEventValidatesEnvelope keeps a malformed staged
// envelope from being stored: an unknown reason, encoding or payload shape is
// refused, and the source can never be upgraded to verified by the payload.
func TestNormalizeUnrecognizedEventValidatesEnvelope(t *testing.T) {
	base := func(data string) model.Event {
		return model.Event{
			AppID: UnrecognizedAppID, Type: UnrecognizedEventType,
			Data:   json.RawMessage(data),
			Source: model.Source{Platform: "webhook", Verified: true},
		}
	}
	for _, tc := range []struct{ name, data string }{
		{"unknown reason", `{"format":"amg.unrecognized.v1","reason":"because","payload_encoding":"text","payload":"x"}`},
		{"unknown encoding", `{"format":"amg.unrecognized.v1","reason":"no_plugin_claimed","payload_encoding":"zip","payload":"x"}`},
		{"text payload that is not a string", `{"format":"amg.unrecognized.v1","reason":"no_plugin_claimed","payload_encoding":"text","payload":5}`},
		{"base64 payload that is not base64", `{"format":"amg.unrecognized.v1","reason":"no_plugin_claimed","payload_encoding":"base64","payload":"???"}`},
		{"wrong format", `{"format":"amg.other.v1","reason":"no_plugin_claimed","payload_encoding":"text","payload":"x"}`},
	} {
		if _, err := NormalizeUnrecognizedEvent(base(tc.data)); err == nil {
			t.Errorf("%s: expected rejection", tc.name)
		}
	}
	normalized, err := NormalizeUnrecognizedEvent(base(`{"format":"amg.unrecognized.v1","reason":"signature_invalid","payload_encoding":"text","payload":"x"}`))
	if err != nil {
		t.Fatalf("signature_invalid is a known reason: %v", err)
	}
	if normalized.Source.Verified {
		t.Fatal("normalization must never upgrade an inbound request to a verified source")
	}
	if !strings.Contains(normalized.Summary.Title, UnrecognizedReasonSignatureInvalid) {
		t.Fatalf("expected the reason in the summary, got %q", normalized.Summary.Title)
	}
}
