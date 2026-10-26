package plugin

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/arcadia/amg/internal/model"
)

const (
	// UnrecognizedAppID is the builtin App that stages one inbound POST /webhook
	// request no installed plugin claimed, or claimed but refused by its schema.
	// It is a debugging staging area, not a messaging App: the delivery
	// declaration only allows in-session subscriptions, so a staged request can
	// never launch a new session, and reading it is a separate, explicit act.
	UnrecognizedAppID = "unrecognized"

	// UnrecognizedEventType is the only event type the staging App normalizes.
	UnrecognizedEventType = "unrecognized.received"

	// UnrecognizedEnvelopeFormat identifies the stored staging envelope.
	UnrecognizedEnvelopeFormat = "amg.unrecognized.v1"

	// unrecognizedDeliveryPath documents where the staged requests arrive.
	unrecognizedDeliveryPath = "/webhook"
)

// The stable failure vocabulary recorded with every staged request. The reason
// is part of the stored payload so a reader can tell why the request never
// reached its claimed App; the later inbound signature gate (FAC-35) records a
// rejected admission with the same representation instead of a second one.
const (
	// UnrecognizedReasonNoPluginClaimed: no installed plugin recognized the
	// payload as its own.
	UnrecognizedReasonNoPluginClaimed = "no_plugin_claimed"
	// UnrecognizedReasonSchemaInvalid: a plugin claimed the payload but its
	// normalized event failed validation (type, field or content).
	UnrecognizedReasonSchemaInvalid = "schema_invalid"
	// UnrecognizedReasonSignatureInvalid is reserved for the inbound signature
	// verification gate: an admission refused before recognition records this
	// reason, so the staging representation is already the admission result
	// interface that gate reuses.
	UnrecognizedReasonSignatureInvalid = "signature_invalid"
)

// UnrecognizedFailure is why one inbound request was staged instead of being
// ingested under a claiming App. It is the shared admission-result shape, so a
// later admission gate (inbound signature verification) records its refusal
// through the same interface.
type UnrecognizedFailure = model.InboundFailure

// unrecognizedSchema is the catalog record of the stored staging envelope. It
// describes what a reader will find, not an input a publisher may send: the
// staging App is written only by the /webhook admission path.
var unrecognizedSchema = json.RawMessage(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "UnrecognizedEvent",
  "type": "object",
  "properties": {
    "type": {
      "type": "string",
      "enum": ["unrecognized.received"],
      "description": "Staged inbound request"
    },
    "data": {
      "type": "object",
      "properties": {
        "format": { "type": "string", "enum": ["amg.unrecognized.v1"] },
        "reason": {
          "type": "string",
          "enum": ["no_plugin_claimed", "schema_invalid", "signature_invalid"],
          "description": "Why the request was staged instead of claimed"
        },
        "detail": { "type": "string", "description": "Human-readable failure detail" },
        "content_type": { "type": ["string", "null"], "description": "Request Content-Type header" },
        "payload_encoding": {
          "type": "string",
          "enum": ["json", "text", "base64"],
          "description": "How the original request body is embedded in payload"
        },
        "payload": {
          "type": ["object", "array", "string", "number", "boolean", "null"],
          "description": "Original request body: embedded JSON, a JSON string of the text, or a base64 string of opaque bytes"
        }
      },
      "required": ["format", "reason", "payload_encoding", "payload"]
    }
  }
}`)

// BuildUnrecognizedApp constructs and compiles the Unrecognized staging app.
// It declares in-session delivery only: an untrusted inbound body is never a
// reason to launch a session, and a default notification would turn any
// internet-visible endpoint into a notification amplifier.
func BuildUnrecognizedApp() (*CompiledApp, error) {
	return CompileApp(model.App{
		ID:       UnrecognizedAppID,
		Name:     "Unrecognized",
		PluginID: "builtin",
		Enabled:  true,
		Delivery: model.AppDelivery{
			Modes:         []string{model.SubscriptionModeInSession},
			DefaultMode:   model.SubscriptionModeInSession,
			DefaultNotify: false,
		},
		Schema:          unrecognizedSchema,
		EventTypes:      []string{UnrecognizedEventType},
		Fields:          []model.Field{{Path: "data.reason", Type: "string", Description: "Why the request was staged"}},
		RetainedHistory: true,
		TitleTemplate:   "Unrecognized",
		BodyTemplate:    "{{data.reason}}",
	})
}

// UnrecognizedEnvelope is the envelope stored in event.data for staged
// requests. The original body is preserved byte-for-byte: a JSON body is
// embedded as raw JSON (numbers keep their exact lexical form), non-JSON text
// becomes a JSON string, and opaque bytes become a base64 string.
type UnrecognizedEnvelope struct {
	Format          string          `json:"format"`
	Reason          string          `json:"reason"`
	Detail          string          `json:"detail,omitempty"`
	ContentType     string          `json:"content_type,omitempty"`
	PayloadEncoding string          `json:"payload_encoding"`
	Payload         json.RawMessage `json:"payload"`
}

// StageUnrecognizedEvent builds the staging event for one inbound request.
// headers are the already-sanitized request headers; raw is the original body
// exactly as received; failure states why the request was staged. The event
// dedupes only on a real source delivery identity the request presented: the
// same provider retry returns the stored event, while an identical body
// without an identity is an independent request and gets its own record.
func StageUnrecognizedEvent(headers map[string]string, raw []byte, contentType string, failure UnrecognizedFailure, now time.Time) model.Event {
	env := UnrecognizedEnvelope{
		Format: UnrecognizedEnvelopeFormat,
		Reason: failure.Reason,
		Detail: failure.Detail,
	}
	env.Payload, env.PayloadEncoding = encodeUnrecognizedPayload(raw)
	if trimmed := strings.TrimSpace(contentType); trimmed != "" {
		env.ContentType = trimmed
	}
	data, err := json.Marshal(env)
	if err != nil {
		// The envelope holds only strings and raw JSON that was valid a moment
		// ago; a marshal failure here would be a programming error, and staging
		// must never panic on hostile input.
		data = []byte(`{"format":"` + UnrecognizedEnvelopeFormat + `","reason":"` + env.Reason + `","payload_encoding":"base64","payload":"` + base64.StdEncoding.EncodeToString(raw) + `"}`)
	}
	return model.Event{
		AppID:      UnrecognizedAppID,
		Type:       UnrecognizedEventType,
		DedupKey:   inboundDeliveryIdentity(headers),
		Data:       data,
		OccurredAt: now,
		ReceivedAt: now,
		Source: model.Source{
			Platform: "webhook",
			Verified: false,
			Headers:  headers,
		},
	}
}

// encodeUnrecognizedPayload picks the lossless representation of one raw body:
// valid JSON stays embedded as-is, UTF-8 text becomes a JSON string, and
// anything else becomes a base64 string of the exact bytes.
func encodeUnrecognizedPayload(raw []byte) (json.RawMessage, string) {
	if len(raw) == 0 {
		encoded, _ := json.Marshal("")
		return encoded, "text"
	}
	if json.Valid(raw) {
		return json.RawMessage(append([]byte(nil), raw...)), "json"
	}
	if utf8.Valid(raw) {
		encoded, _ := json.Marshal(string(raw))
		return encoded, "text"
	}
	encoded, _ := json.Marshal(base64.StdEncoding.EncodeToString(raw))
	return encoded, "base64"
}

// NormalizeUnrecognizedEvent validates and stamps one staged event. The source
// descriptor is gateway metadata: this App never upgrades an unverified inbound
// request to a verified source, whatever the stored payload claims.
func NormalizeUnrecognizedEvent(ev model.Event) (model.Event, error) {
	ev.AppID = UnrecognizedAppID
	if ev.Type == "" {
		ev.Type = UnrecognizedEventType
	}
	if ev.Type != UnrecognizedEventType {
		return ev, fmt.Errorf("unrecognized event type must be %q, got %q", UnrecognizedEventType, ev.Type)
	}
	if len(ev.Data) == 0 {
		return ev, fmt.Errorf("unrecognized data is required")
	}
	var env UnrecognizedEnvelope
	if err := json.Unmarshal(ev.Data, &env); err != nil {
		return ev, fmt.Errorf("unrecognized data must be a JSON object: %w", err)
	}
	if env.Format != UnrecognizedEnvelopeFormat {
		return ev, fmt.Errorf("unrecognized data must follow %s protocol: data.format=%q", UnrecognizedEnvelopeFormat, UnrecognizedEnvelopeFormat)
	}
	switch env.Reason {
	case UnrecognizedReasonNoPluginClaimed, UnrecognizedReasonSchemaInvalid, UnrecognizedReasonSignatureInvalid:
	default:
		return ev, fmt.Errorf("unrecognized data.reason %q is not a known failure reason", env.Reason)
	}
	switch env.PayloadEncoding {
	case "json":
		if len(env.Payload) == 0 || !json.Valid(env.Payload) {
			return ev, fmt.Errorf("unrecognized data.payload must be valid JSON for payload_encoding %q", env.PayloadEncoding)
		}
	case "text", "base64":
		var text string
		if err := json.Unmarshal(env.Payload, &text); err != nil {
			return ev, fmt.Errorf("unrecognized data.payload must be a JSON string for payload_encoding %q: %w", env.PayloadEncoding, err)
		}
		if env.PayloadEncoding == "base64" && text != "" {
			if _, err := base64.StdEncoding.DecodeString(text); err != nil {
				return ev, fmt.Errorf("unrecognized data.payload is not valid base64: %w", err)
			}
		}
	default:
		return ev, fmt.Errorf("unrecognized data.payload_encoding %q must be json, text or base64", env.PayloadEncoding)
	}

	ev.Source.Platform = "webhook"
	ev.Source.Verified = false

	title := "Unrecognized: " + env.Reason
	body := env.Detail
	if body == "" {
		body = "staged " + env.PayloadEncoding + " body (" + env.ContentType + ")"
	}
	ev.Summary = model.Summary{
		Title: TruncateRunes(title, MaxTitleRunes),
		Body:  TruncateRunes(body, MaxBodyRunes),
	}
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = time.Now().UTC()
	}
	if ev.ReceivedAt.IsZero() {
		ev.ReceivedAt = time.Now().UTC()
	}
	return ev, nil
}
