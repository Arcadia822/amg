package channel

import (
	"errors"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

// TestJudgeDeliveryTable pins the Dispatched decision for every row of the
// contract table. A refusal lets Core clean up; an unknown never lets Core resend.
func TestJudgeDeliveryTable(t *testing.T) {
	cases := []struct {
		name  string
		facts SendFacts
		want  Outcome
	}{
		{"invalid target", SendFacts{ValidationRefused: true}, OutcomeRefused},
		{"no credential", SendFacts{CredentialUnavailable: true}, OutcomeRefused},
		{"dial failure", SendFacts{TransportFailed: true}, OutcomeRefused},
		{"business refusal", SendFacts{StatusCode: 200, RequestWritten: true, HasBusinessCode: true, BusinessCode: 230002}, OutcomeRefused},
		{"4xx without a code", SendFacts{StatusCode: 404, RequestWritten: true}, OutcomeRefused},
		{"5xx", SendFacts{StatusCode: 500, RequestWritten: true}, OutcomeUnknown},
		{"5xx with a code", SendFacts{StatusCode: 503, RequestWritten: true, HasBusinessCode: true, BusinessCode: 1}, OutcomeUnknown},
		{"timeout after the request was written", SendFacts{RequestWritten: true, TransportFailed: true}, OutcomeUnknown},
		{"unreadable answer", SendFacts{StatusCode: 200, RequestWritten: true, Unreadable: true}, OutcomeUnknown},
		{"no status and nothing written", SendFacts{}, OutcomeRefused},
		{"successful send", SendFacts{StatusCode: 200, RequestWritten: true}, OutcomeSent},
	}
	for _, tc := range cases {
		if got := Judge(tc.facts); got != tc.want {
			t.Errorf("%s: Judge(%+v) = %v, want %v", tc.name, tc.facts, got, tc.want)
		}
	}
}

// TestRefusalAndUnknownDispatched proves the two AskError shapes carry the flag Core
// branches on: only a refusal may be cleaned up after.
func TestRefusalAndUnknownDispatched(t *testing.T) {
	refusal := Refusal("invalid_target", "nope")
	if refusal.Dispatched {
		t.Fatalf("a refusal must not report a possible delivery: %+v", refusal)
	}
	unknown := Unknown("send_failed", "lost")
	if !unknown.Dispatched {
		t.Fatalf("an unknown outcome must report a possible delivery: %+v", unknown)
	}
	var askErr *model.AskError
	if !errors.As(error(MissingReceipt()), &askErr) || !askErr.Dispatched {
		t.Fatalf("a missing receipt must be an unknown AskError, got %v", MissingReceipt())
	}
}

// TestMatchOption pins how a thread reply selects an option: by id or label, after
// trimming and case-folding, and never when the reply is ambiguous.
func TestMatchOption(t *testing.T) {
	options := []model.AskOption{{ID: "yes", Label: "Yes, ship it"}, {ID: "no", Label: "No"}}

	if option, ok := MatchOption(options, " YES "); !ok || option.ID != "yes" {
		t.Fatalf("case-insensitive id match failed: %+v %v", option, ok)
	}
	if option, ok := MatchOption(options, "yes, ship it"); !ok || option.ID != "yes" {
		t.Fatalf("label match failed: %+v %v", option, ok)
	}
	if _, ok := MatchOption(options, "maybe"); ok {
		t.Fatal("an option that was never declared must not match")
	}
	if _, ok := MatchOption(options, "   "); ok {
		t.Fatal("an empty reply must not match an option")
	}
	if _, ok := MatchOption(nil, "free text"); !ok {
		t.Fatal("a question without options accepts any non-empty reply")
	}
	if _, ok := MatchOption(nil, ""); ok {
		t.Fatal("a question without options still needs a non-empty reply")
	}
}
