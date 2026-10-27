package main

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

// TestParseTarget pins the strict target grammar: one scheme, one id, and the id
// prefix the scheme promises.
func TestParseTarget(t *testing.T) {
	valid := []struct {
		raw    string
		scheme string
		id     string
	}{
		{"chat:oc_abc123", targetSchemeChat, "oc_abc123"},
		{"user:ou_abc123", targetSchemeUser, "ou_abc123"},
		{"thread:om_abc123", targetSchemeThread, "om_abc123"},
		{"  Chat:oc_abc123  ", targetSchemeChat, "oc_abc123"},
	}
	for _, tc := range valid {
		target, err := parseTarget(tc.raw)
		if err != nil {
			t.Errorf("%q: unexpected error %v", tc.raw, err)
			continue
		}
		if target.scheme != tc.scheme || target.id != tc.id {
			t.Errorf("%q: parsed %+v", tc.raw, target)
		}
	}

	invalid := []string{
		"",
		"oc_abc123",
		"channel:oc_abc123",
		"chat:",
		"chat:ou_abc123",   // a user id is not a conversation
		"user:oc_abc123",   // a conversation is not a user
		"thread:oc_abc123", // a thread reply targets a message
		"chat:oc_",         // no id after the prefix
		"chat:oc_abc 123",  // whitespace inside the id
		"chat:OC_ABC123",   // the platform's prefixes are lower case
	}
	for _, raw := range invalid {
		if _, err := parseTarget(raw); err == nil {
			t.Errorf("%q must be refused", raw)
		}
	}
}

// TestQuestionCardCarriesOnlyCorrelationAndOption proves the card value carries no
// secret and no chat identity: a click is attributable through the record this App
// keeps, not through the card.
func TestQuestionCardCarriesOnlyCorrelationAndOption(t *testing.T) {
	card, err := questionCard(model.AskRequest{
		CorrelationID: "cor_abc",
		Question:      "Ship the release?",
		Options:       []model.AskOption{{ID: "yes", Label: "Yes"}, {ID: "no", Label: "No"}},
	})
	if err != nil {
		t.Fatalf("render card: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal([]byte(card), &decoded); err != nil {
		t.Fatalf("the rendered card must be JSON: %v", err)
	}
	buttons := collectButtons(decoded)
	if len(buttons) != 2 {
		t.Fatalf("expected one button per option, got %d", len(buttons))
	}
	for _, button := range buttons {
		value, ok := button["value"].(map[string]any)
		if !ok {
			t.Fatalf("a button without a value cannot report a click: %+v", button)
		}
		if len(value) != 2 {
			t.Fatalf("a button value must carry exactly the correlation and the option, got %+v", value)
		}
		if _, ok := value[cardValueCorrelation]; !ok {
			t.Fatalf("a button must carry the correlation: %+v", value)
		}
		if _, ok := value[cardValueOption]; !ok {
			t.Fatalf("a button must carry the option id: %+v", value)
		}
	}
	if strings.Contains(card, "app_secret") || strings.Contains(card, "tenant_access_token") {
		t.Fatal("a card must never carry a credential")
	}
}

// TestQuestionCardWithoutOptionsTellsTheReaderHowToAnswer proves a free-text
// question still tells the human what to do, because a card with no buttons is
// otherwise a dead end.
func TestQuestionCardWithoutOptionsTellsTheReaderHowToAnswer(t *testing.T) {
	card, err := questionCard(model.AskRequest{CorrelationID: "cor_free", Question: "Any thoughts?"})
	if err != nil {
		t.Fatalf("render card: %v", err)
	}
	if !strings.Contains(card, "线程") {
		t.Fatalf("a card without options must explain that a thread reply answers it: %s", card)
	}
	if buttons := collectButtons(decodeCard(t, card)); len(buttons) != 0 {
		t.Fatalf("a question without options must not render buttons, got %d", len(buttons))
	}
}

// TestQuestionCardRowsAreBounded proves many options are laid out in readable rows
// instead of one unreadable line.
func TestQuestionCardRowsAreBounded(t *testing.T) {
	options := make([]model.AskOption, 0, 9)
	for i := range 9 {
		options = append(options, model.AskOption{ID: string(rune('a' + i)), Label: string(rune('A' + i))})
	}
	card, err := questionCard(model.AskRequest{CorrelationID: "cor_many", Question: "Pick one", Options: options})
	if err != nil {
		t.Fatalf("render card: %v", err)
	}
	decoded := decodeCard(t, card)
	if buttons := collectButtons(decoded); len(buttons) != len(options) {
		t.Fatalf("expected %d buttons, got %d", len(options), len(buttons))
	}
	rows := 0
	for _, element := range decoded["elements"].([]any) {
		if action, ok := element.(map[string]any); ok && action["tag"] == "action" {
			rows++
			if actions := action["actions"].([]any); len(actions) > cardButtonLimit {
				t.Fatalf("a row holds at most %d buttons, got %d", cardButtonLimit, len(actions))
			}
		}
	}
	if rows < 2 {
		t.Fatalf("nine options must span several rows, got %d", rows)
	}
}

// TestValidateQuestionRefusesUnanswerableQuestions pins the local refusals: an empty
// body, too many options, and options that cannot be told apart.
func TestValidateQuestionRefusesUnanswerableQuestions(t *testing.T) {
	base := model.AskRequest{CorrelationID: "cor_1", Question: "ok"}

	empty := base
	empty.Question = "   "
	if err := validateQuestion(empty); err == nil {
		t.Fatal("an empty question must be refused")
	}

	noCorrelation := base
	noCorrelation.CorrelationID = ""
	if err := validateQuestion(noCorrelation); err == nil {
		t.Fatal("a question without a correlation id must be refused")
	}

	tooMany := base
	for i := range askOptionLimit + 1 {
		tooMany.Options = append(tooMany.Options, model.AskOption{ID: string(rune('a' + i)), Label: "x"})
	}
	if err := validateQuestion(tooMany); err == nil {
		t.Fatal("more options than the limit must be refused")
	}

	duplicate := base
	duplicate.Options = []model.AskOption{{ID: "yes", Label: "Yes"}, {ID: "yes", Label: "Yeah"}}
	if err := validateQuestion(duplicate); err == nil {
		t.Fatal("duplicate option ids must be refused")
	}

	emptyLabel := base
	emptyLabel.Options = []model.AskOption{{ID: "yes", Label: "  "}}
	if err := validateQuestion(emptyLabel); err == nil {
		t.Fatal("an option without a label must be refused")
	}

	if err := validateQuestion(base); err != nil {
		t.Fatalf("a valid question must pass: %v", err)
	}
}

func decodeCard(t *testing.T, card string) map[string]any {
	t.Helper()
	var decoded map[string]any
	if err := json.Unmarshal([]byte(card), &decoded); err != nil {
		t.Fatalf("decode card: %v", err)
	}
	return decoded
}

func collectButtons(node map[string]any) []map[string]any {
	raw, ok := node["elements"].([]any)
	if !ok {
		return nil
	}
	var out []map[string]any
	for _, element := range raw {
		action, ok := element.(map[string]any)
		if !ok || action["tag"] != "action" {
			continue
		}
		actions, ok := action["actions"].([]any)
		if !ok {
			continue
		}
		for _, entry := range actions {
			if button, ok := entry.(map[string]any); ok {
				out = append(out, button)
			}
		}
	}
	return out
}
