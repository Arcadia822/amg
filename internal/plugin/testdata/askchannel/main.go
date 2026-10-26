// Command askchannel is the local owned channel App behind the FAC-42 ask
// acceptance tests and smoke run. It is an ordinary pkg/plugin SDK plugin: the
// SDK speaks the stdio JSON-RPC protocol and routes the gateway's ask frame to
// this App's Ask handler, while the fake platform transport lives on disk in a
// control directory named by ASKCHANNEL_DIR so a test can observe every received
// question and release the human answer at an exact moment.
//
// The target of a question selects the fake platform behavior:
//
//	answer         receipt now, publish the answer once go_<n> appears
//	silent         receipt now, never answer
//	refuse         definitive refusal (dispatched=false)
//	refuse-sent    refusal that reports the question possibly dispatched
//	die            exit without answering, after recording the question
//	no-id          receipt without a platform message id
//	answer-wrong   like answer, but the answer carries a foreign correlation id
//
// n is the 1-based sequence of the question in the control directory.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
	plugin "github.com/arcadia/amg/pkg/plugin"
)

const (
	appID      = "askchannel"
	answerType = "askchannel.answer"
)

// channelSchema is the App's event schema. The ask capability compile step adds
// correlation_id as a declared envelope field on top of it.
const channelSchema = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "AskChannelEvent",
  "type": "object",
  "properties": {
    "type": {"type": "string", "enum": ["askchannel.answer"]},
    "correlation_id": {"type": "string"},
    "data": {
      "type": "object",
      "properties": {
        "answer": {"type": "string"},
        "sequence": {"type": "integer"},
        "foreign": {"type": "boolean"}
      }
    }
  }
}`

var controlDir string

func main() {
	dir := strings.TrimSpace(os.Getenv("ASKCHANNEL_DIR"))
	if dir == "" {
		fmt.Fprintln(os.Stderr, "askchannel: ASKCHANNEL_DIR is not set")
		os.Exit(2)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "askchannel: %v\n", err)
		os.Exit(2)
	}
	controlDir = dir
	handlers := plugin.Handlers{
		Apps: []plugin.App{{
			ID:     appID,
			Name:   "Ask Channel",
			Schema: json.RawMessage(channelSchema),
			Delivery: model.AppDelivery{
				Modes:       []string{model.SubscriptionModeInSession},
				DefaultMode: model.SubscriptionModeInSession,
			},
			Ask: &model.AppAsk{AnswerType: answerType},
		}},
		Ask: deliverQuestion,
	}
	if err := plugin.Serve(&handlers); err != nil {
		fmt.Fprintf(os.Stderr, "askchannel: %v\n", err)
		os.Exit(1)
	}
}

// deliverQuestion is the channel's fake platform send. The question is recorded
// before any behavior decision, so a process that dies right after still proves
// the question reached the channel.
func deliverQuestion(_ context.Context, app model.AppContext, caller string, req model.AskRequest) (model.AskReceipt, error) {
	n := nextSequence()
	mode := req.Target
	if idx := strings.Index(mode, "|"); idx >= 0 {
		mode = mode[:idx]
	}
	record := map[string]any{
		"sequence":    n,
		"mode":        mode,
		"received_at": time.Now().UTC(),
		"ask": map[string]any{
			"app_id":  appID,
			"caller":  caller,
			"request": req,
		},
	}
	if err := writeControl(fmt.Sprintf("asked_%d.json", n), record); err != nil {
		return model.AskReceipt{}, fmt.Errorf("record the question: %w", err)
	}

	switch mode {
	case "die":
		os.Exit(1)
	case "refuse":
		return model.AskReceipt{}, &model.AskError{
			Code:    "refused",
			Message: "platform refused the question",
		}
	case "refuse-sent":
		// The failure may still have reached the platform, so a late human
		// answer is possible and stays releasable here as well.
		go publishOnSignal(app, req.CorrelationID, n, false)
		return model.AskReceipt{}, &model.AskError{
			Code:       "platform_lost",
			Message:    "platform connection lost after handing over the question",
			Dispatched: true,
		}
	case "no-id":
		return model.AskReceipt{}, nil
	case "answer":
		go publishOnSignal(app, req.CorrelationID, n, false)
		return receipt(n), nil
	case "answer-wrong":
		go publishOnSignal(app, "cor_foreign_"+fmt.Sprint(n), n, true)
		return receipt(n), nil
	case "silent":
		return receipt(n), nil
	case "hang":
		// The platform never answers the send. The gateway's own send timeout
		// decides the outcome, and that outcome must never be re-sent.
		select {}
	default:
		return model.AskReceipt{}, &model.AskError{
			Code:    "invalid_target",
			Message: fmt.Sprintf("unknown target mode %q", mode),
		}
	}
	return model.AskReceipt{}, nil
}

func receipt(n int) model.AskReceipt {
	return model.AskReceipt{
		MessageID: fmt.Sprintf("pm_%d", n),
		SentAt:    time.Now().UTC(),
	}
}

// publishOnSignal releases the human's answer when the test writes go_<n>. The
// answer travels as an ordinary event of this App on its activated background
// scope, carrying the correlation id Core minted for the question.
func publishOnSignal(app model.AppContext, correlationID string, n int, foreign bool) {
	if !awaitControl(fmt.Sprintf("go_%d", n)) {
		return
	}
	payload, _ := json.Marshal(map[string]any{"answer": "yes", "sequence": n, "foreign": foreign})
	accepted, err := app.Publish(context.Background(), model.Event{
		AppID:         appID,
		Type:          answerType,
		CorrelationID: correlationID,
		OccurredAt:    time.Now().UTC(),
		Data:          json.RawMessage(payload),
	})
	if err != nil {
		_ = writeControl(fmt.Sprintf("answer_%d_error.json", n), map[string]any{"error": err.Error()})
		return
	}
	_ = writeControl(fmt.Sprintf("answer_%d.json", n), map[string]any{
		"correlation_id": correlationID,
		"event":          accepted,
	})
}

// nextSequence numbers each received question from the recorded asked files, so
// a restarted process continues where the previous one stopped.
func nextSequence() int {
	matches, _ := filepath.Glob(filepath.Join(controlDir, "asked_*.json"))
	return len(matches) + 1
}

func writeControl(name string, value any) error {
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(controlDir, name), raw, 0o644)
}

// awaitControl waits until the test writes one control file.
func awaitControl(name string) bool {
	path := filepath.Join(controlDir, name)
	for {
		if _, err := os.Stat(path); err == nil {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
}
