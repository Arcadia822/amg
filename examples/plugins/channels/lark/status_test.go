package main

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"
	"github.com/arcadia/amg/pkg/model"
)

// seedLane records one open lane so the watcher has something to reconcile.
func seedLane(t *testing.T, app *fakeApp, session, rendered string) channel.Lane {
	t.Helper()
	lane := channel.Lane{
		ID:              "lane_watch",
		SessionID:       session,
		ChatID:          "oc_direct",
		RootMessageID:   "om_root",
		ThreadMessageID: "om_card",
		ThreadID:        "omt_thread",
		Channel:         channel.LaneChannel("omt_thread"),
		Status:          channel.LaneStatusOpen,
		Rendered:        rendered,
	}
	if err := channel.NewLaneBook(app.Store()).Create(context.Background(), lane); err != nil {
		t.Fatalf("seed lane: %v", err)
	}
	return lane
}

func readLane(t *testing.T, app *fakeApp, session string) (channel.Lane, bool) {
	t.Helper()
	lane, ok, err := channel.NewLaneBook(app.Store()).OpenFor(context.Background(), session)
	if err != nil {
		t.Fatalf("read lane: %v", err)
	}
	return lane, ok
}

// cardText decodes one patched card into its header colour and body text.
func cardText(t *testing.T, content string) (string, string) {
	t.Helper()
	var card struct {
		Header struct {
			Template string `json:"template"`
		} `json:"header"`
		Elements []struct {
			Text struct {
				Content string `json:"content"`
			} `json:"text"`
		} `json:"elements"`
	}
	if err := json.Unmarshal([]byte(content), &card); err != nil {
		t.Fatalf("decode the patched card: %v", err)
	}
	body := ""
	for _, element := range card.Elements {
		body += element.Text.Content
	}
	return card.Header.Template, body
}

// TestRefreshLanesPatchesOnlyAChangedState proves the watcher repaints the card
// when the session's reachability moved and stays quiet when it did not: the stored
// rendered state is what suppresses the second patch.
func TestRefreshLanesPatchesOnlyAChangedState(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	lane := seedLane(t, app, "sess_worker", channel.LaneStateOffline)
	app.setFact(model.SessionFact{SessionID: "sess_worker", Status: "active", EndpointOnline: true})

	b.refreshLanes(context.Background(), app)
	patches := platform.Patches()
	if len(patches) != 1 {
		t.Fatalf("a moved state must repaint the card once, got %d patches", len(patches))
	}
	if patches[0].MessageID != lane.ThreadMessageID {
		t.Fatalf("the watcher must patch the lane's status card, got %q", patches[0].MessageID)
	}
	template, body := cardText(t, patches[0].Content)
	if template != laneStateTemplate[channel.LaneStateOnline] || !strings.Contains(body, laneStateText[channel.LaneStateOnline]) {
		t.Fatalf("the patch must render the online state, got %q / %q", template, body)
	}
	if got, ok := readLane(t, app, "sess_worker"); !ok || got.Rendered != channel.LaneStateOnline {
		t.Fatalf("the record must say what the card now shows, got %+v (%v)", got, ok)
	}

	// Same fact, same card: nothing is written.
	b.refreshLanes(context.Background(), app)
	if len(platform.Patches()) != 1 {
		t.Fatalf("an unchanged state must not be repainted, got %d patches", len(platform.Patches()))
	}

	// An ended session repaints the card once and closes the lane, so the next pass
	// has nothing left to read.
	app.setFact(model.SessionFact{SessionID: "sess_worker", Status: "ended"})
	b.refreshLanes(context.Background(), app)
	patches = platform.Patches()
	if len(patches) != 2 {
		t.Fatalf("the ended state must repaint the card, got %d patches", len(patches))
	}
	if _, body := cardText(t, patches[1].Content); !strings.Contains(body, laneStateText[channel.LaneStateEnded]) {
		t.Fatalf("the card must say the session ended, got %q", body)
	}
	if _, ok := readLane(t, app, "sess_worker"); ok {
		t.Fatal("an ended session's lane must be closed")
	}
	b.refreshLanes(context.Background(), app)
	if len(platform.Patches()) != 2 {
		t.Fatalf("a closed lane is never patched again, got %d patches", len(platform.Patches()))
	}
}

// TestRefreshLanesRetriesAFailedPatch proves the recorded state follows the card,
// not the attempt: a refused patch leaves the old state in place so the next pass
// tries again instead of leaving a stale card behind a "rendered" lie.
func TestRefreshLanesRetriesAFailedPatch(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	seedLane(t, app, "sess_worker", channel.LaneStateOnline)
	app.setFact(model.SessionFact{SessionID: "sess_worker", Status: "active"})

	platform.SetSendMode(fakelark.SendBusinessRefusal)
	b.refreshLanes(context.Background(), app)
	if got, ok := readLane(t, app, "sess_worker"); !ok || got.Rendered != channel.LaneStateOnline {
		t.Fatalf("a refused patch must keep the old rendered state, got %+v (%v)", got, ok)
	}

	platform.SetSendMode(fakelark.SendOK)
	b.refreshLanes(context.Background(), app)
	if got, ok := readLane(t, app, "sess_worker"); !ok || got.Rendered != channel.LaneStateOffline {
		t.Fatalf("the retried patch must be recorded once it succeeded, got %+v (%v)", got, ok)
	}
	if len(platform.Patches()) != 2 {
		t.Fatalf("the failed patch is retried exactly once, got %d patches", len(platform.Patches()))
	}
}

// TestRefreshLanesRendersUnknownWhenFactsAreUnreadable proves an unreadable fact is
// rendered as unknown: the card never keeps claiming a reachability the App can no
// longer read.
func TestRefreshLanesRendersUnknownWhenFactsAreUnreadable(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	seedLane(t, app, "sess_worker", channel.LaneStateOnline)
	app.setFactsErr(errors.New("session facts unavailable"))

	b.refreshLanes(context.Background(), app)
	patches := platform.Patches()
	if len(patches) != 1 {
		t.Fatalf("an unreadable fact must repaint the card once, got %d patches", len(patches))
	}
	if _, body := cardText(t, patches[0].Content); !strings.Contains(body, laneStateText[channel.LaneStateUnknown]) {
		t.Fatalf("the card must say the state is unknown, got %q", body)
	}
	if got, ok := readLane(t, app, "sess_worker"); !ok || got.Rendered != channel.LaneStateUnknown {
		t.Fatalf("the record must say unknown, got %+v (%v)", got, ok)
	}
}

// TestRefreshLanesSkipsASessionCoreDoesNotKnow pins the mapping: a lane whose
// session has no fact at all is unknown, never offline, so the wording cannot claim
// the session is merely disconnected.
func TestRefreshLanesSkipsASessionCoreDoesNotKnow(t *testing.T) {
	platform := fakelark.New(t)
	app := newFakeApp()
	b := newThreadBridge(t, platform, app)
	seedLane(t, app, "sess_unknown", channel.LaneStateOffline)

	b.refreshLanes(context.Background(), app)
	patches := platform.Patches()
	if len(patches) != 1 {
		t.Fatalf("a lane without a fact must be repainted as unknown, got %d patches", len(patches))
	}
	if template, _ := cardText(t, patches[0].Content); template != laneStateTemplate[channel.LaneStateUnknown] {
		t.Fatalf("expected the unknown colour, got %q", template)
	}
}
