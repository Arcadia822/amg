package channel

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

func laneFixture(id, session string) Lane {
	return Lane{
		ID:              id,
		SessionID:       session,
		ChatID:          "oc_direct",
		RootMessageID:   "om_root_" + id,
		ThreadMessageID: "om_card_" + id,
		ThreadID:        "omt_" + id,
		Channel:         LaneChannel("omt_" + id),
		Status:          LaneStatusOpen,
		Rendered:        LaneStateUnknown,
	}
}

// TestLaneChannelNamesOneThread pins the channel shape: every event of a lane
// carries exactly the thread it belongs to, and a lane without a thread has no
// channel at all instead of a name that would match an unrelated thread.
func TestLaneChannelNamesOneThread(t *testing.T) {
	if got := LaneChannel("omt_abc"); got != "thread.omt_abc" {
		t.Fatalf("a lane channel must name its thread, got %q", got)
	}
	if got := LaneChannel("   "); got != "" {
		t.Fatalf("a lane without a thread has no channel, got %q", got)
	}
}

// TestLaneBookKeepsOneOpenLanePerSession proves a session's reply address is
// unique: the second open lane for one session is refused instead of leaving two
// threads that both claim the same session.
func TestLaneBookKeepsOneOpenLanePerSession(t *testing.T) {
	ctx := context.Background()
	book := NewLaneBook(newMemStore())

	first := laneFixture("lane_1", "sess_a")
	if err := book.Create(ctx, first); err != nil {
		t.Fatalf("create the first lane: %v", err)
	}
	if err := book.Create(ctx, laneFixture("lane_2", "sess_a")); !errors.Is(err, ErrLaneOpen) {
		t.Fatalf("a second open lane for one session must be refused, got %v", err)
	}
	if err := book.Create(ctx, laneFixture("lane_3", "sess_b")); err != nil {
		t.Fatalf("another session may open its own lane: %v", err)
	}

	open, err := book.Open(ctx)
	if err != nil {
		t.Fatalf("read open lanes: %v", err)
	}
	if len(open) != 2 || open[0].ID != "lane_1" || open[1].ID != "lane_3" {
		t.Fatalf("open lanes must be the two created ones, oldest first, got %+v", open)
	}
	got, ok, err := book.OpenFor(ctx, "sess_b")
	if err != nil || !ok {
		t.Fatalf("read lane of sess_b: %v %v", ok, err)
	}
	if got.ID != "lane_3" {
		t.Fatalf("OpenFor must return that session's lane, got %+v", got)
	}
}

// TestLaneBookClosesALaneWhenItsSessionEnds proves the rendered state and the
// lane status move together: an ended session closes the lane in the same write
// that records the card, so the thread stops routing without a second record.
func TestLaneBookClosesALaneWhenItsSessionEnds(t *testing.T) {
	ctx := context.Background()
	book := NewLaneBook(newMemStore())
	if err := book.Create(ctx, laneFixture("lane_1", "sess_a")); err != nil {
		t.Fatalf("create lane: %v", err)
	}

	changed, err := book.MarkRendered(ctx, "lane_1", LaneStateOnline)
	if err != nil || !changed {
		t.Fatalf("first render must be recorded: %v %v", changed, err)
	}
	changed, err = book.MarkRendered(ctx, "lane_1", LaneStateOnline)
	if err != nil || changed {
		t.Fatalf("an unchanged state must not be rewritten: %v %v", changed, err)
	}

	changed, err = book.MarkRendered(ctx, "lane_1", LaneStateEnded)
	if err != nil || !changed {
		t.Fatalf("an ended session must repaint the card: %v %v", changed, err)
	}
	if _, ok, err := book.OpenFor(ctx, "sess_a"); err != nil || ok {
		t.Fatalf("an ended session's lane must be closed, got %v %v", ok, err)
	}
	if changed, err := book.MarkRendered(ctx, "lane_1", LaneStateOffline); err != nil || changed {
		t.Fatalf("a closed lane is never repainted, got %v %v", changed, err)
	}
}

// TestLaneBookTrimsClosedLanesBeforeRefusing proves the document stays bounded
// without ever dropping a lane that still routes replies: the oldest closed record
// makes room, and only a document whose records are all open refuses a new lane.
func TestLaneBookTrimsClosedLanesBeforeRefusing(t *testing.T) {
	ctx := context.Background()
	book := NewLaneBook(newMemStore())

	// Fill the document with closed records; the oldest must be the one trimmed.
	for i := range LaneMax {
		lane := laneFixture(fmt.Sprintf("lane_%03d", i), fmt.Sprintf("sess_%03d", i))
		if err := book.Create(ctx, lane); err != nil {
			t.Fatalf("create lane %d: %v", i, err)
		}
		if err := book.Close(ctx, lane.ID); err != nil {
			t.Fatalf("close lane %d: %v", i, err)
		}
	}
	if err := book.CheckRoom(ctx); err != nil {
		t.Fatalf("a full document of closed lanes may still take one more: %v", err)
	}
	if err := book.Create(ctx, laneFixture("lane_new", "sess_new")); err != nil {
		t.Fatalf("create a lane over a closed record: %v", err)
	}
	loaded, err := book.Open(ctx)
	if err != nil {
		t.Fatalf("read open lanes: %v", err)
	}
	if len(loaded) != 1 || loaded[0].ID != "lane_new" {
		t.Fatalf("only the new lane is open, got %+v", loaded)
	}

	// A document whose records are all open has nothing to trim, so a new lane is
	// refused at the front door instead of silently displacing a routable lane.
	full := NewLaneBook(newMemStore())
	for i := range LaneMax {
		if err := full.Create(ctx, laneFixture(fmt.Sprintf("open_%03d", i), fmt.Sprintf("live_%03d", i))); err != nil {
			t.Fatalf("create open lane %d: %v", i, err)
		}
	}
	if err := full.CheckRoom(ctx); !errors.Is(err, ErrLaneFull) {
		t.Fatalf("a document of open lanes must report that it is full, got %v", err)
	}
	if err := full.Create(ctx, laneFixture("open_new", "live_new")); !errors.Is(err, ErrLaneFull) {
		t.Fatalf("creating over a document of open lanes must be refused, got %v", err)
	}
}

// TestLaneStateFollowsTheSessionFact pins the mapping a card renders: an ended
// session is ended even while its endpoint column is stale, an online endpoint is
// online, an active session without a stream is offline, and no fact at all is
// unknown rather than a guess.
func TestLaneStateFollowsTheSessionFact(t *testing.T) {
	seen := time.Now().UTC()
	cases := []struct {
		name string
		fact *model.SessionFact
		want string
	}{
		{name: "no fact", fact: nil, want: LaneStateUnknown},
		{name: "online", fact: &model.SessionFact{SessionID: "s", Status: "active", EndpointOnline: true}, want: LaneStateOnline},
		{name: "offline", fact: &model.SessionFact{SessionID: "s", Status: "active", EndpointSeenAt: &seen}, want: LaneStateOffline},
		{name: "ended", fact: &model.SessionFact{SessionID: "s", Status: "ended", EndpointOnline: true}, want: LaneStateEnded},
	}
	for _, tc := range cases {
		if got := LaneState(tc.fact); got != tc.want {
			t.Fatalf("%s: expected %q, got %q", tc.name, tc.want, got)
		}
	}
}

// TestLaneBookRefusesAnUnknownRenderedState keeps a card from being recorded with
// a state this App cannot render: the stored value is what suppresses a repaint.
func TestLaneBookRefusesAnUnknownRenderedState(t *testing.T) {
	ctx := context.Background()
	book := NewLaneBook(newMemStore())
	lane := laneFixture("lane_1", "sess_a")
	lane.Rendered = "green"
	if err := book.Create(ctx, lane); err == nil {
		t.Fatal("a lane with an unrenderable state must be refused")
	}
	if err := book.Create(ctx, laneFixture("lane_2", "sess_a")); err != nil {
		t.Fatalf("create lane: %v", err)
	}
	if _, err := book.MarkRendered(ctx, "lane_2", "green"); err == nil {
		t.Fatal("an unrenderable state must be refused instead of stored")
	}
}
