package plugin

import (
	"errors"
	"fmt"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

// TestScheduleAbsentSurvivesTheWire pins the typed cancellation sentinel in both
// directions, so an external App branches on model.ErrScheduleAbsent exactly like
// an in-process caller, instead of parsing a message.
func TestScheduleAbsentSurvivesTheWire(t *testing.T) {
	cancelErr := fmt.Errorf("%w: schedule sched_missing", model.ErrScheduleAbsent)

	werr := WireErrorFrom(cancelErr)
	if werr == nil || werr.Code != CodeScheduleAbsent {
		t.Fatalf("expected code %d for an absent schedule, got %+v", CodeScheduleAbsent, werr)
	}
	if data, ok := werr.Data.(map[string]any); !ok || data["kind"] != KindScheduleAbsent {
		t.Fatalf("expected kind %q, got %+v", KindScheduleAbsent, werr.Data)
	}
	if err := ErrFromWire(werr); !errors.Is(err, model.ErrScheduleAbsent) {
		t.Fatalf("expected the sentinel to survive the round trip, got %v", err)
	}

	// An unrelated failure must not read as an absent schedule.
	if err := ErrFromWire(WireErrorFrom(errors.New("boom"))); errors.Is(err, model.ErrScheduleAbsent) {
		t.Fatalf("an unrelated failure reported an absent schedule: %v", err)
	}
}
