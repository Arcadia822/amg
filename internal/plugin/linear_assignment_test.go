package plugin

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
)

// TestLinearAssignmentTemplateRequiresAnAssignment pins the Linear assignment rule:
// the normalized event type is decided by the payload's updatedFrom (the platform's
// own statement of which fields changed), so a title-only edit can never satisfy an
// assignment subscription.
func TestLinearAssignmentTemplateRequiresAnAssignment(t *testing.T) {
	reg, err := New(context.Background(), Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })

	conditions, err := reg.ExpandTemplate("linear", "issue_assigned", map[string]json.RawMessage{
		"data.data.team.key": json.RawMessage(`"FAC"`),
	})
	if err != nil {
		t.Fatalf("expand issue_assigned: %v", err)
	}

	normalize := func(t *testing.T, payload string) model.Event {
		t.Helper()
		event, err := NormalizeLinear(model.Event{Type: "Issue.update", Data: json.RawMessage(payload)})
		if err != nil {
			t.Fatalf("normalize linear event: %v", err)
		}
		return event
	}

	assigned := normalize(t, `{"action":"update","type":"Issue","updatedFrom":{"assigneeId":null},"data":{"id":"issue-1","identifier":"FAC-1","title":"Do it","state":{"name":"Todo","type":"unstarted"},"assignee":{"name":"ada"},"team":{"key":"FAC"}}}`)
	if assigned.Type != "Issue.assigned" {
		t.Fatalf("an assignee change must normalize to Issue.assigned, got %q", assigned.Type)
	}
	matched, err := core.MatchesConditions(assigned, conditions)
	if err != nil || !matched {
		t.Fatalf("a real assignment must match the template (matched=%v err=%v)", matched, err)
	}

	renamed := normalize(t, `{"action":"update","type":"Issue","updatedFrom":{"title":"Old title"},"data":{"id":"issue-1","identifier":"FAC-1","title":"Do it","state":{"name":"Todo","type":"unstarted"},"assignee":{"name":"ada"},"team":{"key":"FAC"}}}`)
	if renamed.Type != "Issue.update" {
		t.Fatalf("a title-only update must stay Issue.update, got %q", renamed.Type)
	}
	matched, err = core.MatchesConditions(renamed, conditions)
	if err != nil || matched {
		t.Fatalf("a title-only update must not match the assignment template (matched=%v err=%v)", matched, err)
	}
}
