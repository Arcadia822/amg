package plugin

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/arcadia/amg/pkg/model"
)

func TestLegacyThreadPreservationCrossesSDKWithoutOwnerAttribution(t *testing.T) {
	calls := 0
	tc := newTestConn(t, &Handlers{Apps: []App{{ID: "lark", PreserveLegacyThreads: func(_ context.Context, id string) (any, error) {
		calls++
		if id != "concrete-feishu" {
			return nil, model.ErrForbidden
		}
		return model.LegacyThreadIsolation{Version: 1, Threads: map[string]model.LegacyThreadDenial{"old-lane": {LaneID: "old-lane", SessionID: "ended-worker", Channel: "thread.old"}}}, nil
	}}}})
	tc.send(t, `{"jsonrpc":"2.0","id":1,"method":"resource.legacy-isolation","params":{"app_id":"lark","resource_id":"concrete-feishu"}}`)
	reply := tc.read(t)
	var result model.LegacyThreadIsolation
	if reply.Error != nil || json.Unmarshal(reply.Result, &result) != nil || result.Threads["old-lane"].SessionID != "ended-worker" {
		t.Fatalf("preservation result lost: %+v", reply)
	}
	tc.send(t, `{"jsonrpc":"2.0","id":2,"method":"resource.legacy-isolation","params":{"app_id":"lark","resource_id":"foreign-feishu"}}`)
	if reply := tc.read(t); reply.Error == nil {
		t.Fatal("provider refusal was swallowed")
	}
	tc.send(t, `{"jsonrpc":"2.0","id":3,"method":"resource.legacy-isolation","params":{"app_id":"foreign-app","resource_id":"concrete-feishu"}}`)
	if reply := tc.read(t); reply.Error == nil {
		t.Fatal("foreign App reached preservation handler")
	}
	if calls != 2 {
		t.Fatalf("wrong provider dispatch count: %d", calls)
	}
}
