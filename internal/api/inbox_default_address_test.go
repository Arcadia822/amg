package api

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/model"
	"github.com/arcadia/amg/internal/plugin"
)

// TestAmgSendDefaultAddressRoundTrip covers the tool surface of an implicit Inbox
// address: the five parameters route to session.<id>, the reply address comes from
// the registered sender, the reply reaches that address, and the exact business
// payload survives the read back.
func TestAmgSendDefaultAddressRoundTrip(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	reg, err := plugin.New(ctx, plugin.Options{DataDir: dir})
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	svc, err := core.New(ctx, core.Options{DataDir: dir, Catalog: reg, AppAuthorizer: reg, MessageComposer: reg})
	if err != nil {
		t.Fatalf("new core: %v", err)
	}
	t.Cleanup(func() { _ = svc.Close() })

	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_cli_sender", Title: "Sender", Harness: "omp", Workspace: "/tmp/send-tools", OwnerID: "agent_tools_sender"}); err != nil {
		t.Fatalf("register sender: %v", err)
	}
	if _, err := svc.RegisterSession(ctx, model.Subscriber{ID: "sess_cli_receiver", Title: "Receiver", Harness: "omp", Workspace: "/tmp/send-tools-recv", OwnerID: "agent_tools_receiver"}); err != nil {
		t.Fatalf("register receiver: %v", err)
	}
	tools := &Tools{Core: svc, Catalog: reg}

	// The model cannot supply the envelope links the gateway derives.
	for _, rejected := range []string{
		`{"format":"amg.message.v1","target":"session.sess_cli_receiver","content":"hi","reply_to":"session.attacker"}`,
		`{"format":"amg.message.v1","target":"session.sess_cli_receiver","content":"hi","correlation_id":"forged"}`,
	} {
		if _, err := tools.Call(ctx, "sess_cli_sender", "amg_send", json.RawMessage(rejected)); err == nil {
			t.Fatalf("amg_send must reject a model-supplied envelope link: %s", rejected)
		}
	}

	sent, err := tools.Call(ctx, "sess_cli_sender", "amg_send", json.RawMessage(`{"format":"amg.message.v1","target":"session.sess_cli_receiver","title":"Task","content":"please review","data":{"order_id":9007199254740993,"mentions":["sess_cli_receiver"]}}`))
	if err != nil {
		t.Fatalf("amg_send to a default address must succeed: %v", err)
	}
	admission, ok := sent.(map[string]any)
	if !ok {
		t.Fatalf("expected an admission map from a protected App, got %#v", sent)
	}
	if admission["channel"] != "session.sess_cli_receiver" || admission["reply_to"] != "session.sess_cli_sender" {
		t.Fatalf("a default-address send must carry its channel and the sender's reply address, got %+v", admission)
	}
	eventID, _ := admission["id"].(string)
	if eventID == "" {
		t.Fatalf("the admission must name the stored event, got %+v", admission)
	}

	detail, err := tools.Call(ctx, "sess_cli_receiver", "amg_open", json.RawMessage(`{"event_id":"`+eventID+`"}`))
	if err != nil {
		t.Fatalf("the receiver must open the delivered message: %v", err)
	}
	raw, err := json.Marshal(detail)
	if err != nil {
		t.Fatalf("marshal detail: %v", err)
	}
	for _, exact := range []string{`reply_to`, `session.sess_cli_sender`, `9007199254740993`, `mentions`} {
		if !strings.Contains(string(raw), exact) {
			t.Fatalf("the detail must carry %s verbatim, got %s", exact, raw)
		}
	}
	reply, err := tools.Call(ctx, "sess_cli_receiver", "amg_send", json.RawMessage(`{"format":"amg.message.v1","target":"session.sess_cli_sender","content":"reviewed"}`))
	if err != nil {
		t.Fatalf("the receiver must reply to the sender's default address: %v", err)
	}
	replyAdmission, ok := reply.(map[string]any)
	if !ok || replyAdmission["channel"] != "session.sess_cli_sender" {
		t.Fatalf("the reply must be addressed to the sender, got %#v", reply)
	}
	replyID, _ := replyAdmission["id"].(string)
	page, err := tools.Call(ctx, "sess_cli_sender", "amg_app", json.RawMessage(`{"app_id":"inbox"}`))
	if err != nil {
		t.Fatalf("the sender must list its Inbox: %v", err)
	}
	pageRaw, err := json.Marshal(page)
	if err != nil {
		t.Fatalf("marshal page: %v", err)
	}
	if replyID == "" || !strings.Contains(string(pageRaw), replyID) {
		t.Fatalf("the sender must receive the reply %q, got %s", replyID, pageRaw)
	}
}
