package plugin

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/arcadia/amg/internal/model"
)

// inboxAddressCaller is the registration fact a live session presents.
func inboxAddressCaller(sessionID, ownerID string, ruleChannels ...string) model.AppAccessCaller {
	return model.AppAccessCaller{
		Registered:   true,
		SessionID:    sessionID,
		OwnerID:      ownerID,
		RuleChannels: ruleChannels,
	}
}

func inboxIDFilter(t *testing.T, id string) model.Condition {
	t.Helper()
	value, err := json.Marshal(id)
	if err != nil {
		t.Fatalf("marshal filter value: %v", err)
	}
	return model.Condition{Path: "data.inbox_id", Op: "eq", Value: value}
}

func sameChannelSet(t *testing.T, label string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: channels = %v, want %v", label, got, want)
	}
	remaining := make(map[string]int, len(want))
	for _, channel := range want {
		remaining[channel]++
	}
	for _, channel := range got {
		if remaining[channel] == 0 {
			t.Fatalf("%s: channels = %v, want %v", label, got, want)
		}
		remaining[channel]--
	}
}

// createNamedInbox creates one named Inbox through the public tool and returns
// its record and subscriber token.
func createNamedInbox(t *testing.T, reg *Registry) (model.AppResource, string) {
	t.Helper()
	caller := model.CallerRef{SessionID: "sess_creator"}
	ctx := model.WithAccessContext(context.Background(), model.AccessContext{SessionID: caller.SessionID})
	raw, err := reg.CallAppTool(ctx, model.AppToolCall{
		Name:  "amg_inbox_create",
		App:   InboxAppID,
		Scope: fixtureToolCall{appID: InboxAppID, caller: caller},
	}, json.RawMessage(`{"name":"Address Probe"}`))
	if err != nil {
		t.Fatalf("amg_inbox_create: %v", err)
	}
	result, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("amg_inbox_create result = %T, want map", raw)
	}
	resource, ok := result["inbox"].(model.AppResource)
	if !ok || resource.ID == "" {
		t.Fatalf("amg_inbox_create did not return an inbox: %v", result)
	}
	token, _ := result["token"].(string)
	if token == "" {
		t.Fatal("amg_inbox_create did not return a token")
	}
	return resource, token
}

func TestDefaultAddressResolveTargetApp(t *testing.T) {
	reg := newRegistry(t)
	named, _ := createNamedInbox(t, reg)

	cases := []struct {
		name   string
		target string
		want   string
	}{
		{name: "session address", target: "session.s1", want: InboxAppID},
		{name: "agent address", target: "agent.a1", want: InboxAppID},
		{name: "bare session id", target: "s1", want: "agent_message"},
		{name: "channel target", target: "channel:ops", want: "agent_message"},
		{name: "named inbox id", target: named.ID, want: InboxAppID},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := reg.ResolveTargetApp(tc.target); got != tc.want {
				t.Fatalf("ResolveTargetApp(%q) = %q, want %q", tc.target, got, tc.want)
			}
		})
	}
}

func TestDefaultAddressSubscribeAuthorization(t *testing.T) {
	reg := newRegistry(t)
	ctx := context.Background()

	caller := inboxAddressCaller("s1", "own1")
	unregistered := model.AppAccessCaller{SessionID: "s1"}

	cases := []struct {
		name      string
		channel   string
		filters   []model.Condition
		caller    model.AppAccessCaller
		wantChans []string
		wantErr   error
	}{
		{
			name:      "own session address",
			channel:   "session.s1",
			caller:    caller,
			wantChans: []string{"session.s1"},
		},
		{
			name:      "own agent address",
			channel:   "agent.own1",
			caller:    caller,
			wantChans: []string{"agent.own1"},
		},
		{
			name:    "another session address",
			channel: "session.s2",
			caller:  caller,
			wantErr: model.ErrForbidden,
		},
		{
			name:    "another owner address",
			channel: "agent.own2",
			caller:  caller,
			wantErr: model.ErrForbidden,
		},
		{
			name:    "unregistered caller",
			channel: "session.s1",
			caller:  unregistered,
			wantErr: model.ErrForbidden,
		},
		{
			name:      "matching inbox_id filter",
			filters:   []model.Condition{inboxIDFilter(t, "session.s1")},
			caller:    caller,
			wantChans: []string{"session.s1"},
		},
		{
			name:    "mismatching inbox_id filter",
			filters: []model.Condition{inboxIDFilter(t, "session.s2")},
			caller:  caller,
			wantErr: model.ErrForbidden,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scope, err := reg.AuthorizeApp(ctx, model.AppAccessRequest{
				App:       InboxAppID,
				Operation: "subscribe",
				Channel:   tc.channel,
				Filters:   tc.filters,
				Caller:    tc.caller,
			})
			if tc.wantErr != nil {
				if err == nil {
					t.Fatalf("AuthorizeApp succeeded with channels %v, want error %v", scope.Channels, tc.wantErr)
				}
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("AuthorizeApp error = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("AuthorizeApp: %v", err)
			}
			if scope.App != InboxAppID {
				t.Errorf("scope app = %q, want %q", scope.App, InboxAppID)
			}
			if !scope.Retained {
				t.Error("scope is not retained")
			}
			sameChannelSet(t, "subscribe", scope.Channels, tc.wantChans)
		})
	}
}

func TestDefaultAddressReadAuthorization(t *testing.T) {
	reg := newRegistry(t)
	named, namedToken := createNamedInbox(t, reg)

	ownBoth := inboxAddressCaller("s1", "own1", "session.s1", "agent.own1")
	noRules := inboxAddressCaller("s1", "own1")

	cases := []struct {
		name    string
		channel string
		caller  model.AppAccessCaller
		// sameOwnerChannel is the owner-relation fact Core resolves for one
		// addressed read; the App never resolves it itself.
		sameOwnerChannel bool
		token            string
		wantChans        []string
		wantRelation     model.SameOwnerSessions
		wantErr          error
	}{
		{
			name:         "rule covered addresses",
			caller:       ownBoth,
			wantChans:    []string{"session.s1", "agent.own1"},
			wantRelation: model.SameOwnerSessions{Owner: "own1", Caller: "s1"},
		},
		{
			name:         "registered caller without own rules keeps the owner relation",
			caller:       noRules,
			wantRelation: model.SameOwnerSessions{Owner: "own1", Caller: "s1"},
		},
		{
			name:    "unregistered caller without token",
			caller:  model.AppAccessCaller{},
			wantErr: model.ErrUnauthorized,
		},
		{
			name:         "valid named token keeps its channel",
			caller:       noRules,
			token:        namedToken,
			wantChans:    []string{named.Channel},
			wantRelation: model.SameOwnerSessions{Owner: "own1", Caller: "s1"},
		},
		{
			name:    "invalid token with default addresses",
			caller:  ownBoth,
			token:   "not-a-real-token",
			wantErr: model.ErrForbidden,
		},
		{
			name:      "targeted own address",
			channel:   "session.s1",
			caller:    ownBoth,
			wantChans: []string{"session.s1"},
		},
		{
			name:             "targeted same-owner address by owner fact",
			channel:          "session.s2",
			caller:           noRules,
			sameOwnerChannel: true,
			wantChans:        []string{"session.s2"},
		},
		{
			name:    "targeted unrelated address",
			channel: "session.other",
			caller:  ownBoth,
			wantErr: model.ErrUnauthorized,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.token != "" {
				ctx = model.WithAccessContext(ctx, model.AccessContext{Token: tc.token})
			}
			scope, err := reg.AuthorizeApp(ctx, model.AppAccessRequest{
				App:                     InboxAppID,
				Operation:               "read",
				Channel:                 tc.channel,
				SameOwnerSessionChannel: tc.sameOwnerChannel,
				Caller:                  tc.caller,
			})
			if tc.wantErr != nil {
				if err == nil {
					t.Fatalf("AuthorizeApp succeeded with channels %v, want error %v", scope.Channels, tc.wantErr)
				}
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("AuthorizeApp error = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("AuthorizeApp: %v", err)
			}
			if !scope.Retained {
				t.Error("scope is not retained")
			}
			sameChannelSet(t, "read", scope.Channels, tc.wantChans)
			if scope.SameOwnerSessions != tc.wantRelation {
				t.Fatalf("read: same-owner relation = %+v, want %+v", scope.SameOwnerSessions, tc.wantRelation)
			}
		})
	}
}

func TestDefaultAddressPublishAuthorization(t *testing.T) {
	reg := newRegistry(t)
	named, _ := createNamedInbox(t, reg)
	ctx := context.Background()

	cases := []struct {
		name      string
		channel   string
		wantChans []string
		wantErr   error
	}{
		{
			name:      "session address without token",
			channel:   "session.s1",
			wantChans: []string{"session.s1"},
		},
		{
			name:      "agent address without token",
			channel:   "agent.own1",
			wantChans: []string{"agent.own1"},
		},
		{
			name:      "named channel stays deliverable",
			channel:   named.Channel,
			wantChans: []string{named.Channel},
		},
		{
			name:    "unknown channel refused",
			channel: "inb_missing",
			wantErr: model.ErrForbidden,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scope, err := reg.AuthorizeApp(ctx, model.AppAccessRequest{
				App:       InboxAppID,
				Operation: "publish",
				Channel:   tc.channel,
			})
			if tc.wantErr != nil {
				if err == nil {
					t.Fatalf("AuthorizeApp succeeded with channels %v, want error %v", scope.Channels, tc.wantErr)
				}
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("AuthorizeApp error = %v, want %v", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("AuthorizeApp: %v", err)
			}
			sameChannelSet(t, "publish", scope.Channels, tc.wantChans)
		})
	}
}

// TestDefaultAddressComposeInboxMessage asserts the event a default-address send
// produces and that payload integers keep their exact bytes.
func TestDefaultAddressComposeInboxMessage(t *testing.T) {
	store, err := newInboxStore(t.TempDir())
	if err != nil {
		t.Fatalf("newInboxStore: %v", err)
	}

	const big = "9007199254740993"
	ev, err := ComposeInboxMessage(store, "session.sender", model.SendRequest{
		Target:  "session.s1",
		Title:   "Address probe",
		Content: "hello recipient",
		Data:    json.RawMessage(`{"big":` + big + `}`),
	})
	if err != nil {
		t.Fatalf("ComposeInboxMessage: %v", err)
	}

	if ev.AppID != InboxAppID {
		t.Errorf("AppID = %q, want %q", ev.AppID, InboxAppID)
	}
	if ev.Type != InboxEventType {
		t.Errorf("Type = %q, want %q", ev.Type, InboxEventType)
	}
	if ev.Channel != "session.s1" {
		t.Errorf("Channel = %q, want %q", ev.Channel, "session.s1")
	}

	var env struct {
		InboxID string `json:"inbox_id"`
		From    string `json:"from"`
		Message struct {
			Title   string          `json:"title"`
			Content string          `json:"content"`
			Data    json.RawMessage `json:"data"`
		} `json:"message"`
	}
	if err := json.Unmarshal(ev.Data, &env); err != nil {
		t.Fatalf("unmarshal event data: %v", err)
	}
	if env.InboxID != "session.s1" {
		t.Errorf("data.inbox_id = %q, want %q", env.InboxID, "session.s1")
	}
	if env.From != "session.sender" {
		t.Errorf("data.from = %q, want %q", env.From, "session.sender")
	}
	if env.Message.Title != "Address probe" || env.Message.Content != "hello recipient" {
		t.Errorf("message = %+v, want the sent title and content", env.Message)
	}
	if !strings.Contains(string(env.Message.Data), big) {
		t.Errorf("message data = %s, want it to preserve %s", env.Message.Data, big)
	}
	if strings.Contains(string(env.Message.Data), "9007199254740992") {
		t.Errorf("message data = %s, want the integer rounded away from %s", env.Message.Data, big)
	}
}

func TestDefaultAddressNormalizeInboxEvent(t *testing.T) {
	store, err := newInboxStore(t.TempDir())
	if err != nil {
		t.Fatalf("newInboxStore: %v", err)
	}

	baseData := func(dedupKey string) json.RawMessage {
		keyField := ""
		if dedupKey != "" {
			keyField = `,"dedup_key":"` + dedupKey + `"`
		}
		return json.RawMessage(`{"format":"amg.message.v1","inbox_id":"agent.a1","message":{"content":"payload","data":{"k":1}}` + keyField + `}`)
	}

	cases := []struct {
		name    string
		channel string
		dataKey string
		wantKey string
		title   string
		wantErr bool
	}{
		{
			name:    "address becomes the channel",
			channel: "",
			dataKey: "abc",
			wantKey: "agent.a1:abc",
			title:   "agent.a1",
		},
		{
			name:    "already prefixed key is kept",
			channel: "",
			dataKey: "agent.a1:abc",
			wantKey: "agent.a1:abc",
			title:   "agent.a1",
		},
		{
			name:    "explicit matching channel",
			channel: "agent.a1",
			dataKey: "def",
			wantKey: "agent.a1:def",
			title:   "agent.a1",
		},
		{
			name:    "mismatching channel rejected",
			channel: "session.s1",
			dataKey: "ghi",
			wantErr: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ev, err := NormalizeInboxEvent(store, model.Event{
				Type:    InboxEventType,
				Channel: tc.channel,
				Data:    baseData(tc.dataKey),
			})
			if tc.wantErr {
				if err == nil {
					t.Fatalf("NormalizeInboxEvent succeeded with channel %q, want error", ev.Channel)
				}
				return
			}
			if err != nil {
				t.Fatalf("NormalizeInboxEvent: %v", err)
			}
			if ev.AppID != InboxAppID {
				t.Errorf("AppID = %q, want %q", ev.AppID, InboxAppID)
			}
			if ev.Channel != "agent.a1" {
				t.Errorf("Channel = %q, want %q", ev.Channel, "agent.a1")
			}
			if ev.DedupKey != tc.wantKey {
				t.Errorf("DedupKey = %q, want %q", ev.DedupKey, tc.wantKey)
			}
			if ev.Summary.Title != tc.title {
				t.Errorf("Summary.Title = %q, want %q", ev.Summary.Title, tc.title)
			}
		})
	}
}
