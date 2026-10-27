package main

import (
	"context"
	"net/http"
	"testing"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/examples/plugins/channels/internal/fakelark"

	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

// TestMentionsBotMatchesTheOpenIDOnly pins the identity rule: a mentioned bot is
// this App only when its open id is the bot's own. The platform's "mentioned_type:
// bot" says that some bot was addressed, never that this App was.
func TestMentionsBotMatchesTheOpenIDOnly(t *testing.T) {
	mentions := func(pairs ...string) []*larkim.MentionEvent {
		out := make([]*larkim.MentionEvent, 0, len(pairs))
		for i := 0; i+1 < len(pairs); i += 2 {
			out = append(out, botMention(pairs[i], pairs[i+1]))
		}
		return out
	}

	cases := []struct {
		name     string
		mentions []*larkim.MentionEvent
		want     bool
	}{
		{"this bot", mentions("ou_bot", "AMG"), true},
		{"another bot", mentions("ou_other_bot", "Other"), false},
		{"another bot beside this one", mentions("ou_other_bot", "Other", "ou_bot", "AMG"), true},
		{"no mentions", nil, false},
		{"empty bot id", mentions("", "Any"), false},
	}
	for _, tc := range cases {
		if got := mentionsBot(tc.mentions, "ou_bot"); got != tc.want {
			t.Fatalf("%s: mentionsBot = %v, want %v", tc.name, got, tc.want)
		}
	}
	if mentionsBot(mentions("ou_bot", "AMG"), "") {
		t.Fatal("an unresolved bot id must never match a mention")
	}
}

// TestGroupMentionOfAnotherBotStaysSilent proves the whole normalization path: a
// group message that addresses a different bot is not an address to this App, so it
// stays an ordinary received message instead of waking a session.
func TestGroupMentionOfAnotherBotStaysSilent(t *testing.T) {
	app := newFakeApp()
	b := newBridge(t, app)

	err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
		MessageId:   new("om_200"),
		ChatId:      new("oc_group"),
		ChatType:    new("group"),
		MessageType: new("text"),
		Content:     textContent("@_user_1 hello"),
		Mentions:    []*larkim.MentionEvent{botMention("ou_other_bot", "Other")},
	}))
	if err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if got := app.last().Type; got != channel.TypeMessageReceived {
		t.Fatalf("a mention of another bot must stay %q, got %q", channel.TypeMessageReceived, got)
	}
	if app.dataOf(t).MentionsBot {
		t.Fatal("a mention of another bot must not report mentions_bot")
	}
}

// platformIdentityBridge builds a bridge whose identity comes from the fake platform
// instead of a declared value, so the lookup path is the real one.
func platformIdentityBridge(t *testing.T, fake *fakelark.Server) (*bridge, *fakeApp) {
	t.Helper()
	app := newFakeApp()
	logger := channel.NewLogger(&testWriter{t: t})
	cfg := config{appID: "cli_test", appSecret: "secret", domain: fake.URL()}
	client := &http.Client{}
	tokens := newTokenSource(client, cfg.domain, cfg.appID, cfg.appSecret)
	b := &bridge{
		logger:   logger,
		cfg:      cfg,
		app:      mustLoadApp(t),
		tokens:   tokens,
		identity: newBotIdentity(cfg, tokens, client, logger),
	}
	b.bindScope(app)
	t.Cleanup(b.unbindScope)
	return b, app
}

// TestUndeclaredIdentityResolvesFromThePlatform proves the fallback evidence: with no
// declared bot id, the plugin asks the platform which bot this App is, caches the
// answer, and attributes a mention of that bot correctly.
func TestUndeclaredIdentityResolvesFromThePlatform(t *testing.T) {
	fake := fakelark.New(t)
	b, app := platformIdentityBridge(t, fake)

	push := func(messageID string, mentioned string) {
		t.Helper()
		err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
			MessageId:   new(messageID),
			ChatId:      new("oc_group"),
			ChatType:    new("group"),
			MessageType: new("text"),
			Content:     textContent("hi"),
			Mentions:    []*larkim.MentionEvent{botMention(mentioned, "AMG")},
		}))
		if err != nil {
			t.Fatalf("onMessage: %v", err)
		}
	}

	push("om_300", fake.BotOpenID())
	if got := app.last().Type; got != channel.TypeMessageMention {
		t.Fatalf("a mention of the resolved bot must be %q, got %q", channel.TypeMessageMention, got)
	}
	push("om_301", "ou_other_bot")
	if got := app.last().Type; got != channel.TypeMessageReceived {
		t.Fatalf("a mention of another bot must stay %q, got %q", channel.TypeMessageReceived, got)
	}
	if calls := fake.BotInfoCalls(); calls != 1 {
		t.Fatalf("the resolved identity must be cached, got %d platform lookups", calls)
	}
}

// TestUnresolvedIdentityFailsClosed proves the failure rule: when the platform cannot
// name this App's bot, a group mention is not treated as an address - and the failed
// lookup is not repeated for every message.
func TestUnresolvedIdentityFailsClosed(t *testing.T) {
	fake := fakelark.New(t)
	fake.SetBotOpenID("")
	b, app := platformIdentityBridge(t, fake)

	for _, messageID := range []string{"om_400", "om_401"} {
		err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
			MessageId:   new(messageID),
			ChatId:      new("oc_group"),
			ChatType:    new("group"),
			MessageType: new("text"),
			Content:     textContent("hi"),
			Mentions:    []*larkim.MentionEvent{botMention("ou_bot", "AMG")},
		}))
		if err != nil {
			t.Fatalf("onMessage %s: %v", messageID, err)
		}
		if got := app.last().Type; got != channel.TypeMessageReceived {
			t.Fatalf("an unresolved identity must not attribute a mention, got %q", got)
		}
	}
	if calls := fake.BotInfoCalls(); calls != 1 {
		t.Fatalf("a failed lookup must be retried on an interval, not per message; got %d calls", calls)
	}
}

// TestDeclaredIdentitySkipsThePlatform proves the declared setting is authoritative:
// the plugin never asks the platform which bot it is when an operator declared it.
func TestDeclaredIdentitySkipsThePlatform(t *testing.T) {
	fake := fakelark.New(t)
	fake.SetBotOpenID("ou_someone_else")
	b, app := platformIdentityBridge(t, fake)
	b.cfg.botOpenID = "ou_bot"
	b.identity = newBotIdentity(b.cfg, b.tokens, &http.Client{}, b.logger)

	err := b.onMessage(context.Background(), messageEnvelope(userSender("ou_alice"), larkim.EventMessage{
		MessageId:   new("om_500"),
		ChatId:      new("oc_group"),
		ChatType:    new("group"),
		MessageType: new("text"),
		Content:     textContent("hi"),
		Mentions:    []*larkim.MentionEvent{botMention("ou_bot", "AMG")},
	}))
	if err != nil {
		t.Fatalf("onMessage: %v", err)
	}
	if got := app.last().Type; got != channel.TypeMessageMention {
		t.Fatalf("a declared identity must attribute its own mention, got %q", got)
	}
	if calls := fake.BotInfoCalls(); calls != 0 {
		t.Fatalf("a declared identity must not ask the platform, got %d lookups", calls)
	}
}
