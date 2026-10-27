package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
)

// botInfoPath is the platform's own "who is this App's bot" endpoint. The SDK this
// module pins wraps bot/v4 search but not this one, so the request is written here
// the same way the tenant credential request is: one documented endpoint, one
// bounded read, no credential in the URL.
const botInfoPath = "/open-apis/bot/v3/info"

const (
	// identityResolveBudget bounds one identity lookup. Activation and a message
	// handler both spend it, so an unreachable platform delays a connection start by
	// at most this much and never consumes a handler's acknowledgement window.
	identityResolveBudget = 5 * time.Second
	// identityRetryInterval keeps an unresolved identity from turning every group
	// message into another platform lookup. The lookup is retried once this has
	// passed, so a platform recovered from an outage is picked up without a restart.
	identityRetryInterval = 30 * time.Second
)

// botIdentity names the bot this process runs as.
//
// The platform's message event marks a mentioned bot by kind ("bot") and by open id,
// and never says "this is you": a group holding a second bot would otherwise look
// like an address to this App, and a wrong launch is worse than a missed one. The
// identity therefore comes from evidence the platform itself supplies - either the
// open id an operator declared for this App, or the open id the platform returns for
// this App's own tenant credential. It is never inferred from the mere presence of a
// bot mention.
type botIdentity struct {
	declared string
	domain   string
	tokens   *tokenSource
	client   *http.Client
	logger   *channel.Logger

	mu          sync.Mutex
	openID      string
	lastErr     error
	lastAttempt time.Time
}

func newBotIdentity(cfg config, tokens *tokenSource, client *http.Client, logger *channel.Logger) *botIdentity {
	return &botIdentity{
		declared: strings.TrimSpace(cfg.botOpenID),
		domain:   cfg.domain,
		tokens:   tokens,
		client:   client,
		logger:   logger,
	}
}

// resolve returns this App's bot open id. A declared id is authoritative and costs no
// request; otherwise the platform is asked once and the answer is cached. A failure
// is returned to the caller so it can decide what an unresolved identity means for
// the message at hand - it is never replaced by a guess.
func (b *botIdentity) resolve(ctx context.Context) (string, error) {
	if b.declared != "" {
		return b.declared, nil
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.openID != "" {
		return b.openID, nil
	}
	if b.lastErr != nil && time.Since(b.lastAttempt) < identityRetryInterval {
		return "", b.lastErr
	}
	b.lastAttempt = time.Now()

	token, err := b.tokens.get(ctx)
	if err != nil {
		b.lastErr = err
		return "", err
	}
	openID, err := b.fetch(ctx, token)
	if err != nil {
		b.lastErr = err
		return "", err
	}
	b.openID = openID
	b.lastErr = nil
	return openID, nil
}

// fetch reads one bot identity answer. Only the open id is decoded: a future
// addition to the body can never be mistaken for identity.
func (b *botIdentity) fetch(ctx context.Context, token string) (string, error) {
	url := strings.TrimRight(b.domain, "/") + botInfoPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", fmt.Errorf("build bot identity request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := b.client.Do(req)
	if err != nil {
		return "", fmt.Errorf("bot identity endpoint unreachable: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	var payload struct {
		Code int    `json:"code"`
		Msg  string `json:"msg"`
		Bot  struct {
			OpenID string `json:"open_id"`
		} `json:"bot"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&payload); err != nil {
		return "", fmt.Errorf("bot identity endpoint answered status %d with an unreadable body", resp.StatusCode)
	}
	if resp.StatusCode >= 300 || payload.Code != 0 {
		return "", fmt.Errorf("bot identity endpoint refused the App (status %d, code %d: %s)",
			resp.StatusCode, payload.Code, strings.TrimSpace(payload.Msg))
	}
	openID := strings.TrimSpace(payload.Bot.OpenID)
	if openID == "" {
		return "", fmt.Errorf("bot identity endpoint returned no open id")
	}
	return openID, nil
}
