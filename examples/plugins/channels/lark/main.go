// Command lark is the Feishu channel App for AMG. It receives Feishu events over
// the official SDK's long connection - outbound only, no public ingress - turns
// each platform message into exactly one AMG event, opens a per-session thread in
// the owner's direct conversation, and marks received/read human source messages.
//
// Arbitrary replies, reactions and group administration stay outside AMG: an
// agent performs those through lark-cli or the MCP tools. The App owns only its
// automatic receipt reactions and the lark_thread_open tool; it declares no
// downstream behaviors.
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"
	plugin "github.com/arcadia/amg/pkg/plugin"

	lark "github.com/larksuite/oapi-sdk-go/v3"
	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larksdk "github.com/larksuite/oapi-sdk-go/v3/event"
	larkdispatcher "github.com/larksuite/oapi-sdk-go/v3/event/dispatcher"
	larkim "github.com/larksuite/oapi-sdk-go/v3/service/im/v1"
)

const (
	appSecretEnv   = "LARK_APP_SECRET"
	appIDEnv       = "LARK_APP_ID"
	botOpenIDEnv   = "LARK_BOT_OPEN_ID"
	domainEnv      = "LARK_DOMAIN"
	ownerOpenIDEnv = "LARK_OWNER_OPEN_ID"

	defaultDomain = "https://open.feishu.cn"

	// publishBudget keeps one handler inside the platform's three second
	// acknowledgement window. A publish that overruns it is not retried locally:
	// the platform redelivers, and the message id dedup key absorbs the duplicate.
	publishBudget = 2 * time.Second
	// sendBudget bounds platform writes made by the thread tool and status worker.
	sendBudget = 8 * time.Second
)

// config is the whole environment this process reads. app_secret is read exactly
// once, here, and afterwards exists only inside the SDK client: it never enters an
// event, a document, a log line or a JSON-RPC frame.
type config struct {
	appID          string
	appSecret      string
	domain         string
	botOpenID      string
	ownerOpenID    string
	customerGroups []customerGroupSeed
	groupOptInOnly bool
}

func loadConfig() (config, error) {
	cfg := config{
		appID:          os.Getenv(appIDEnv),
		appSecret:      os.Getenv(appSecretEnv),
		domain:         os.Getenv(domainEnv),
		botOpenID:      os.Getenv(botOpenIDEnv),
		ownerOpenID:    os.Getenv(ownerOpenIDEnv),
		groupOptInOnly: os.Getenv(customerGroupOptInOnlyEnv) == "true" || os.Getenv(customerGroupOptInOnlyEnv) == "1",
	}
	seeds, err := loadCustomerGroupSeeds(os.Getenv(customerGroupsEnv))
	if err != nil {
		return config{}, err
	}
	cfg.customerGroups = seeds
	if len(cfg.customerGroups) > 0 {
		cfg.groupOptInOnly = true
	}
	if cfg.domain == "" {
		cfg.domain = defaultDomain
	}
	var missing []string
	if cfg.appID == "" {
		missing = append(missing, fmt.Sprintf("lark/app_id (%s)", appIDEnv))
	}
	if cfg.appSecret == "" {
		missing = append(missing, fmt.Sprintf("lark/app_secret (%s)", appSecretEnv))
	}
	if len(missing) > 0 {
		return config{}, fmt.Errorf("lark channel cannot start: %v absent; store them with `amg vault put lark <name>` and the next start picks them up", missing)
	}
	return cfg, nil
}

// bridge owns this process's transport and the App scope the gateway activated.
// The scope is bound on activation and cleared when it ends, so an ask or an event
// that arrives outside an activation is answered with the truth instead of being
// written into a dead scope.
type bridge struct {
	logger         *channel.Logger
	cfg            config
	app            model.App
	api            *lark.Client
	dispatcher     *larkdispatcher.EventDispatcher
	tokens         *tokenSource
	identity       *botIdentity
	resource       model.AppResource
	groupResources []model.AppResource
	threadMu       sync.RWMutex

	mu                  sync.Mutex
	scope               model.AppContext
	receiptMu           sync.Mutex
	receiptWake         chan struct{}
	groupMu             sync.Mutex
	batchMu             sync.Mutex
	groupThreadMu       sync.Mutex
	outboxMu            sync.Mutex
	escalateMu          sync.Mutex
	announceMu          sync.Mutex
	announceRunMu       sync.Mutex
	announceFanOutDelay time.Duration
}

func main() {
	logger := channel.NewLogger(os.Stderr)
	if err := run(logger); err != nil {
		fmt.Fprintln(os.Stderr, "lark channel:", err)
		os.Exit(1)
	}
}

func run(logger *channel.Logger) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	app, err := loadApp()
	if err != nil {
		return err
	}

	if err := requireDeclaredModes(app); err != nil {
		return err
	}

	b := &bridge{logger: logger, cfg: cfg, app: app}
	b.resource, err = concreteResource(cfg)
	if err != nil {
		return err
	}
	b.groupResources = groupResources(cfg, b.resource)
	// The API client is built before the dispatcher for one reason: the dispatcher
	// constructor below temporarily claims standard output, and nothing else may be
	// constructed in that window.
	b.api = lark.NewClient(cfg.appID, cfg.appSecret,
		// The domain is the one seam a fake platform needs: the SDK's own tests
		// point it at httptest the same way.
		lark.WithOpenBaseUrl(cfg.domain),
		lark.WithLogger(logger),
		lark.WithLogLevel(larkcore.LogLevelInfo),
		lark.WithReqTimeout(sendBudget),
		lark.WithSource("amg-lark-channel"),
	)
	// The credential is fetched explicitly before every send, so a token failure is
	// a provable non-send instead of an ambiguous transport error.
	client := &http.Client{Timeout: sendBudget}
	b.tokens = newTokenSource(client, cfg.domain, cfg.appID, cfg.appSecret)
	b.identity = newBotIdentity(cfg, b.tokens, client, logger)
	b.dispatcher = newEventDispatcher(logger)
	b.dispatcher.OnP2MessageReceiveV1(b.onMessage)
	b.dispatcher.OnP2CardActionTrigger(b.onCardAction)
	b.dispatcher.OnP2ChatMemberBotAddedV1(b.onChatBotAdded)
	b.dispatcher.OnP2ChatMemberBotDeletedV1(b.onChatBotDeleted)
	b.dispatcher.OnP2ChatDisbandedV1(b.onChatDisbanded)
	b.dispatcher.OnP2MessageRecalledV1(b.onMessageRecalled)
	// The app subscription also delivers read receipts and reaction changes (the
	// latter mostly echoes of this plugin's own receipt reaction). They carry no
	// channel event, but an unregistered type makes the SDK log one error line per
	// delivery, which buries real failures; acknowledge them silently.
	b.dispatcher.OnP2MessageReadV1(ignoreLarkEvent[*larkim.P2MessageReadV1])
	b.dispatcher.OnP2MessageReactionCreatedV1(ignoreLarkEvent[*larkim.P2MessageReactionCreatedV1])
	b.dispatcher.OnP2MessageReactionDeletedV1(ignoreLarkEvent[*larkim.P2MessageReactionDeletedV1])

	return plugin.Serve(&plugin.Handlers{
		Apps: []plugin.App{
			{
				ID:                      b.app.ID,
				Name:                    b.app.Name,
				Protected:               b.app.Protected,
				RetainedHistory:         b.app.RetainedHistory,
				Delivery:                b.app.Delivery,
				Capabilities:            b.app.Capabilities,
				Schema:                  b.app.Schema,
				Templates:               b.app.Templates,
				TitleTemplate:           b.app.TitleTemplate,
				BodyTemplate:            b.app.BodyTemplate,
				Resources:               b.allResources(),
				Credentials:             b.app.Credentials,
				Settings:                b.app.Settings,
				ValidateResourceBinding: b.validateResourceBinding,
				PreserveLegacyThreads:   b.preserveLegacyThreads,
				Tools:                   b.tools(),
				OnActivate:              b.activate,
				OnEventRead:             b.eventRead,
				OnSchedule:              b.handleScheduleFire,
				OnManage:                b.handleManage,
				OnSend:                  b.handleSend,
			},
		},
	})
}

// newEventDispatcher builds the SDK's dispatcher with its log already on stderr.
//
// The SDK's constructor installs a standard-output logger and writes one line
// through it before any option can be applied, which would corrupt the JSON-RPC
// channel this process speaks on stdout. Standard output is pointed at standard
// error for exactly that constructor call and restored immediately after; this is
// safe because it runs before the protocol loop and before any other goroutine
// exists. Every later line goes through the injected logger, whose debug level is
// discarded: the transport logs complete message payloads there.
func newEventDispatcher(logger *channel.Logger) *larkdispatcher.EventDispatcher {
	protocolOut := os.Stdout
	os.Stdout = os.Stderr
	dispatcher := larkdispatcher.NewEventDispatcher("", "")
	os.Stdout = protocolOut

	dispatcher.InitConfig(
		larksdk.WithLogger(logger),
		larksdk.WithLogLevel(larkcore.LogLevelInfo),
	)
	return dispatcher
}

// ignoreLarkEvent acknowledges a platform event type that has no channel meaning.
func ignoreLarkEvent[T any](context.Context, T) error { return nil }

// bindScope records the activated App scope.
func (b *bridge) bindScope(app model.AppContext) {
	b.mu.Lock()
	b.scope = app
	b.mu.Unlock()
}

func (b *bridge) unbindScope() {
	b.mu.Lock()
	b.scope = nil
	b.mu.Unlock()
}

// scopeOf returns the activated App scope, or the reason there is none.
func (b *bridge) scopeOf() (model.AppContext, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.scope == nil {
		return nil, fmt.Errorf("lark App has no activated background scope")
	}
	return b.scope, nil
}
