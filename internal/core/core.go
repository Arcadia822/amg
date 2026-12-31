package core

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	_ "modernc.org/sqlite"

	"github.com/arcadia/amg/internal/storage"
	"github.com/arcadia/amg/pkg/model"
	"github.com/nats-io/nats-server/v2/server"
	nats "github.com/nats-io/nats.go"
)

// Core-owned typed errors. Plugins must never import this package: a plugin
// reports outcomes through the shared model/catalog contract, so no sentinel here
// is part of the plugin ABI.
var (
	ErrNotFound     = errors.New("not found")
	ErrAlreadyEnded = errors.New("session already ended")
	ErrInvalid      = errors.New("invalid argument")
	ErrDuplicate    = errors.New("duplicate event")
	// ErrSessionNotFound reports an unknown session; ErrAgentNotFound an unknown Agent identity.
	ErrSessionNotFound = errors.New("session not found")
	ErrAgentNotFound   = errors.New("agent not found")
	ErrClosed          = errors.New("core service closed")
	// ErrAdmissionRejected marks an event the gateway refused before storing it:
	// a failed App validation (type, field or payload content) or a refused
	// publication. A transport that stages rejected inbound requests classifies
	// on this sentinel instead of parsing error text, so the /webhook admission
	// path records a refusal through one admission-result vocabulary.
	ErrAdmissionRejected = errors.New("admission rejected")
	ErrUnauthorized      = model.ErrUnauthorized
	ErrForbidden         = model.ErrForbidden
	ErrHistoryGap        = model.ErrHistoryGap
	// ErrScheduleLimit reports an owner's active schedule quota as reached.
	ErrScheduleLimit = errors.New("schedule limit reached")
	// ErrScheduleConflict reports one operation id resubmitted with a different
	// request: the original registration stands, and the caller must not treat
	// its changed payload as registered.
	ErrScheduleConflict = errors.New("schedule operation conflict")
	// ErrConflict reports an ownership or liveness conflict (such as trying to
	// claim an agent name held by a session whose heartbeat is still active).
	ErrConflict = model.ErrConflict
	// ErrAmbiguous reports a readable lookup key or name that matched more than
	// one candidate. Inspect AmbiguousError.Candidates or pass an exact ID.
	ErrAmbiguous = model.ErrAmbiguous
)

// AmbiguousError carries the query, resource kind, and matching candidate IDs
// when a readable identifier resolves to multiple resources.
type AmbiguousError = model.AmbiguousError

// AgentTakeoverStaleHeartbeat is the quiet period required to take over an agent
// name from an active non-agy session.
const AgentTakeoverStaleHeartbeat = 2 * time.Minute

// Behavior execution result states (coordinator-owned vocabulary).
const (
	BehaviorAccepted  = "accepted"
	BehaviorSucceeded = "succeeded"
	BehaviorFailed    = "failed"
)

// BehaviorResult is the coordinator-owned shared type (internal/model). It
// records the outcome of one enabled downstream behavior for one event and one
// subscriber: every selected behavior is dispatched and recorded independently,
// a failure of one never blocks the others, and nothing is retried automatically.
type BehaviorResult = model.BehaviorResult

type Options struct {
	DataDir    string
	Retention  time.Duration
	Catalog    model.Catalog
	GatewayURL string
	// AppAuthorizer decides App-level access. It is optional: without it an App
	// that its own catalog record declares protected is closed, and every other
	// App stays public.
	AppAuthorizer model.AppAuthorizer
	// MessageComposer composes a message an App owns. A send that names an App
	// without a composer is rejected rather than re-interpreted locally.
	MessageComposer model.AppMessageComposer
	Runtimes        model.RuntimeDirectory
	// Vault owns this gateway's credentials and sensitive settings. A caller that
	// composes the plugin registry first (it needs the vault to resolve a plugin
	// process environment) opens it once and passes the same value here; Core opens
	// its own below DataDir when this is nil.
	Vault model.VaultAccess
	// DocumentEngine replaces the default App document engine. It must already be
	// open; ownership passes to New, so a failed New closes it too. A nil engine
	// opens the file snapshot engine under <DataDir>/appstate.
	DocumentEngine storage.Engine
	// ScheduleMaxPerOwner caps one owner's active schedules. Zero uses
	// DefaultScheduleMaxPerOwner.
	ScheduleMaxPerOwner int
	// ScheduleMinInterval floors both the lead time of a one-shot schedule and
	// the gap of a recurring one. Zero uses DefaultScheduleMinInterval.
	ScheduleMinInterval time.Duration
	// AgentTakeoverTTL overrides AgentTakeoverStaleHeartbeat when positive.
	AgentTakeoverTTL time.Duration
}

type Service struct {
	// mu guards Service lifecycle fields (closed, cancel) and is taken briefly by
	// every database-using method. It is never held across behavior execution.
	mu sync.Mutex
	// pipelineMu serializes the publish -> checkpoint -> index pipeline (Ingest
	// and recovery) so the persistent checkpoint always advances in strict
	// stream order and never jumps over an unindexed sequence.
	pipelineMu     sync.Mutex
	resourceGateMu sync.Mutex
	resourceGates  map[resourceGateKey]*sync.RWMutex
	opts           Options
	db             *sql.DB
	ns             *server.Server
	nc             *nats.Conn
	js             nats.JetStreamContext
	catalog        model.Catalog
	apps           model.AppAuthorizer
	composer       model.AppMessageComposer
	runtimes       model.RuntimeDirectory
	engine         storage.Engine
	vault          model.VaultAccess
	retention      time.Duration
	dataDir        string
	closed         bool
	waitersMu      sync.Mutex
	waiters        map[string][]chan notificationWake
	// now is the clock the bot channel claim state machine judges attempt
	// leases and provider deduplication windows by. Production always uses the
	// wall clock; a test moves it instead of sleeping through a lease.
	now func() time.Time
	// gatewayURL is what a creation request tells a Runtime to register its created
	// session back to.
	gatewayURL  string
	stopCleanup chan struct{}
	ctx         context.Context
	cancel      context.CancelFunc
	deliveryWG  sync.WaitGroup
	// dispatchMu guards the serialized dispatch queue. Every admission registers its
	// own turn, in stream order, while it still holds pipelineMu; a single worker
	// drains that queue, so a later event can never overtake an earlier one, and a
	// publication made from inside a behavior queues after the events already queued
	// instead of running immediately. dispatchWG holds a credit per registered turn,
	// and Close drains the pipeline before waiting on it.
	dispatchMu   sync.Mutex
	dispatchQ    []*dispatchTurn
	dispatchWake chan struct{}
	dispatchStop chan struct{}
	dispatchWG   sync.WaitGroup
	// scheduler state: the due-fire loop, the per-owner callback registry, and
	// the start time a recovered fire is compared against for its late marker.
	stopScheduler       chan struct{}
	schedulerWG         sync.WaitGroup
	schedulerStartedAt  time.Time
	scheduleHandlers    map[string]ScheduleHandler
	scheduleHandlerGens map[string]string
	scheduleMaxPerOwner int
	scheduleMinInterval time.Duration
	// factsMu guards the per-App session fact subscriptions. Each App owns one
	// bounded channel that Core alone creates and closes; Core never executes
	// App code, so a stalled subscriber can neither delay a registration, an
	// end, nor Close.
	factsMu        sync.Mutex
	factSubs       map[string]*factSubscription
	factSubsClosed bool
	// endpointsMu guards the per-session notification endpoints. A session owns
	// at most one: a new attach replaces the previous generation and closes it,
	// so a stale handler can never keep receiving after its replacement.
	endpointsMu     sync.Mutex
	endpoints       map[string]*sessionEndpoint
	endpointsClosed bool
	agentTakeoverTTL time.Duration
}

// endpointNotificationBuffer bounds one endpoint stream's in-flight frames. The
// endpoint is a live signal, not a queue: a frame that finds no room here is
// dropped and stays durable as its own notification row.
const endpointNotificationBuffer = 8

// sessionEndpoint is one attached notification-stream generation. Core creates
// and closes it; the HTTP handler only reads. The notification channel is never
// closed, so a push racing a close selects on done instead of sending into a
// closed channel, and close is idempotent because replacement, detach, end and
// shutdown may all reach the same generation.
type sessionEndpoint struct {
	frames     chan model.EndpointFrame
	done       chan struct{}
	once       sync.Once
	generation string
	// reserved counts buffer capacity promised to one in-flight admission. It is
	// guarded by Service.endpointsMu, together with the map itself.
	reserved int
}

func newSessionEndpoint(generation string) *sessionEndpoint {
	return &sessionEndpoint{
		frames:     make(chan model.EndpointFrame, endpointNotificationBuffer),
		done:       make(chan struct{}),
		generation: generation,
	}
}

// close ends this generation exactly once. The handler observes it through the
// done channel and releases the stream.
func (e *sessionEndpoint) close() {
	e.once.Do(func() { close(e.done) })
}

// EndpointStream is the read side of one attached session notification stream.
// Core owns both channels: a handler only reads them and hands the value back to
// DetachEndpoint, which removes exactly that generation and nothing else.
type EndpointStream struct {
	SessionID  string
	Generation string
	Frames     <-chan model.EndpointFrame
	Done       <-chan struct{}
	endpoint   *sessionEndpoint
}

// generateID builds a prefixed identifier. It is the one place an identifier is
// minted, so every stored row id is recognizable by prefix.
func generateID(prefix string) string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(b))
}

func getCheckpoint(ctx context.Context, db *sql.DB) (uint64, error) {
	var cp uint64
	err := db.QueryRowContext(ctx, `
		SELECT COALESCE(last_processed_seq, 0)
		FROM stream_checkpoints
		WHERE stream_name = 'AMG_EVENTS'
	`).Scan(&cp)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	return cp, nil
}

func advanceCheckpoint(ctx context.Context, tx *sql.Tx, seq uint64) error {
	_, err := tx.ExecContext(ctx, `
		INSERT INTO stream_checkpoints (stream_name, last_processed_seq, updated_at)
		VALUES ('AMG_EVENTS', ?, ?)
		ON CONFLICT(stream_name) DO UPDATE SET
			last_processed_seq = excluded.last_processed_seq,
			updated_at = excluded.updated_at
	`, seq, time.Now().UTC())
	return err
}

func New(ctx context.Context, opts Options) (*Service, error) {
	// Ownership of a caller-supplied engine transfers with Options: a failed
	// New must close it, so the cleanup is registered before the first fallible
	// startup step — not after the data directory exists.
	stateEngine := opts.DocumentEngine
	engineOwned := false
	if stateEngine != nil {
		defer func() {
			if !engineOwned {
				_ = stateEngine.Close()
			}
		}()
	}

	vault := opts.Vault
	// A caller-supplied vault transfers with Options the same way the engine does: a
	// failed New closes it exactly once, so a capability is never left usable by an
	// unpublished Service.
	vaultOwned := false
	defer func() {
		if vaultOwned {
			return
		}
		if closer, ok := vault.(interface{ Close() error }); ok {
			_ = closer.Close()
		}
	}()
	dataDir := opts.DataDir
	if dataDir == "" {
		dataDir = ".amg/data"
	}

	retention := opts.Retention
	if retention <= 0 {
		retention = 30 * 24 * time.Hour
	}

	// The App document engine is opened before this process creates anything:
	// its exclusive lock on the engine directory is what refuses a second Core
	// on the same data dir, and the engine must decide how far its durable
	// directory chain reaches on the directory tree as it exists now — before
	// Core's own creation of the data dir could narrow that range. The data dir
	// is also the boundary for the engine's directory flushes.
	if stateEngine == nil {
		opened, err := storage.OpenFileEngine(filepath.Join(dataDir, "appstate"), dataDir)
		if err != nil {
			return nil, fmt.Errorf("failed to open app state engine: %w", err)
		}
		stateEngine = opened
		defer func() {
			if !engineOwned {
				_ = stateEngine.Close()
			}
		}()
	}
	// A default engine created the data dir as part of its durable chain; an
	// injected engine manages its own storage, so Core keeps creating the
	// working tree for the database and broker it owns.
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create data dir: %w", err)
	}

	// The vault is opened here, before anything can ask Core for a secret, and it is
	// refused rather than repaired later: a data directory whose master key cannot be
	// trusted yields a sealed vault that fails every secret operation loudly, while the
	// rest of the gateway still starts. Minting a replacement key would silently orphan
	// every stored credential, so it is never done over existing vault data.
	if vault == nil {
		opened, err := OpenVault(dataDir)
		if err != nil {
			return nil, err
		}
		vault = opened
	}
	dbPath := filepath.Join(dataDir, "amg.db")
	dsn := fmt.Sprintf("%s?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(1)", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to open sqlite db: %w", err)
	}
	db.SetMaxOpenConns(1)

	if err := initSchema(db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed to initialize sqlite schema: %w", err)
	}

	storeDir := filepath.Join(dataDir, "jetstream")
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed to create jetstream store dir: %w", err)
	}

	sOpts := &server.Options{
		ServerName: fmt.Sprintf("amg-embedded-%d", time.Now().UnixNano()),
		DontListen: true,
		JetStream:  true,
		StoreDir:   storeDir,
		NoSigs:     true,
	}

	ns, err := server.NewServer(sOpts)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed to create nats server: %w", err)
	}

	go ns.Start()
	if !ns.ReadyForConnections(5 * time.Second) {
		ns.Shutdown()
		_ = db.Close()
		return nil, errors.New("nats server failed to be ready for connections")
	}

	nc, err := nats.Connect("", nats.InProcessServer(ns))
	if err != nil {
		ns.Shutdown()
		_ = db.Close()
		return nil, fmt.Errorf("failed to connect to embedded nats: %w", err)
	}

	js, err := nc.JetStream()
	if err != nil {
		nc.Close()
		ns.Shutdown()
		_ = db.Close()
		return nil, fmt.Errorf("failed to acquire jetstream context: %w", err)
	}

	dupWindow := 10 * time.Minute
	if retention < dupWindow {
		dupWindow = retention
	}

	streamCfg := &nats.StreamConfig{
		Name:       "AMG_EVENTS",
		Subjects:   []string{"amg.events.>"},
		Storage:    nats.FileStorage,
		MaxAge:     retention,
		Duplicates: dupWindow,
	}
	if _, err := js.AddStream(streamCfg); err != nil {
		if _, updateErr := js.UpdateStream(streamCfg); updateErr != nil {
			nc.Close()
			ns.Shutdown()
			_ = db.Close()
			return nil, fmt.Errorf("failed to create/update jetstream stream: %w", err)
		}
	}

	scheduleMaxPerOwner := opts.ScheduleMaxPerOwner
	if scheduleMaxPerOwner <= 0 {
		scheduleMaxPerOwner = DefaultScheduleMaxPerOwner
	}
	scheduleMinInterval := opts.ScheduleMinInterval
	if scheduleMinInterval <= 0 {
		scheduleMinInterval = DefaultScheduleMinInterval
	}
	agentTakeoverTTL := opts.AgentTakeoverTTL
	if agentTakeoverTTL <= 0 {
		agentTakeoverTTL = AgentTakeoverStaleHeartbeat
	}

	svcCtx, cancel := context.WithCancel(context.Background())
	svc := &Service{
		opts:                opts,
		db:                  db,
		ns:                  ns,
		nc:                  nc,
		js:                  js,
		catalog:             opts.Catalog,
		apps:                opts.AppAuthorizer,
		composer:            opts.MessageComposer,
		runtimes:            opts.Runtimes,
		retention:           retention,
		dataDir:             dataDir,
		gatewayURL:          opts.GatewayURL,
		waiters:             make(map[string][]chan notificationWake),
		now:                 func() time.Time { return time.Now().UTC() },
		stopCleanup:         make(chan struct{}),
		stopScheduler:       make(chan struct{}),
		scheduleHandlers:    make(map[string]ScheduleHandler),
		scheduleHandlerGens: make(map[string]string),
		scheduleMaxPerOwner: scheduleMaxPerOwner,
		scheduleMinInterval: scheduleMinInterval,
		schedulerStartedAt:  time.Now().UTC(),
		engine:              stateEngine,
		vault:               vault,
		factSubs:            make(map[string]*factSubscription),
		endpoints:           make(map[string]*sessionEndpoint),
		agentTakeoverTTL:    agentTakeoverTTL,
		ctx:                 svcCtx,
		cancel:              cancel,
	}
	svc.dispatchWake = make(chan struct{}, 1)
	svc.dispatchStop = make(chan struct{})
	go svc.dispatchLoop()
	// The Service now owns the engine and the vault: Close releases both exactly once
	// on every path below, so the deferred startup cleanup stops touching them.
	engineOwned = true
	vaultOwned = true

	// The deadline callback is bound before the scheduler loop starts: a due fire
	// of any subscription deadline is handed to this service's own lifecycle
	// handler, under the Core-owned schedule owner, never an App's handler slot.
	if err := svc.SetScheduleHandler(withCoreScope(svcCtx, subscriptionDeadlineScheduleOwner), svc.handleSubscriptionDeadline); err != nil {
		_ = svc.Close()
		return nil, fmt.Errorf("failed to bind the subscription deadline handler: %w", err)
	}

	// Expiry is reconciled from persisted deadlines before any recovered event is
	// indexed: an event that arrived inside a window which has since closed must
	// never be delivered retroactively as a new selection.
	if err := svc.expireDueSubscriptions(ctx); err != nil {
		_ = svc.Close()
		return nil, fmt.Errorf("failed to reconcile subscription deadlines: %w", err)
	}
	svc.reconcileTerminalDeadlineSchedules()

	// Completing a previously published-but-unindexed admission must not re-run
	// historical side effects (no new Session, no downstream behavior execution).
	if err := svc.recoverUnindexedJetStream(ctx); err != nil {
		_ = svc.Close()
		return nil, fmt.Errorf("failed to recover unindexed jetstream messages: %w", err)
	}
	// The FAC-23 cutover moves the stored facts of the removed message Apps
	// (agent_message, webhook) into the read-only historical archive exactly
	// once per database, after the checkpoint has caught up and before any
	// request is served. It republishes each event so the stored row and the
	// stream message stay consistent, keeps event states and triggers as they
	// are, and never drops subscription configuration silently.
	if err := svc.migrateRetiredApps(ctx); err != nil {
		_ = svc.Close()
		return nil, fmt.Errorf("failed to archive retired App facts: %w", err)
	}

	// A trigger left mid-dispatch by a restart is resolved against the original
	// request id only. Its frozen runtime, harness, workspace and instruction stay
	// exactly as recorded, no new creation request is issued, and an outcome the
	// runtime cannot state remains explicitly unknown instead of being guessed.
	svc.reconcileInterruptedLaunches(ctx)

	// Delivery windows ride on the same persistent scheduler: one interval sweep
	// claims due windows at most once, and the batch facts reconcile whatever a
	// crash left owed before any new event is accepted.
	if err := svc.registerDeliverySweep(ctx); err != nil {
		_ = svc.Close()
		return nil, fmt.Errorf("failed to register the delivery sweep: %w", err)
	}
	svc.reconcileDeliveryBatches(ctx)
	svc.schedulerWG.Add(1)
	go svc.schedulerLoop()
	go svc.cleanupLoop()

	return svc, nil
}

func (s *Service) recoverUnindexedJetStream(ctx context.Context) error {
	sInfo, err := s.js.StreamInfo("AMG_EVENTS")
	if err != nil {
		return fmt.Errorf("failed to get stream info: %w", err)
	}
	if sInfo == nil || sInfo.State.LastSeq == 0 {
		return nil
	}

	cutoff := time.Now().UTC().Add(-s.retention)
	_, err = s.catchUpToSeq(ctx, sInfo.State.LastSeq, cutoff, modeRecovery)
	return err
}

// Close stops accepting new work, drains the ingest pipeline, waits for in-flight
// dispatch turns and runtime deliveries, then releases the broker and database.
//
// Ordering matters: closed/cancel are set first so no new Ingest can start, then
// the pipeline is drained (which is the last place the next dispatch turn or
// delivery can be registered), and only then are the wait groups awaited. Waiting
// before the drain would race with a concurrent Add and leave the database closing
// under a live writer.
func (s *Service) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	if s.cancel != nil {
		s.cancel()
	}
	close(s.stopCleanup)
	close(s.stopScheduler)
	s.mu.Unlock()

	// The scheduler loop claims due fires and registers their deliveries, so it
	// must be fully stopped before deliveryWG below is awaited; otherwise a
	// claim could still add a delivery after that wait began.
	s.schedulerWG.Wait()

	// Closing the fact subscriptions ends delivery for good: Core closes every
	// App channel here, so a subscriber observes the close and no fact is
	// delivered anywhere afterwards. Facts already enqueued stay drainable and
	// everything remains readable through SessionFact/SessionFacts.
	s.closeSessionFactSubs()

	// Closing every endpoint ends delivery for good: each handler observes its
	// done channel, stops writing, and releases its stream. Attaching after this
	// point is refused instead of registering a stream nothing can feed.
	s.closeEndpoints()

	// 1. Drain any in-flight ingest/recovery pipeline: after this returns, no new
	//    dispatch turn or runtime delivery can be registered.
	s.pipelineMu.Lock()
	s.pipelineMu.Unlock()

	// 2. Wait for the registered turns and deliveries, then stop the dispatch worker.
	//    A behavior may publish again through an App scope; that publication sees a
	//    closed service instead of the pipeline it would otherwise need. Turns already
	//    registered are still dispatched by the worker, which is why it stops only
	//    after dispatchWG drained.
	s.dispatchWG.Wait()
	close(s.dispatchStop)
	s.deliveryWG.Wait()
	// 3. Wake and release every waiter so a bounded Wait never outlives Close.
	s.waitersMu.Lock()
	for subID, chs := range s.waiters {
		for _, ch := range chs {
			close(ch)
		}
		delete(s.waiters, subID)
	}
	s.waitersMu.Unlock()

	if s.nc != nil {
		s.nc.Close()
	}
	if s.ns != nil {
		s.ns.Shutdown()
		s.ns.WaitForShutdown()
	}
	var errs []error
	if closer, ok := s.vault.(interface{ Close() error }); ok {
		// Core owns the vault capability: closing the service seals it, so a handle
		// that outlives the service can no longer read a secret or write one.
		errs = append(errs, closer.Close())
	}
	if s.engine != nil {
		errs = append(errs, s.engine.Close())
	}
	if s.db != nil {
		errs = append(errs, s.db.Close())
	}
	return errors.Join(errs...)
}

// notificationWake is one queued wake as a transport receives it: the
// notification the harness sees plus every event the wake carries. A window
// summary names one representative event, while a real delivery receipts each
// member, so the membership travels with the wake instead of being recovered
// from the notification.
type notificationWake struct {
	Notification *model.Notification
	EventIDs     []string
}

// notifyWaiters is the single live-notification fanout of one session: the
// endpoint stream an attached plugin holds and, additionally, every waiter the
// same session has parked. The endpoint push runs before the waiter fast path,
// because an attached endpoint is the session's live signal and must not depend
// on a long-poll also being registered. Both sends are non-blocking: a full
// mailbox drops the frame, and the notification row stays durable.
//
// It reports whether at least one live transport accepted the frame. That is a
// queueing fact only: the frame can still be dropped by a replaced endpoint or
// a failed write, so no wake receipt is written here. The transport that
// actually hands the frame over writes the receipt (ClaimEndpointWake for the
// endpoint stream, Wait for a parked long-poll), and only that boundary may
// turn queueing into delivery evidence.
func (s *Service) notifyWaiters(subscriberID string, notif *model.Notification, eventIDs []string) bool {
	queued := s.pushEndpoint(subscriberID, model.EndpointFrame{
		Kind:             model.EndpointFrameNotification,
		Notification:     notif,
		DeliveryEventIDs: eventIDs,
	})

	wake := notificationWake{Notification: notif, EventIDs: eventIDs}
	s.waitersMu.Lock()
	for _, ch := range s.waiters[subscriberID] {
		select {
		case ch <- wake:
			queued = true
		default:
		}
	}
	s.waitersMu.Unlock()
	if !queued {
		s.holdUndeliveredNotification(subscriberID, notif, eventIDs)
	}
	return queued
}

// addEndpoint registers one attached endpoint generation for a session and
// reports whether it did. A second attach replaces the previous generation,
// which is closed so its handler exits; an attach after Close is refused, so
// no handler registers a stream nothing can feed.
func (s *Service) addEndpoint(sessionID string, ep *sessionEndpoint) bool {
	s.endpointsMu.Lock()
	defer s.endpointsMu.Unlock()
	if s.endpointsClosed {
		return false
	}
	if previous := s.endpoints[sessionID]; previous != nil && previous != ep {
		previous.close()
	}
	s.endpoints[sessionID] = ep
	return true
}

// endpointIsCurrent reports whether the given generation is still the live
// endpoint of the session. A replaced generation keeps its done channel closed
// but must not write an offline observation over its replacement.
func (s *Service) endpointIsCurrent(sessionID string, ep *sessionEndpoint) bool {
	s.endpointsMu.Lock()
	defer s.endpointsMu.Unlock()
	return s.endpoints[sessionID] == ep
}

// clearEndpointObservation removes a committed online mark when the attach
// that wrote it could not complete. It uses its own bounded context because
// the caller's may already be canceled, and it never publishes a fact: no
// stream ever existed for the observation it corrects.
func (s *Service) clearEndpointObservation(sessionID string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, _ = s.db.ExecContext(ctx, `UPDATE subscribers SET endpoint_online = 0 WHERE id = ?`, sessionID)
}

// removeEndpoint removes exactly the generation it is given and reports whether
// it was the live one. A stale detach of a replaced endpoint is a no-op, so it
// can never silence its replacement or own the resulting fact.
func (s *Service) removeEndpoint(sessionID string, ep *sessionEndpoint) bool {
	s.endpointsMu.Lock()
	defer s.endpointsMu.Unlock()
	if current := s.endpoints[sessionID]; current == ep {
		delete(s.endpoints, sessionID)
		current.close()
		return true
	}
	return false
}

// releaseEndpoint closes and forgets whatever endpoint generation a session
// currently holds. It is what an end uses: the session is gone, so no later
// detach can still be the one that observes the transition.
func (s *Service) releaseEndpoint(sessionID string) {
	s.endpointsMu.Lock()
	defer s.endpointsMu.Unlock()
	if ep := s.endpoints[sessionID]; ep != nil {
		delete(s.endpoints, sessionID)
		ep.close()
	}
}

// pushEndpoint hands one frame to the session's attached endpoint, if any. It
// is non-blocking and called on the committing goroutine: a full endpoint
// mailbox drops the frame instead of delaying the caller, and the durable row
// remains the record. It never consumes capacity an in-flight message admission
// reserved, so a promised live frame is not displaced by a notification.
func (s *Service) pushEndpoint(sessionID string, frame model.EndpointFrame) bool {
	s.endpointsMu.Lock()
	defer s.endpointsMu.Unlock()
	return pushFrameLocked(s.endpoints[sessionID], frame, false)
}

// closeEndpoints closes every attached endpoint exactly once.
func (s *Service) closeEndpoints() {
	s.endpointsMu.Lock()
	defer s.endpointsMu.Unlock()
	s.endpointsClosed = true
	for sessionID, ep := range s.endpoints {
		ep.close()
		delete(s.endpoints, sessionID)
	}
}

// addWaiter registers a waiter unless the service is already shutting down, in
// which case it reports false so the caller fails fast instead of waiting on a
// timeout that nothing would ever wake. A waiter registered just before Close is
// released by Close itself; one registered just after is released by the service
// context, which Wait also selects on.
func (s *Service) addWaiter(subscriberID string, ch chan notificationWake) bool {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return false
	}

	s.waitersMu.Lock()
	defer s.waitersMu.Unlock()
	s.waiters[subscriberID] = append(s.waiters[subscriberID], ch)
	return true
}

func (s *Service) removeWaiter(subscriberID string, ch chan notificationWake) {
	s.waitersMu.Lock()
	defer s.waitersMu.Unlock()
	chs := s.waiters[subscriberID]
	for i, c := range chs {
		if c == ch {
			s.waiters[subscriberID] = append(chs[:i], chs[i+1:]...)
			break
		}
	}
	if len(s.waiters[subscriberID]) == 0 {
		delete(s.waiters, subscriberID)
	}
}

func (s *Service) cleanupLoop() {
	ticker := time.NewTicker(10 * time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCleanup:
			return
		case <-ticker.C:
			s.purgeExpiredEvents()
		}
	}
}

func (s *Service) purgeExpiredEvents() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}

	cutoff := time.Now().UTC().Add(-s.retention)
	tx, err := s.db.Begin()
	if err != nil {
		return
	}
	defer func() { _ = tx.Rollback() }()

	_, err = tx.Exec(`
		DELETE FROM event_states WHERE event_id IN (SELECT id FROM events WHERE received_at < ?);
	`, cutoff)
	if err != nil {
		return
	}

	_, err = tx.Exec(`
		DELETE FROM notifications WHERE event_id IN (SELECT id FROM events WHERE received_at < ?);
	`, cutoff)
	if err != nil {
		return
	}

	_, err = tx.Exec(`
		DELETE FROM triggers WHERE event_id IN (SELECT id FROM events WHERE received_at < ?);
	`, cutoff)
	if err != nil {
		return
	}

	_, err = tx.Exec(`
		DELETE FROM behavior_results WHERE event_id IN (SELECT id FROM events WHERE received_at < ?);
	`, cutoff)
	if err != nil {
		return
	}

	_, err = tx.Exec(`
		DELETE FROM app_schedules WHERE enabled = 0 AND updated_at < ?;
	`, cutoff)
	if err != nil {
		return
	}

	// A terminal batch is inspection history once its window is past retention:
	// an open window is never purged, because it still owes a decision.
	_, err = tx.Exec(`
		DELETE FROM delivery_batches
		WHERE state IN (?, ?, ?) AND window_ends_at < ?;
	`, model.DeliveryBatchDispatched, model.DeliveryBatchBlocked, model.DeliveryBatchDispatching, cutoff)
	if err != nil {
		return
	}
	// A targeted admission row is the durable identity of one Event, so it ages
	// with the Event it describes: once the horizon that would retry it is past,
	// keeping its serialized envelope only extends the privacy surface. The
	// audience rows of the same Event age out with it.
	_, err = tx.Exec(`
		DELETE FROM targeted_event_admissions WHERE updated_at < ?;
	`, cutoff)
	if err != nil {
		return
	}
	_, err = tx.Exec(`
		DELETE FROM event_audience WHERE event_id IN (SELECT id FROM events WHERE received_at < ?);
	`, cutoff)
	if err != nil {
		return
	}
	_, err = tx.Exec(`
		DELETE FROM events WHERE received_at < ?;
	`, cutoff)
	if err != nil {
		return
	}

	_ = tx.Commit()
	_ = s.reconcileActiveTemporaryGroupsLocked(context.Background(), s.currentUTC())
}
