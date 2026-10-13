package core

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	_ "modernc.org/sqlite"

	"github.com/arcadia/amg/internal/model"
	nats "github.com/nats-io/nats.go"
	"github.com/nats-io/nats-server/v2/server"
)

var (
	ErrNotFound        = errors.New("not found")
	ErrAlreadyEnded    = errors.New("session already ended")
	ErrInvalid         = errors.New("invalid argument")
	ErrDuplicate       = errors.New("duplicate event")
	ErrSessionNotFound = errors.New("session not found")
	ErrAgentNotFound   = errors.New("agent not found")
	ErrClosed          = errors.New("core service closed")
)

type Options struct {
	DataDir   string
	Retention time.Duration
	Catalog   model.Catalog
	Launcher  model.Launcher
}

type Service struct {
	mu          sync.Mutex
	opts        Options
	db          *sql.DB
	ns          *server.Server
	nc          *nats.Conn
	js          nats.JetStreamContext
	catalog     model.Catalog
	launcher    model.Launcher
	retention   time.Duration
	dataDir     string
	closed      bool
	waitersMu   sync.Mutex
	waiters     map[string][]chan *model.Notification
	stopCleanup chan struct{}
}

func generateID(prefix string) string {
	b := make([]byte, 12)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(b))
}

func New(ctx context.Context, opts Options) (*Service, error) {
	dataDir := opts.DataDir
	if dataDir == "" {
		dataDir = ".amg/data"
	}
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create data dir: %w", err)
	}

	retention := opts.Retention
	if retention <= 0 {
		retention = 30 * 24 * time.Hour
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

	// Mark any interrupted launching triggers from a previous crash/restart as failed
	_, err = db.Exec(`
		UPDATE triggers
		SET status = 'failed', error = '启动结果未知（服务重启中断）'
		WHERE status = 'launching'
	`)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failed to update interrupted triggers: %w", err)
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

	svc := &Service{
		opts:        opts,
		db:          db,
		ns:          ns,
		nc:          nc,
		js:          js,
		catalog:     opts.Catalog,
		launcher:    opts.Launcher,
		retention:   retention,
		dataDir:     dataDir,
		waiters:     make(map[string][]chan *model.Notification),
		stopCleanup: make(chan struct{}),
	}

	// Scan JetStream for unindexed messages and recover indexing atomically
	if err := svc.recoverUnindexedJetStream(ctx); err != nil {
		_ = svc.Close()
		return nil, fmt.Errorf("failed to recover unindexed jetstream messages: %w", err)
	}

	go svc.cleanupLoop()

	return svc, nil
}

func (s *Service) recoverUnindexedJetStream(ctx context.Context) error {
	var lastIndexedSeq uint64
	err := s.db.QueryRowContext(ctx, `SELECT COALESCE(MAX(js_seq), 0) FROM events`).Scan(&lastIndexedSeq)
	if err != nil {
		return fmt.Errorf("failed to get max js_seq: %w", err)
	}

	sInfo, err := s.js.StreamInfo("AMG_EVENTS")
	if err != nil {
		return fmt.Errorf("failed to get stream info: %w", err)
	}
	if sInfo == nil || sInfo.State.LastSeq <= lastIndexedSeq {
		return nil
	}

	cutoff := time.Now().UTC().Add(-s.retention)

	for seq := lastIndexedSeq + 1; seq <= sInfo.State.LastSeq; seq++ {
		rawMsg, err := s.js.GetMsg("AMG_EVENTS", seq)
		if err != nil {
			continue
		}
		var event model.Event
		if err := json.Unmarshal(rawMsg.Data, &event); err != nil {
			continue
		}
		if event.ReceivedAt.Before(cutoff) {
			continue
		}

		var existingID string
		err = s.db.QueryRowContext(ctx, `SELECT id FROM events WHERE id = ?`, event.ID).Scan(&existingID)
		if err == nil && existingID != "" {
			continue
		}

		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("failed to begin recovery tx: %w", err)
		}

		notifyTasks, dispatchTasks, launchTasks, err := s.dispatchAndIndexTx(ctx, tx, seq, event, cutoff)
		if err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("failed to index recovered event seq %d: %w", seq, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("failed to commit recovery tx seq %d: %w", seq, err)
		}

		for _, task := range notifyTasks {
			if s.launcher != nil {
				_ = s.launcher.Notify(ctx, task.sessionID, task.notification)
			}
		}
		for _, task := range dispatchTasks {
			if s.catalog != nil {
				_ = s.catalog.Dispatch(ctx, model.BehaviorEvent{
					Point:        task.point,
					SubscriberID: task.subscriberID,
					BehaviorIDs:  task.behaviorIDs,
					Event:        task.event,
					Notification: task.notification,
				})
			}
		}
		for _, task := range launchTasks {
			if s.launcher != nil {
				go func(t launchTask) {
					res, launchErr := s.launcher.Launch(context.Background(), t.req)
					s.mu.Lock()
					defer s.mu.Unlock()
					if launchErr != nil {
						_, _ = s.db.Exec(`UPDATE triggers SET status = 'failed', error = ? WHERE id = ? AND status = 'launching'`, launchErr.Error(), t.trigger.ID)
					} else {
						_, _ = s.db.Exec(`UPDATE triggers SET status = 'started', session_id = ? WHERE id = ? AND status = 'launching'`, res.SessionID, t.trigger.ID)
					}
				}(task)
			}
		}
	}

	return nil
}

func (s *Service) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	close(s.stopCleanup)
	s.mu.Unlock()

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
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

func (s *Service) notifyWaiters(subscriberID string, notif *model.Notification) {
	s.waitersMu.Lock()
	defer s.waitersMu.Unlock()

	chs := s.waiters[subscriberID]
	if len(chs) == 0 {
		return
	}

	for _, ch := range chs {
		select {
		case ch <- notif:
		default:
		}
	}
}

func (s *Service) addWaiter(subscriberID string, ch chan *model.Notification) {
	s.waitersMu.Lock()
	defer s.waitersMu.Unlock()
	s.waiters[subscriberID] = append(s.waiters[subscriberID], ch)
}

func (s *Service) removeWaiter(subscriberID string, ch chan *model.Notification) {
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
		DELETE FROM events WHERE received_at < ?;
	`, cutoff)
	if err != nil {
		return
	}

	_ = tx.Commit()
}
