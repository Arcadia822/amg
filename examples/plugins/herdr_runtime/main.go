package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/arcadia/amg/pkg/model"
	"github.com/arcadia/amg/pkg/plugin"
)

// createLane serializes native creation. One creation at a time is preserved
// because a second create must not run beside the first: the journal's
// attempt/created ordering per request id is what makes deduplication and
// recorded diagnostics trustworthy.
//
// It deliberately holds nothing that a read-only request needs, so a creation
// waiting on a native target cannot stop a status or metadata answer.
type createLane struct {
	mu sync.Mutex
	wg sync.WaitGroup
}

func (l *createLane) dispatch(run func()) {
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		l.mu.Lock()
		defer l.mu.Unlock()
		run()
	}()
}

// wait blocks until every dispatched creation has finished.
func (l *createLane) wait() { l.wg.Wait() }

func main() {
	cfg := LoadConfig()
	journal, err := NewJournal(cfg.JournalPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "herdr_runtime: failed to open journal: %v\n", err)
		os.Exit(1)
	}
	provider := NewProvider(cfg, journal)

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigChan)
	// The provider owns no long-lived child processes: native sessions are owned
	// by Herdr itself and are never signalled from here. A termination request
	// only ends this plugin process.
	go func() {
		<-sigChan
		os.Exit(0)
	}()

	creates := &createLane{}
	handlers := &plugin.Handlers{}
	for _, spec := range provider.Runtimes() {
		spec := spec
		handlers.Runtimes = append(handlers.Runtimes, plugin.Runtime{
			ID:          spec.ID,
			Name:        spec.Name,
			Harnesses:   spec.Harnesses,
			Description: spec.Description,
			Status: func(ctx context.Context) plugin.RuntimeStatus {
				res, err := provider.HandleStatus(ctx, RuntimeStatusParams{RuntimeID: spec.ID})
				if err != nil {
					return plugin.RuntimeStatus{Detail: err.Error()}
				}
				return plugin.RuntimeStatus{Online: res.Online, State: res.State, Detail: res.Detail}
			},
			RequestStatus: func(ctx context.Context, requestID string) (model.RuntimeCreateResult, error) {
				res, err := provider.HandleRequestStatus(ctx, RuntimeRequestStatusParams{
					RuntimeID: spec.ID,
					RequestID: requestID,
				})
				if err != nil {
					return model.RuntimeCreateResult{}, err
				}
				return toModelResult(res), nil
			},
			CreateSession: func(ctx context.Context, req model.RuntimeCreateRequest) (model.RuntimeCreateResult, error) {
				local, err := toLocalCreate(req)
				if err != nil {
					return model.RuntimeCreateResult{}, err
				}
				// The lane keeps native creation sequential; read-only requests
				// keep their own path and are never queued behind it.
				done := make(chan model.RuntimeCreateResult, 1)
				failed := make(chan error, 1)
				creates.dispatch(func() {
					res, err := provider.HandleCreateSession(ctx, local)
					if err != nil {
						failed <- err
						return
					}
					done <- toModelResult(res)
				})
				select {
				case res := <-done:
					return res, nil
				case err := <-failed:
					return model.RuntimeCreateResult{}, err
				case <-ctx.Done():
					return model.RuntimeCreateResult{}, ctx.Err()
				}
			},
		})
	}

	if err := plugin.Serve(handlers); err != nil {
		fmt.Fprintf(os.Stderr, "herdr_runtime: %v\n", err)
	}
	// Handlers that already started run to completion: a creation that
	// dispatched a native mutation still records its outcome.
	creates.wait()
}

// toLocalCreate converts the authoritative request into this provider's wire
// DTO. The shapes are field-identical JSON contracts.
func toLocalCreate(req model.RuntimeCreateRequest) (RuntimeCreateRequest, error) {
	raw, err := json.Marshal(req)
	if err != nil {
		return RuntimeCreateRequest{}, fmt.Errorf("encode create request: %w", err)
	}
	var local RuntimeCreateRequest
	if err := json.Unmarshal(raw, &local); err != nil {
		return RuntimeCreateRequest{}, fmt.Errorf("decode create request: %w", err)
	}
	return local, nil
}

// toModelResult converts this provider's answer into the authoritative result.
func toModelResult(res RuntimeCreateResult) model.RuntimeCreateResult {
	return model.RuntimeCreateResult{
		Status:     res.Status,
		SessionRef: res.SessionRef,
		Entry:      res.Entry,
		Error:      res.Error,
	}
}
