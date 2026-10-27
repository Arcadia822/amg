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
	cfg, err := LoadConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "tern_runtime: %v\n", err)
		os.Exit(1)
	}
	journal, err := NewJournal(cfg.JournalPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "tern_runtime: failed to open journal: %v\n", err)
		os.Exit(1)
	}
	provider := NewProvider(cfg, journal)

	// Ephemeral native CLI invocations run under rootCtx so that SIGINT, SIGTERM,
	// or stdin closure can cancel them and kill their process groups. Long-lived
	// processes (the Tern daemon and actual OMP sessions) live in their own
	// process groups and are never signalled from here.
	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigChan)
	// nativeWG tracks handlers that may own a native invocation, so a
	// termination request waits until their process groups are reclaimed
	// instead of exiting on top of a live child.
	var nativeWG sync.WaitGroup
	creates := &createLane{}
	go func() {
		select {
		case <-sigChan:
			// A termination request cancels the native invocations still
			// running, lets their journals record the outcome, and only then
			// ends this process.
			rootCancel()
			nativeWG.Wait()
			creates.wait()
			os.Exit(0)
		case <-rootCtx.Done():
		}
	}()
	handlers := &plugin.Handlers{}
	for _, spec := range provider.Runtimes() {
		spec := spec
		handlers.Runtimes = append(handlers.Runtimes, plugin.Runtime{
			ID:          spec.ID,
			Name:        spec.Name,
			Harnesses:   spec.Harnesses,
			Description: spec.Description,
			Status: func(ctx context.Context) plugin.RuntimeStatus {
				nativeWG.Add(1)
				defer nativeWG.Done()
				ctx, cancel := mergedContext(ctx, rootCtx)
				defer cancel()
				res, err := provider.HandleStatus(ctx, RuntimeStatusParams{RuntimeID: spec.ID})
				if err != nil {
					return plugin.RuntimeStatus{Detail: err.Error()}
				}
				return plugin.RuntimeStatus{Online: res.Online, State: res.State, Detail: res.Detail}
			},
			RequestStatus: func(ctx context.Context, requestID string) (model.RuntimeCreateResult, error) {
				nativeWG.Add(1)
				defer nativeWG.Done()
				ctx, cancel := mergedContext(ctx, rootCtx)
				defer cancel()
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
				nativeWG.Add(1)
				defer nativeWG.Done()
				ctx, cancel := mergedContext(ctx, rootCtx)
				defer cancel()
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

	serveErr := plugin.Serve(handlers)
	// Stdin closed or a signal was delivered: cancel the native invocations
	// still running and reclaim their process groups before exiting.
	rootCancel()
	creates.wait()
	if serveErr != nil {
		fmt.Fprintf(os.Stderr, "tern_runtime: %v\n", serveErr)
	}
}

// mergedContext derives one handler context that ends when either the SDK
// cancels the request or the process root is cancelled by a signal or stdin
// closure.
func mergedContext(ctx, root context.Context) (context.Context, context.CancelFunc) {
	merged, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(root, cancel)
	return merged, func() {
		stop()
		cancel()
	}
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
