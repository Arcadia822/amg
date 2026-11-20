package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/arcadia/amg/pkg/model"

	larkcore "github.com/larksuite/oapi-sdk-go/v3/core"
	larkws "github.com/larksuite/oapi-sdk-go/v3/ws"
)

// connStatusDoc is where this App records what its long connection last did.
// Connection state is operational information, not an event: P7 keeps transport
// health in doctor and the management surface, so a disconnect never wakes a
// subscriber, and no consumer has to filter connection noise out of the stream.
const connStatusDoc model.DocName = "conn.status"

// connStatus is the recorded shape. It carries no credential and no endpoint.
type connStatus struct {
	State      string    `json:"state"`
	Detail     string    `json:"detail,omitempty"`
	At         time.Time `json:"at"`
	ResourceID string    `json:"resource_id,omitempty"`
}

// activate runs the App's long connection until the gateway deactivates it or
// stops the process. The connection is outbound only: the SDK asks the platform
// for an endpoint and then dials it, so the plugin needs no public ingress.
func (b *bridge) activate(ctx context.Context, app model.AppContext) {
	b.bindScope(app)
	defer b.unbindScope()

	// The status cards are reconciled for as long as the App is activated: each
	// pass reads the lanes that are still open and repaints only the cards whose
	// session state moved. It stops with the same context the connection uses, so
	// a deactivated App leaves no goroutine behind.
	go b.watchLanes(ctx, app)
	go b.watchReceipts(ctx, app)
	// The group surface is reconciled only when the manifest declares a group
	// shape: without it there are no bindings to reconcile, no batches to slice
	// and no announcements to deliver, and no schedule may be armed for them.
	if b.groupMode() {
		if err := b.reconcileGroupSeeds(ctx, app); err != nil {
			b.logger.Warnf("reconcile customer group seeds: %v", err)
		}
		b.ensureGroupReconcileSchedule(ctx, app)
		go func() {
			if err := b.reconcileGroupGenerations(ctx, app); err != nil {
				b.logger.Warnf("reconcile group generations on activation: %v", err)
			}
			if _, err := b.reconcileGroupBatches(ctx, app, time.Now().UTC()); err != nil {
				b.logger.Warnf("reconcile group batches on activation: %v", err)
			}
			if err := b.reconcileAnnouncements(ctx, app, time.Now().UTC()); err != nil {
				b.logger.Warnf("reconcile announcements on activation: %v", err)
			}
		}()
	}
	// Resolve this App's own bot identity before messages arrive. A group mention
	// names a bot by kind, not by which bot it is, so the only evidence that a
	// message addresses this App is the mentioned open id matching this App's own.
	// The lookup is bounded and its failure is reported rather than fatal: the
	// connection must start either way, and a later message retries the lookup.
	identityCtx, cancelIdentity := context.WithTimeout(ctx, identityResolveBudget)
	if openID, err := b.identity.resolve(identityCtx); err != nil {
		b.logger.Warnf("feishu bot identity unresolved: %v; a group mention is not attributed to this App until it resolves", err)
	} else {
		b.logger.Infof("feishu bot identity %s", openID)
	}
	cancelIdentity()

	client := larkws.NewClient(b.cfg.appID, b.cfg.appSecret,
		larkws.WithEventHandler(b.dispatcher),
		larkws.WithLogger(b.logger),
		larkws.WithLogLevel(larkcore.LogLevelInfo),
		larkws.WithDomain(b.cfg.domain),
		larkws.WithSource("amg-lark-channel"),
		// The reconnect policy is the SDK's: infinite retries with jitter. These
		// callbacks only record what happened; none of them publishes an event and
		// none of them blocks the coordinator.
		larkws.WithOnReady(func() { b.noteState(app, "connected", "") }),
		larkws.WithOnReconnecting(func() { b.noteState(app, "reconnecting", "") }),
		larkws.WithOnReconnected(func() { b.noteState(app, "reconnected", "") }),
		larkws.WithOnDisconnected(func() { b.noteState(app, "disconnected", "") }),
		larkws.WithOnError(func(err error) { b.noteState(app, "error", err.Error()) }),
	)

	b.noteState(app, "connecting", "")
	err := client.Start(ctx)
	switch {
	case ctx.Err() != nil:
		// Deactivation or process shutdown: the run stops because it was asked to.
		b.noteState(app, "stopped", "")
	case err != nil:
		b.logger.Errorf("feishu long connection ended: %v", err)
		b.noteState(app, "failed", err.Error())
	}
}

// noteState logs one connection transition and records it in the App's own
// document. The document write happens on its own goroutine with its own
// deadline: the SDK invokes these callbacks on its coordinator, and a slow
// gateway must never delay a reconnect.
func (b *bridge) noteState(app model.AppContext, state, detail string) {
	b.logger.Infof("feishu long connection %s %s", state, detail)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := writeConnStatus(ctx, app, connStatus{State: state, Detail: detail, At: time.Now().UTC(), ResourceID: b.resource.ID}); err != nil {
			b.logger.Warnf("record feishu connection status: %v", err)
		}
	}()
}

// writeConnStatus replaces the status document, retrying the compare-and-set a
// few times. A lost status update is not worth failing a connection over, so the
// last error is returned for the caller to log and nothing else.
func writeConnStatus(ctx context.Context, app model.AppContext, status connStatus) error {
	store := app.Store()
	doc := model.DocName(string(connStatusDoc) + "." + status.ResourceID)
	raw, err := json.Marshal(status)
	if err != nil {
		return err
	}
	var lastErr error
	for range 4 {
		rev, _, err := store.Read(ctx, doc)
		if err != nil {
			return err
		}
		if _, err := store.Commit(ctx, doc, rev, raw); err != nil {
			if errors.Is(err, model.ErrDocConflict) {
				lastErr = err
				continue
			}
			return err
		}
		return nil
	}
	return lastErr
}
