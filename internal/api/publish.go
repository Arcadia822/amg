package api

import (
	"context"

	"github.com/arcadia/amg/pkg/model"
)

// appReadOperation is the App access operation a read asks the authorizer for.
const appReadOperation = "read"

// eventReadAuthority answers whether the request behind a context may read one
// stored Event of one App and channel. Core implements it with the same
// authorization the read path runs - including the caller facts an Agent
// credential is resolved against - so a publish response and a read can never
// disagree about who may open an Event.
type eventReadAuthority interface {
	MayReadEvent(ctx context.Context, appID, channel string) bool
}

// publishAdmission is what a publish entry point may disclose about the event it
// admitted.
//
// Publication itself is public by design: an independent program publishes to an
// Inbox address without a Session and without a receiver credential. Reading the
// stored event is not, and a duplicate publication hands back the earliest stored
// event for the same deduplication key - which may be another sender's payload on
// another Inbox of the same App. So a request that may not read the returned event
// receives the admission facts only (the stable event id, the App, the type and the
// channel it was admitted under), and never the summary, the Data or the source
// descriptor of an event it may not read.
//
// A public App keeps the existing response: its events are already readable without
// a credential, so an echo discloses nothing. An App the catalog does not declare
// keeps it too; Core rejects an event for an App it cannot normalize, so the only
// successful admission of an undeclared App is a built-in public event type.
func publishAdmission(authority eventReadAuthority, ctx context.Context, event model.Event) any {
	if appReadable(authority, ctx, event.AppID, event.Channel) {
		return event
	}
	return map[string]any{
		"admitted":       true,
		"id":             event.ID,
		"app_id":         event.AppID,
		"type":           event.Type,
		"channel":        event.Channel,
		"dedup_key":      event.DedupKey,
		"reply_to":       event.ReplyTo,
		"correlation_id": event.CorrelationID,
		"occurred_at":    event.OccurredAt,
		"received_at":    event.ReceivedAt,
	}
}

// appReadable reports whether the request may read an event of one App and
// channel. A missing authority authorizes nothing, so an entry point that cannot
// ask the question discloses no content.
func appReadable(authority eventReadAuthority, ctx context.Context, appID, channel string) bool {
	if authority == nil {
		return false
	}
	return authority.MayReadEvent(ctx, appID, channel)
}
