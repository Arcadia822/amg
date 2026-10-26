package api

import (
	"context"

	"github.com/arcadia/amg/internal/model"
)

// appReadOperation is the App access operation a read asks the authorizer for.
const appReadOperation = "read"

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
func publishAdmission(catalog model.Catalog, ctx context.Context, event model.Event) any {
	if appReadable(catalog, ctx, event.AppID, event.Channel) {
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
// channel. Publish admission, the operation receipt and the read path all ask
// this one question, so no entry point can disclose more about a stored event
// than the caller may read.
func appReadable(catalog model.Catalog, ctx context.Context, appID, channel string) bool {
	return !appProtected(catalog, appID) || canReadApp(catalog, ctx, model.Event{AppID: appID, Channel: channel})
}

// appProtected reports whether the catalog declares one App as credential-protected.
func appProtected(catalog model.Catalog, appID string) bool {
	if catalog == nil {
		return false
	}
	for _, app := range catalog.Apps() {
		if app.ID == appID {
			return app.Protected
		}
	}
	return false
}

// canReadApp reports whether the request may read the returned event: a public App
// is readable by anyone, a protected App only with the credential the request
// actually presented. It asks the same authorizer Core asks, so the publish
// response and the read path cannot disagree about who may read what.
func canReadApp(catalog model.Catalog, ctx context.Context, event model.Event) bool {
	authorizer, ok := catalog.(model.AppAuthorizer)
	if !ok || authorizer == nil {
		return false
	}
	// The request names the App and the channel of the event actually returned, so
	// a credential scoped to one Inbox cannot read another Inbox's stored original.
	scope, err := authorizer.AuthorizeApp(ctx, model.AppAccessRequest{App: event.AppID, Operation: appReadOperation, Channel: event.Channel})
	if err != nil {
		return false
	}
	// An authorized scope names the App and either widens to every channel or
	// covers exactly the channel the event arrived on; a scope naming other
	// channels is not authority over this event.
	if scope.App != event.AppID {
		return false
	}
	if scope.Unrestricted {
		return true
	}
	for _, channel := range scope.Channels {
		if channel == event.Channel {
			return true
		}
	}
	return false
}
