package model

import "context"

// AppEventReadObserver receives a committed Agent read of the source App's event.
// Failure cannot roll back the read or change its result.
type AppEventReadObserver interface {
	EventRead(context.Context, Event) error
}
