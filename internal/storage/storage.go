// Package storage holds Core's persistence engines for App documents. One Engine
// serves every App namespace; the App-facing contract stays model.DocumentStore,
// so replacing an engine never changes what an App calls.
package storage

import (
	"errors"

	"github.com/arcadia/amg/internal/model"
)

// ErrEngineLocked reports that an engine directory is already owned by a live
// process. It is a startup refusal, not a document operation failure.
var ErrEngineLocked = errors.New("app state engine locked by another process")

// Engine is one persistence engine for every App namespace. Core owns it for the
// whole Service lifetime: opening it takes its exclusive lock, and closing it
// releases that lock and invalidates every handle it handed out.
type Engine interface {
	// App binds one App namespace. The returned store addresses only that
	// namespace; there is nothing on it to retarget.
	App(appID string) (model.DocumentStore, error)
	Close() error
}
