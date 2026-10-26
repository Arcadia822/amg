package core

import "github.com/arcadia/amg/internal/model"

// AppStore returns the document store bound to one App's storage namespace. The
// App identity is decided by the host — the plugin registry or the ctx layer —
// so the store an App receives cannot address another App, a path, or SQL. The
// store stays usable for the Service lifetime; Close releases it.
func (s *Service) AppStore(appID string) (model.DocumentStore, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.engine == nil {
		return nil, ErrClosed
	}
	return s.engine.App(appID)
}
