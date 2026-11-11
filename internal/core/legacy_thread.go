package core

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/arcadia/amg/pkg/model"
)

// PreserveLegacyThreads is an explicit trusted-management operation. It blocks
// admission and resource rebinding while the provider commits its deny-only set.
func (s *Service) PreserveLegacyThreads(ctx context.Context, appID, resourceID string) (any, error) {
	if err := resourceManagement(ctx); err != nil {
		return nil, err
	}
	gate := s.resourceGate(appID, resourceID)
	gate.Lock()
	defer gate.Unlock()
	s.pipelineMu.Lock()
	defer s.pipelineMu.Unlock()
	s.mu.Lock()
	_, declared := s.declaredResourceLocked(appID, resourceID)
	manager, supported := s.catalog.(model.AppResourceManager)
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return nil, ErrClosed
	}
	if !declared || !supported {
		return nil, ErrForbidden
	}
	return manager.ManageResource(ctx, appID, resourceID, "legacy-isolation")
}

// rejectIsolatedLegacyThread precedes both exact-worker and owner resolution.
// Unknown historical resource attribution makes these records App-wide denials;
// they confer no audience, read permission, subscription or launch authority.
func (s *Service) rejectIsolatedLegacyThread(ctx context.Context, event model.Event) error {
	store, err := s.AppStore(event.AppID)
	if err != nil {
		return err
	}
	_, raw, err := store.Read(ctx, model.LegacyThreadIsolationDoc)
	if err != nil || len(raw) == 0 {
		return err
	}
	var isolation model.LegacyThreadIsolation
	if err := json.Unmarshal(raw, &isolation); err != nil {
		return err
	}
	if isolation.Version != 1 || isolation.Threads == nil {
		return fmt.Errorf("%w: invalid legacy isolation document", ErrAdmissionRejected)
	}
	var data struct {
		ChatID   string `json:"chat_id"`
		ThreadID string `json:"thread_id"`
		RootID   string `json:"root_id"`
		ParentID string `json:"parent_id"`
	}
	_ = json.Unmarshal(event.Data, &data)
	for _, denial := range isolation.Threads {
		if denial.Channel == "" || denial.SessionID == "" {
			return fmt.Errorf("%w: invalid legacy isolation record", ErrAdmissionRejected)
		}
		if event.Channel == denial.Channel {
			return fmt.Errorf("%w: retained legacy worker thread is isolated", ErrAdmissionRejected)
		}
		if data.ChatID != "" && data.ChatID == denial.ChatID {
			for _, incoming := range []string{data.ThreadID, data.RootID, data.ParentID} {
				if incoming != "" && (incoming == denial.ThreadID || incoming == denial.RootMessageID || incoming == denial.ThreadMessageID) {
					return fmt.Errorf("%w: retained legacy worker thread is isolated", ErrAdmissionRejected)
				}
			}
		}
	}
	return nil
}
