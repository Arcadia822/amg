package core

import (
	"context"
	"log"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

func (s *Service) notifyEventRead(ctx context.Context, event model.Event) {
	observer, ok := s.catalog.(model.AppEventReadObserver)
	if !ok {
		return
	}
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if err := observer.EventRead(readCtx, event); err != nil {
		log.Printf("amg: source App %s read receipt for %s failed: %v", event.AppID, event.ID, err)
	}
}
