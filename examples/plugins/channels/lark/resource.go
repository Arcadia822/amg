package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"github.com/arcadia/amg/examples/plugins/channels/internal/channel"
	"github.com/arcadia/amg/pkg/model"
)

func concreteResource(cfg config) (model.AppResource, error) {
	domain := strings.TrimSpace(cfg.domain)
	if domain == "" {
		domain = defaultDomain
	}
	parsed, err := url.Parse(domain)
	if err != nil || parsed.Host == "" || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return model.AppResource{}, fmt.Errorf("lark/domain must be an HTTP platform origin without credentials or query")
	}
	parsed.Host = strings.ToLower(parsed.Host)
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	identity, _ := json.Marshal([]string{parsed.String(), strings.TrimSpace(cfg.appID)})
	sum := sha256.Sum256(identity)
	id := "feishu_" + hex.EncodeToString(sum[:])
	return model.AppResource{ID: id, Name: "Feishu " + cfg.appID, Channel: "instance." + id, BindingMode: "explicit-owner", Status: "active"}, nil
}

func (b *bridge) messageDedup(messageID string) string {
	return b.messageDedupForResource(b.resource.ID, messageID)
}

func (b *bridge) messageDedupForResource(resourceID, messageID string) string {
	if messageID == "" {
		return ""
	}
	return resourceID + ":message:" + messageID
}

func (b *bridge) laneBook(store model.DocumentStore) *channel.LaneBook {
	return channel.NewResourceLaneBook(store, b.resource.ID)
}

func (b *bridge) resourceDoc(name model.DocName) model.DocName {
	return model.DocName(string(name) + "." + b.resource.ID)
}

func (b *bridge) validateResourceBinding(ctx context.Context, resourceID string) error {
	if b.isDeclaredGroupResource(resourceID) {
		return b.validateGroupResourceBinding(ctx, resourceID)
	}
	if resourceID != b.resource.ID {
		return model.ErrForbidden
	}
	b.threadMu.RLock()
	defer b.threadMu.RUnlock()
	app, err := b.scopeOf()
	if err != nil {
		return err
	}
	_, raw, err := app.Store().Read(ctx, channel.LaneDoc)
	if err != nil || len(raw) == 0 {
		return err
	}
	var document struct {
		Lanes map[string]channel.Lane `json:"lanes"`
	}
	if err := json.Unmarshal(raw, &document); err != nil {
		return err
	}
	_, isolation, err := readLegacyIsolation(ctx, app.Store())
	if err != nil {
		return err
	}
	for _, lane := range document.Lanes {
		if lane.ResourceID == "" {
			denial, isolated := isolation.Threads[lane.ID]
			if isolated && lane.Status == channel.LaneStatusClosed && denial.LaneHash == laneHash(lane) {
				continue
			}
			return fmt.Errorf("reconcile legacy Feishu lane records before binding this concrete resource; old thread ownership cannot be inferred from current configuration")
		}
	}
	return nil
}
