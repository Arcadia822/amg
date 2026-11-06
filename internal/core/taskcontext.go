package core

import (
	"context"
	"fmt"
	"strings"

	"github.com/arcadia/amg/pkg/model"
)

// taskAppID is the one App allowed to use the targeted Task delivery surface.
// The capability is not part of the ordinary AppContext contract and is never
// granted to an external plugin.
const taskAppID = "task"

func (c *appContext) requireTaskCapability() error {
	if c == nil || c.svc == nil || c.appID != taskAppID {
		return fmt.Errorf("%w: targeted Task delivery belongs to the Task App only", ErrForbidden)
	}
	return nil
}

// PublishToReceivers admits one Task-App-scoped targeted event.
func (c *appContext) PublishToReceivers(ctx context.Context, req model.TargetedPublishRequest) (model.TargetedPublishResult, error) {
	if err := c.requireTaskCapability(); err != nil {
		return model.TargetedPublishResult{}, err
	}
	if strings.TrimSpace(req.Event.AppID) != taskAppID {
		return model.TargetedPublishResult{}, fmt.Errorf("%w: a targeted Task event must belong to the Task App", ErrForbidden)
	}
	return c.svc.PublishToReceivers(ctx, req)
}

// IssueTaskParticipantGrant mints the immutable parent/child binding.
func (c *appContext) IssueTaskParticipantGrant(ctx context.Context, req model.TaskParticipantGrantRequest) (string, error) {
	if err := c.requireTaskCapability(); err != nil {
		return "", err
	}
	return c.svc.IssueTaskParticipantGrant(ctx, req)
}

// CloseTaskParticipantGrant closes the one Task message route.
func (c *appContext) CloseTaskParticipantGrant(ctx context.Context, grantID string) error {
	if err := c.requireTaskCapability(); err != nil {
		return err
	}
	return c.svc.CloseTaskParticipantGrant(ctx, grantID)
}

// SendTaskMessage admits one explicit-audience task message.
func (c *appContext) SendTaskMessage(ctx context.Context, req model.TaskMessageRequest) (model.TargetedPublishResult, error) {
	if err := c.requireTaskCapability(); err != nil {
		return model.TargetedPublishResult{}, err
	}
	return c.svc.SendTaskMessage(ctx, req)
}

// SendTaskControl attempts the one ephemeral cooperative-cancellation frame.
func (c *appContext) SendTaskControl(ctx context.Context, frame model.TaskControlFrame) error {
	if err := c.requireTaskCapability(); err != nil {
		return err
	}
	return c.svc.SendTaskControl(ctx, frame)
}

var _ model.TaskAppContext = (*appContext)(nil)
var _ model.TaskAppContext = (*toolCallScope)(nil)

func (t *toolCallScope) PublishToReceivers(ctx context.Context, req model.TargetedPublishRequest) (model.TargetedPublishResult, error) {
	if err := t.valid(ctx); err != nil {
		return model.TargetedPublishResult{}, err
	}
	return t.appContext.PublishToReceivers(ctx, req)
}

func (t *toolCallScope) IssueTaskParticipantGrant(ctx context.Context, req model.TaskParticipantGrantRequest) (string, error) {
	if err := t.valid(ctx); err != nil {
		return "", err
	}
	return t.appContext.IssueTaskParticipantGrant(ctx, req)
}

func (t *toolCallScope) CloseTaskParticipantGrant(ctx context.Context, grantID string) error {
	if err := t.valid(ctx); err != nil {
		return err
	}
	return t.appContext.CloseTaskParticipantGrant(ctx, grantID)
}

func (t *toolCallScope) SendTaskMessage(ctx context.Context, req model.TaskMessageRequest) (model.TargetedPublishResult, error) {
	if err := t.valid(ctx); err != nil {
		return model.TargetedPublishResult{}, err
	}
	return t.appContext.SendTaskMessage(ctx, req)
}

func (t *toolCallScope) SendTaskControl(ctx context.Context, frame model.TaskControlFrame) error {
	if err := t.valid(ctx); err != nil {
		return err
	}
	return t.appContext.SendTaskControl(ctx, frame)
}

func (c *appContext) AuthorizeTargetedAssignment(ctx context.Context, operationID string) (model.TargetedPublishResult, error) {
	if err := c.requireTaskCapability(); err != nil {
		return model.TargetedPublishResult{}, err
	}
	return c.svc.AuthorizeTargetedAssignment(ctx, operationID)
}

func (c *appContext) RejectTargetedAssignment(ctx context.Context, operationID, reason string) error {
	if err := c.requireTaskCapability(); err != nil {
		return err
	}
	return c.svc.RejectTargetedAssignment(ctx, operationID, reason)
}

func (t *toolCallScope) AuthorizeTargetedAssignment(ctx context.Context, operationID string) (model.TargetedPublishResult, error) {
	if err := t.valid(ctx); err != nil {
		return model.TargetedPublishResult{}, err
	}
	return t.appContext.AuthorizeTargetedAssignment(ctx, operationID)
}

func (t *toolCallScope) RejectTargetedAssignment(ctx context.Context, operationID, reason string) error {
	if err := t.valid(ctx); err != nil {
		return err
	}
	return t.appContext.RejectTargetedAssignment(ctx, operationID, reason)
}

// GrantTaskEventAudience stamps a legacy Task's retained history with its
// proven participants' audience.
func (c *appContext) GrantTaskEventAudience(ctx context.Context, req model.TaskHistoryAudienceRequest) error {
	if err := c.requireTaskCapability(); err != nil {
		return err
	}
	return c.svc.GrantTaskEventAudience(ctx, req)
}

func (t *toolCallScope) GrantTaskEventAudience(ctx context.Context, req model.TaskHistoryAudienceRequest) error {
	if err := t.valid(ctx); err != nil {
		return err
	}
	return t.appContext.GrantTaskEventAudience(ctx, req)
}

func (t *toolCallScope) DeliveryReceivers(ctx context.Context, dedupKey, receiptSubscriptionID string) ([]model.DeliveryLaunch, error) {
	if err := t.valid(ctx); err != nil {
		return nil, err
	}
	return t.appContext.DeliveryReceivers(ctx, dedupKey, receiptSubscriptionID)
}
