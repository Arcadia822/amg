package outbox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/model"
)

// Gateway is the wire surface a flush replays: the operation receipt a caller
// asks before retrying, and Core's own amg_send tool call. Both carry the same
// session and operation identity, so the gateway can never mistake a retry for a
// new operation.
type Gateway interface {
	Receipt(ctx context.Context, sessionID, operationID string) (model.OperationReceipt, error)
	Send(ctx context.Context, sessionID, operationID string, payload json.RawMessage) (SendResult, error)
}

// SendResult is one accepted amg_send reply. EventID is the admitted event's
// stable identifier when the reply carried one; Admission keeps the reply bytes
// for reporting without re-encoding them.
type SendResult struct {
	EventID   string
	Admission json.RawMessage
}

// RejectionError reports an operation Core explicitly refused. The distinction
// from a transport failure is the whole retry policy: a rejection is terminal and
// stays visible, while a transport failure leaves the outcome unknown and is
// asked about again on the next explicit flush.
type RejectionError struct {
	Status  int
	Message string
}

func (e *RejectionError) Error() string {
	if strings.TrimSpace(e.Message) == "" {
		return fmt.Sprintf("core rejected the operation with HTTP %d", e.Status)
	}
	return fmt.Sprintf("core rejected the operation with HTTP %d: %s", e.Status, e.Message)
}

// HTTPGateway talks to one gateway over its existing HTTP surface. The token is
// the credential the caller holds now: it is read from the private file at flush
// time and never persisted in the queue.
type HTTPGateway struct {
	BaseURL string
	Token   string
	Client  *http.Client
}

var _ Gateway = (*HTTPGateway)(nil)

// Receipt asks Core whether this operation identity was admitted inside the
// retention window.
func (g *HTTPGateway) Receipt(ctx context.Context, sessionID, operationID string) (model.OperationReceipt, error) {
	body, err := g.do(ctx, http.MethodGet, "/api/v1/operations/receipt", nil, sessionID, operationID)
	if err != nil {
		return model.OperationReceipt{}, err
	}
	var receipt model.OperationReceipt
	if err := json.Unmarshal(body, &receipt); err != nil {
		return model.OperationReceipt{}, fmt.Errorf("invalid operation receipt from the gateway: %w", err)
	}
	return receipt, nil
}

// Send replays the queued amg_send call under its persistent operation identity.
func (g *HTTPGateway) Send(ctx context.Context, sessionID, operationID string, payload json.RawMessage) (SendResult, error) {
	body, err := g.do(ctx, http.MethodPost, "/api/v1/tools/"+SendTool, payload, sessionID, operationID)
	if err != nil {
		return SendResult{}, err
	}
	var admission struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(body, &admission)
	return SendResult{EventID: admission.ID, Admission: append(json.RawMessage(nil), body...)}, nil
}

func (g *HTTPGateway) do(ctx context.Context, method, path string, body []byte, sessionID, operationID string) ([]byte, error) {
	client := g.Client
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(g.BaseURL, "/")+path, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if strings.TrimSpace(sessionID) != "" {
		req.Header.Set("X-AMG-Session-ID", sessionID)
	}
	if strings.TrimSpace(operationID) != "" {
		req.Header.Set("Idempotency-Key", operationID)
	}
	if token := strings.TrimSpace(g.Token); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 300 {
		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			return nil, &RejectionError{Status: resp.StatusCode, Message: strings.TrimSpace(string(payload))}
		}
		return nil, fmt.Errorf("gateway returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(payload)))
	}
	return payload, nil
}

// Classify separates a terminal rejection from an outcome that is still unknown.
func Classify(err error) (*RejectionError, bool) {
	var rejection *RejectionError
	if errors.As(err, &rejection) {
		return rejection, true
	}
	return nil, false
}
