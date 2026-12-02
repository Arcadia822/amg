package main

import (
	"encoding/json"
	"time"
)

// JSON-RPC 2.0 types
type jsonrpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type jsonrpcResponse struct {
	JSONRPC string `json:"jsonrpc"`
	ID      any    `json:"id"`
	Result  any    `json:"result,omitempty"`
	Error   any    `json:"error,omitempty"`
}

type jsonrpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

// Runtime models matching AMG internal/model wire contracts
type RuntimeSpec struct {
	ID              string     `json:"id"`
	Name            string     `json:"name"`
	PluginID        string     `json:"plugin_id,omitempty"`
	Harnesses       []string   `json:"harnesses,omitempty"`
	Description     string     `json:"description,omitempty"`
	Enabled         bool       `json:"enabled"`
	Online          bool       `json:"online"`
	LastHeartbeatAt *time.Time `json:"last_heartbeat_at,omitempty"`
	Error           string     `json:"error,omitempty"`
}

type RuntimeStatusParams struct {
	RuntimeID string `json:"runtime_id"`
}

type RuntimeStatusResult struct {
	RuntimeID string `json:"runtime_id"`
	Online    bool   `json:"online"`
	State     string `json:"state"`
	Detail    string `json:"detail"`
}

type RuntimeEntry struct {
	Kind    string   `json:"kind"`
	URL     string   `json:"url,omitempty"`
	Command []string `json:"command,omitempty"`
}

type RuntimeSummary struct {
	Title string `json:"title,omitempty"`
	Body  string `json:"body,omitempty"`
}

type RuntimeEvent struct {
	ID         string         `json:"id"`
	AppID      string         `json:"app_id"`
	Type       string         `json:"type"`
	Channel    string         `json:"channel,omitempty"`
	Summary    RuntimeSummary `json:"summary"`
	ReceivedAt time.Time      `json:"received_at"`
}

type RuntimeCreateRequest struct {
	RequestID   string       `json:"request_id"`
	TriggerID   string       `json:"trigger_id"`
	Runtime     string       `json:"runtime"`
	Harness     string       `json:"harness"`
	Workspace   string       `json:"workspace"`
	Args        []string     `json:"args,omitempty"`
	Instruction string       `json:"instruction"`
	GatewayURL  string       `json:"gateway_url"`
	Event       RuntimeEvent `json:"event"`
}

const (
	RuntimeStatusCreated  = "created"
	RuntimeStatusRejected = "rejected"
	RuntimeStatusUnknown  = "unknown"

	// journalStateAttempt is the write-ahead state: it is recorded before any
	// native mutation of this request is dispatched.
	journalStateAttempt = "attempt"

	// journalStateDispatched marks the point of no return: it is committed
	// immediately before the session create is dispatched, and it is the only
	// authority that says a session may exist. A record that never reached this
	// mark owns no native session, so nothing native may ever be adopted into it.
	journalStateDispatched = "dispatched"
)

type RuntimeCreateResult struct {
	Status     string          `json:"status"`
	SessionRef string          `json:"session_ref,omitempty"`
	Entry      json.RawMessage `json:"entry,omitempty"`
	Error      string          `json:"error,omitempty"`
}

type RuntimeRequestStatusParams struct {
	RuntimeID string `json:"runtime_id"`
	RequestID string `json:"request_id"`
}

// JournalRecord is one 0600 write-ahead record of a Runtime session creation.
//
// The native identity it carries is exactly what the Tern CLI reported as JSON:
// the session id and the block id of the pane the launch command runs in. No
// identifier is ever derived, predicted or incremented here.
type JournalRecord struct {
	RequestID     string `json:"request_id"`
	TriggerID     string `json:"trigger_id"`
	RuntimeID     string `json:"runtime_id"`
	SessionName   string `json:"session_name"`
	DeployKey     string `json:"deploy_key,omitempty"`
	SharedSession bool   `json:"shared_session,omitempty"`
	Harness       string `json:"harness"`
	Workspace     string `json:"workspace"`

	NativeSessionID int64 `json:"native_session_id,omitempty"`
	NativeBlockID   int64 `json:"native_block_id,omitempty"`

	State      string          `json:"state"` // "attempt", "created", "rejected", "unknown"
	SessionRef string          `json:"session_ref,omitempty"`
	Entry      json.RawMessage `json:"entry,omitempty"`
	Error      string          `json:"error,omitempty"`

	InstructionSummary string    `json:"instruction_summary,omitempty"`
	CreatedAt          time.Time `json:"created_at"`
	UpdatedAt          time.Time `json:"updated_at"`
}
