package host

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/pkg/model"
)

const (
	// maxHostCreates bounds this host's concurrent creation handlers and
	// maxHostQueries bounds its concurrent status/query handlers. They are
	// separate so a saturated creation backlog never starves a status probe, the
	// same split the Hub enforces on its own pending quotas. A frame that
	// arrives at the bound is answered with an error instead of being dropped.
	maxHostCreates = 64
	maxHostQueries = 64
	// streamStallTimeout ends a session whose stream delivered no line for three
	// heartbeat intervals.
	streamStallTimeout = 45 * time.Second
	resultPostAttempts = 3
)

// errFatal marks a failure that a retry cannot fix: a rejected declaration, an
// unsupported protocol, or an invalid Hub identity.
var errFatal = errors.New("unrecoverable host transport error")

// Binding is one exported runtime and the local backend that serves it.
type Binding struct {
	Spec    model.RuntimeSpec
	Runtime runtime.PluginRuntime
}

// SelectBindings filters the declared local export view to exactly the runtime
// ids the operator named. A named id no local plugin declares is a
// configuration error, not a silently missing target.
func SelectBindings(export []string, declared map[string]Binding) (map[string]Binding, error) {
	out := make(map[string]Binding, len(export))
	for _, id := range export {
		b, ok := declared[id]
		if !ok {
			return nil, fmt.Errorf("export_runtimes names %q, but no enabled local plugin declares it", id)
		}
		out[id] = b
	}
	return out, nil
}

// ClientOptions is one running outbound host.
type ClientOptions struct {
	HubURL   string
	HostID   string
	Token    string
	Bindings map[string]Binding
	Entries  map[string]EntryTemplate
}

// Client is one outbound host: it registers its exported runtimes whole, consumes
// the Hub's command stream, and posts results back. It never serves an inbound
// connection and never runs a Harness itself.
type Client struct {
	hubURL      string
	hostID      string
	token       string
	bindings    map[string]Binding
	entries     map[string]EntryTemplate
	http        *http.Client
	createSlots chan struct{}
	querySlots  chan struct{}
}

// NewClient builds one host client. The Hub URL is the address this host
// reaches, never the Hub's own bind address.
func NewClient(opts ClientOptions) (*Client, error) {
	hubURL, err := NormalizeHubURL(opts.HubURL)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(opts.HostID) == "" {
		return nil, errors.New("host client requires a host id")
	}
	if len(opts.Bindings) == 0 {
		return nil, errors.New("host client requires at least one exported runtime")
	}
	for id := range opts.Bindings {
		if strings.TrimSpace(id) == "" {
			return nil, errors.New("a binding has an empty runtime id")
		}
	}
	return &Client{
		hubURL:      hubURL,
		hostID:      opts.HostID,
		token:       strings.TrimSpace(opts.Token),
		bindings:    opts.Bindings,
		entries:     opts.Entries,
		http:        &http.Client{},
		createSlots: make(chan struct{}, maxHostCreates),
		querySlots:  make(chan struct{}, maxHostQueries),
	}, nil
}

func (c *Client) setAuthHeader(req *http.Request) {
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
}

// Run keeps one host registered and streaming until ctx ends. A transport
// failure re-registers explicitly; a rejected declaration ends the process
// because retrying would only repeat the same refusal.
func (c *Client) Run(ctx context.Context) error {
	if err := c.verifyHub(ctx); err != nil {
		return fmt.Errorf("%w: %v", errFatal, err)
	}
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return nil
		}
		err := c.session(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			var fatal wrappedFatal
			if errors.As(err, &fatal) || errors.Is(err, errFatal) {
				return err
			}
			fmt.Fprintf(os.Stderr, "host %s: %v; re-registering in %s\n", c.hostID, err, backoff)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

type wrappedFatal struct{ err error }

func (w wrappedFatal) Error() string { return w.err.Error() }
func (w wrappedFatal) Unwrap() error { return errFatal }

// verifyHub confirms the configured URL is an AMG gateway speaking a compatible
// protocol before this host publishes anything.
func (c *Client) verifyHub(ctx context.Context) error {
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, c.hubURL+"/api/v1/hello", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("Hub %s is not reachable: %w", c.hubURL, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("Hub %s answered /api/v1/hello with HTTP %d", c.hubURL, resp.StatusCode)
	}
	var hello struct {
		Name     string `json:"name"`
		Version  string `json:"version"`
		Protocol string `json:"protocol"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&hello); err != nil {
		return fmt.Errorf("Hub %s returned an invalid hello response: %w", c.hubURL, err)
	}
	if hello.Name != "amg" {
		return fmt.Errorf("Hub %s does not identify as an AMG gateway (name %q)", c.hubURL, hello.Name)
	}
	protocol, err := strconv.Atoi(hello.Protocol)
	if err != nil || protocol < model.HostTransportVersion {
		return fmt.Errorf("Hub %s speaks protocol %q, this host needs %d", c.hubURL, hello.Protocol, model.HostTransportVersion)
	}
	return nil
}

// session registers once, consumes one command stream, and ends on any stream
// or generation failure. In-flight plugin work keeps running after the stream
// ends; only the transport is rebuilt.
func (c *Client) session(ctx context.Context) error {
	generation, err := c.register(ctx)
	if err != nil {
		if errors.Is(err, errHostAlreadyConnected) {
			return err
		}
		return wrappedFatal{err: err}
	}

	sessCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	streamURL := fmt.Sprintf("%s/api/v1/hosts/%s/commands?generation=%d", c.hubURL, url.PathEscape(c.hostID), generation)
	req, err := http.NewRequestWithContext(sessCtx, http.MethodGet, streamURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	c.setAuthHeader(req)
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("open command stream: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("command stream refused with HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var lastLine atomic.Int64
	lastLine.Store(time.Now().UnixNano())
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-sessCtx.Done():
				return
			case <-ticker.C:
				if time.Since(time.Unix(0, lastLine.Load())) > streamStallTimeout {
					cancel()
					return
				}
			}
		}
	}()

	reader := bufio.NewReaderSize(resp.Body, 64*1024)
	var event string
	var data []byte
	for {
		line, rerr := reader.ReadString('\n')
		if rerr != nil {
			if sessCtx.Err() != nil {
				return sessCtx.Err()
			}
			return fmt.Errorf("command stream ended: %w", rerr)
		}
		lastLine.Store(time.Now().UnixNano())
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			if event != "" || data != nil {
				if err := c.onEvent(ctx, generation, event, data); err != nil {
					return err
				}
			}
			event, data = "", nil
			continue
		}
		switch {
		case strings.HasPrefix(line, ":"):
			// A heartbeat comment only proves the stream is alive; it never
			// means a Runtime is online.
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			data = append(data, strings.TrimSpace(strings.TrimPrefix(line, "data:"))...)
		case strings.HasPrefix(line, "id:"):
			return wrappedFatal{err: errors.New("Hub sent an SSE id; this command stream is not resumable")}
		}
	}
}

func (c *Client) onEvent(ctx context.Context, generation int64, event string, data []byte) error {
	switch event {
	case "ready":
		var ready model.HostReady
		if err := json.Unmarshal(data, &ready); err != nil {
			return wrappedFatal{err: fmt.Errorf("invalid ready frame: %w", err)}
		}
		if ready.Version != model.HostTransportVersion || ready.Generation != generation {
			return wrappedFatal{err: fmt.Errorf("ready frame names version %d generation %d, expected %d/%d", ready.Version, ready.Generation, model.HostTransportVersion, generation)}
		}
		fmt.Fprintf(os.Stderr, "amg host %s ready (generation %d), exporting %d runtime(s)\n", c.hostID, generation, len(c.bindings))
	case "rpc":
		var frame model.HostCommandFrame
		if err := json.Unmarshal(data, &frame); err != nil {
			fmt.Fprintf(os.Stderr, "host %s: dropping invalid command frame: %v\n", c.hostID, err)
			return nil
		}
		if frame.Generation != generation {
			// A command from an older generation is never executed.
			return nil
		}
		c.dispatch(ctx, generation, frame.RPC)
	}
	return nil
}

func (c *Client) dispatch(ctx context.Context, generation int64, rpc model.HostRPC) {
	slots := c.querySlots
	if rpc.Method == "runtime.create_session" {
		slots = c.createSlots
	}
	select {
	case slots <- struct{}{}:
		go func() {
			defer func() { <-slots }()
			c.handle(ctx, generation, rpc)
		}()
	default:
		go c.post(ctx, generation, model.HostRPC{
			JSONRPC: "2.0",
			ID:      rpc.ID,
			Error:   &model.HostRPCError{Code: -32000, Message: "host is at its in-flight RPC bound; the command was not run"},
		})
	}
}

func (c *Client) handle(ctx context.Context, generation int64, rpc model.HostRPC) {
	resp := model.HostRPC{JSONRPC: "2.0", ID: rpc.ID}
	if !model.HostRPCMethods[rpc.Method] {
		resp.Error = &model.HostRPCError{Code: -32601, Message: "method not found: " + rpc.Method}
		c.post(ctx, generation, resp)
		return
	}
	switch rpc.Method {
	case "runtime.status":
		var params struct {
			RuntimeID string `json:"runtime_id"`
		}
		if err := json.Unmarshal(rpc.Params, &params); err != nil {
			resp.Error = &model.HostRPCError{Code: -32602, Message: "invalid params: " + err.Error()}
			break
		}
		binding, ok := c.bindings[params.RuntimeID]
		if !ok {
			resp.Error = &model.HostRPCError{Code: -32602, Message: fmt.Sprintf("runtime %q is not exported by this host", params.RuntimeID)}
			break
		}
		spec := binding.Runtime.RuntimeStatus(ctx, binding.Spec)
		raw, err := json.Marshal(spec)
		if err != nil {
			resp.Error = &model.HostRPCError{Code: -32000, Message: err.Error()}
			break
		}
		resp.Result = raw

	case "runtime.create_session":
		var req model.RuntimeCreateRequest
		if err := json.Unmarshal(rpc.Params, &req); err != nil {
			resp.Error = &model.HostRPCError{Code: -32602, Message: "invalid params: " + err.Error()}
			break
		}
		binding, ok := c.bindings[req.Runtime]
		if !ok {
			resp.Error = &model.HostRPCError{Code: -32602, Message: fmt.Sprintf("runtime %q is not exported by this host", req.Runtime)}
			break
		}
		// The Hub's own bind address is not the address a remote target reaches.
		// Only the delivery copy is rewritten: the frozen target, workspace,
		// args and instruction are untouched.
		req.GatewayURL = c.hubURL
		result, err := binding.Runtime.CreateRuntimeSession(ctx, req)
		if err != nil {
			resp.Error = &model.HostRPCError{Code: -32000, Message: err.Error()}
			break
		}
		if tmpl, ok := c.entries[req.Runtime]; ok {
			entry, eerr := renderEntry(tmpl, result.SessionRef)
			if eerr != nil {
				resp.Error = &model.HostRPCError{Code: -32000, Message: eerr.Error()}
				break
			}
			result.Entry = entry
		}
		raw, err := json.Marshal(result)
		if err != nil {
			resp.Error = &model.HostRPCError{Code: -32000, Message: err.Error()}
			break
		}
		resp.Result = raw

	case "runtime.request_status":
		var params struct {
			RuntimeID string `json:"runtime_id"`
			RequestID string `json:"request_id"`
		}
		if err := json.Unmarshal(rpc.Params, &params); err != nil {
			resp.Error = &model.HostRPCError{Code: -32602, Message: "invalid params: " + err.Error()}
			break
		}
		binding, ok := c.bindings[params.RuntimeID]
		if !ok {
			resp.Error = &model.HostRPCError{Code: -32602, Message: fmt.Sprintf("runtime %q is not exported by this host", params.RuntimeID)}
			break
		}
		result, err := binding.Runtime.RuntimeRequestStatus(ctx, binding.Spec, params.RequestID)
		if err != nil {
			resp.Error = &model.HostRPCError{Code: -32000, Message: err.Error()}
			break
		}
		raw, err := json.Marshal(result)
		if err != nil {
			resp.Error = &model.HostRPCError{Code: -32000, Message: err.Error()}
			break
		}
		resp.Result = raw
	}
	c.post(ctx, generation, resp)
}

// post delivers one answer. A result post is idempotent on the Hub, so a bounded
// retry is safe; a result for a generation the Hub already dropped is never
// retried.
func (c *Client) post(ctx context.Context, generation int64, rpc model.HostRPC) {
	frame := model.HostResultFrame{Generation: generation, RPC: rpc}
	raw, err := json.Marshal(frame)
	if err != nil {
		return
	}
	endpoint := fmt.Sprintf("%s/api/v1/hosts/%s/results", c.hubURL, url.PathEscape(c.hostID))
	for attempt := range resultPostAttempts {
		if ctx.Err() != nil {
			return
		}
		reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		req, rerr := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, bytes.NewReader(raw))
		if rerr == nil {
			req.Header.Set("Content-Type", "application/json")
			c.setAuthHeader(req)
			resp, derr := c.http.Do(req)
			if derr == nil {
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
				_ = resp.Body.Close()
				if resp.StatusCode < 300 {
					cancel()
					return
				}
				if resp.StatusCode == http.StatusConflict {
					// The generation is gone: this answer can never be matched.
					cancel()
					return
				}
			}
		}
		cancel()
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Duration(attempt+1) * 300 * time.Millisecond):
		}
	}
	fmt.Fprintf(os.Stderr, "host %s: result for rpc %d could not be posted; the Hub keeps its original outcome\n", c.hostID, rpc.ID)
}

// register presents the whole batch. A conflict is fatal: retrying the same
// declaration cannot resolve an id another owner holds.
func (c *Client) register(ctx context.Context) (int64, error) {
	specs := make([]model.RuntimeSpec, 0, len(c.bindings))
	for _, b := range c.bindings {
		specs = append(specs, b.Spec)
	}
	reg := model.HostRegistration{Version: model.HostTransportVersion, HostID: c.hostID, Runtimes: specs}
	raw, err := json.Marshal(reg)
	if err != nil {
		return 0, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, c.hubURL+"/api/v1/hosts/register", bytes.NewReader(raw))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	c.setAuthHeader(req)
	resp, err := c.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("register host: %w", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		msg := strings.TrimSpace(string(body))
		if resp.StatusCode == http.StatusConflict && strings.Contains(msg, "host_already_connected") {
			return 0, errHostAlreadyConnected
		}
		return 0, fmt.Errorf("registration refused with HTTP %d: %s", resp.StatusCode, msg)
	}
	var result model.HostRegistrationResult
	if err := json.Unmarshal(body, &result); err != nil {
		return 0, fmt.Errorf("invalid registration response: %w", err)
	}
	if result.Version != model.HostTransportVersion || result.Generation == 0 {
		return 0, fmt.Errorf("registration response names version %d generation %d", result.Version, result.Generation)
	}
	return result.Generation, nil
}

// errHostAlreadyConnected mirrors the Hub's error so the client can retry a
// registration whose previous stream the Hub has not yet observed ending.
var errHostAlreadyConnected = errors.New("host_already_connected")

// renderEntry builds the user-side entry from the operator's template.
func renderEntry(tmpl EntryTemplate, sessionRef string) (json.RawMessage, error) {
	substitute := func(s string) string { return strings.ReplaceAll(s, "{session}", sessionRef) }
	entry := model.RuntimeEntry{Kind: tmpl.Kind}
	switch tmpl.Kind {
	case "url":
		entry.URL = substitute(tmpl.URL)
	case "command":
		entry.Command = make([]string, len(tmpl.Command))
		for i, arg := range tmpl.Command {
			entry.Command[i] = substitute(arg)
		}
	default:
		return nil, fmt.Errorf("entry for this runtime has invalid kind %q", tmpl.Kind)
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return nil, err
	}
	if err := model.ValidateRuntimeEntry(raw); err != nil {
		return nil, fmt.Errorf("configured user entry is invalid for session %q: %w", sessionRef, err)
	}
	return raw, nil
}
