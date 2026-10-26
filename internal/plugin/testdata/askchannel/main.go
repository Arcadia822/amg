// Command askchannel is the local owned channel App behind the FAC-42 ask
// acceptance tests and smoke run. It speaks the gateway's stdio JSON-RPC
// protocol directly - no SDK - and fakes its platform transport on disk in a
// control directory named by ASKCHANNEL_DIR, so a test can observe every
// received question and release the human answer at an exact moment.
//
// The target of a question selects the fake platform behavior:
//
//	answer         receipt now, publish the answer once go_<n> appears
//	silent         receipt now, never answer
//	refuse         definitive error refusal (not dispatched)
//	refuse-sent    error refusal that reports the question dispatched
//	die            exit without answering, after recording the question
//	no-id          receipt without a platform message id
//	answer-wrong   like answer, but the answer carries a foreign correlation id
//
// n is the 1-based sequence of the question in this process.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

const answerType = "askchannel.answer"

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *int64          `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

type hostConn struct {
	out     *bufio.Writer
	mu      sync.Mutex
	nextID  int64
	pending map[int64]chan request
	scopes  map[string]string
}

func (c *hostConn) write(v any) error {
	raw, err := json.Marshal(v)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, err := c.out.Write(append(raw, '\n')); err != nil {
		return err
	}
	return c.out.Flush()
}

func (c *hostConn) respond(id int64, result any, rpcErr *rpcError) error {
	msg := map[string]any{"jsonrpc": "2.0", "id": id}
	if rpcErr != nil {
		msg["error"] = rpcErr
	} else {
		msg["result"] = result
	}
	return c.write(msg)
}

// call sends one plugin-initiated request and waits for its single response.
func (c *hostConn) call(method string, params any) (request, error) {
	raw, err := json.Marshal(params)
	if err != nil {
		return request{}, err
	}
	c.mu.Lock()
	c.nextID++
	id := c.nextID
	wait := make(chan request, 1)
	c.pending[id] = wait
	c.mu.Unlock()
	if err := c.write(map[string]any{
		"jsonrpc": "2.0", "id": id, "method": method, "params": json.RawMessage(raw),
	}); err != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return request{}, err
	}
	resp := <-wait
	if resp.Error != nil {
		return resp, fmt.Errorf("%s: %s", method, resp.Error.Message)
	}
	return resp, nil
}

func controlDir() (string, error) {
	dir := strings.TrimSpace(os.Getenv("ASKCHANNEL_DIR"))
	if dir == "" {
		return "", fmt.Errorf("ASKCHANNEL_DIR is not set")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	return dir, nil
}

// sequence numbers each received question from the recorded asked files, so a
// restarted process continues where the previous one stopped.
func (dir *controlDirPath) sequence() int {
	matches, _ := filepath.Glob(filepath.Join(dir.path, "asked_*.json"))
	return len(matches) + 1
}

type controlDirPath struct{ path string }

func (dir *controlDirPath) write(name string, value any) error {
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(dir.path, name), raw, 0o644)
}

func (dir *controlDirPath) await(name string, stop <-chan struct{}) bool {
	path := filepath.Join(dir.path, name)
	for {
		if _, err := os.Stat(path); err == nil {
			return true
		}
		select {
		case <-stop:
			return false
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func main() {
	dir, err := controlDir()
	if err != nil {
		fmt.Fprintln(os.Stderr, "askchannel:", err)
		os.Exit(2)
	}
	ctl := &controlDirPath{path: dir}
	conn := &hostConn{
		out:     bufio.NewWriter(os.Stdout),
		pending: map[int64]chan request{},
		scopes:  map[string]string{},
	}
	stop := make(chan struct{})
	defer close(stop)

	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(strings.TrimSpace(string(line))) == 0 {
			continue
		}
		var msg request
		if err := json.Unmarshal(line, &msg); err != nil {
			continue
		}
		switch {
		case msg.Method != "":
			// A request or a notification from the gateway.
			if msg.ID == nil {
				continue
			}
			handleHost(conn, ctl, stop, msg)
		case msg.ID != nil:
			// A response to one of our own requests.
			conn.mu.Lock()
			wait := conn.pending[*msg.ID]
			delete(conn.pending, *msg.ID)
			conn.mu.Unlock()
			if wait != nil {
				wait <- msg
			}
		}
	}
}

func handleHost(conn *hostConn, ctl *controlDirPath, stop chan struct{}, msg request) {
	switch msg.Method {
	case "initialize":
		_ = conn.respond(*msg.ID, map[string]any{
			"protocol_version": 1,
			"capabilities":     map[string]any{"cancel": false},
		}, nil)
	case "ctx.activate":
		var params struct {
			AppID   string `json:"app_id"`
			ScopeID string `json:"scope_id"`
		}
		_ = json.Unmarshal(msg.Params, &params)
		conn.mu.Lock()
		conn.scopes[params.AppID] = params.ScopeID
		conn.mu.Unlock()
		_ = conn.respond(*msg.ID, map[string]any{}, nil)
	case "normalize":
		// Admission asks the owning plugin to refine the event; this fake
		// transport keeps the answer exactly as published.
		var params map[string]json.RawMessage
		_ = json.Unmarshal(msg.Params, &params)
		_ = conn.respond(*msg.ID, map[string]any{"event": json.RawMessage(params["event"])}, nil)
	case "ask":
		handleAsk(conn, ctl, stop, msg)
	case "shutdown":
		_ = conn.respond(*msg.ID, map[string]any{}, nil)
		os.Exit(0)
	default:
		_ = conn.respond(*msg.ID, nil, &rpcError{Code: -32601, Message: "method not found"})
	}
}

// handleAsk records the question before anything else: a process that dies
// right after recording still proves the question reached the channel.
func handleAsk(conn *hostConn, ctl *controlDirPath, stop chan struct{}, msg request) {
	var params struct {
		AppID   string `json:"app_id"`
		Caller  string `json:"caller"`
		Request struct {
			CorrelationID string           `json:"correlation_id"`
			Target        string           `json:"target"`
			Question      string           `json:"question"`
			Options       []map[string]any `json:"options"`
			Deadline      *time.Time       `json:"deadline"`
		} `json:"request"`
	}
	if err := json.Unmarshal(msg.Params, &params); err != nil {
		_ = conn.respond(*msg.ID, nil, &rpcError{Code: -32602, Message: "invalid ask params"})
		return
	}
	n := ctl.sequence()
	mode := params.Request.Target
	if idx := strings.Index(mode, "|"); idx >= 0 {
		mode = mode[:idx]
	}
	record := map[string]any{
		"sequence":    n,
		"mode":        mode,
		"ask":         params,
		"received_at": time.Now().UTC(),
	}
	if err := ctl.write(fmt.Sprintf("asked_%d.json", n), record); err != nil {
		_ = conn.respond(*msg.ID, nil, &rpcError{Code: -32603, Message: "cannot record the question"})
		return
	}

	switch mode {
	case "die":
		os.Exit(1)
	case "refuse":
		_ = conn.respond(*msg.ID, nil, &rpcError{
			Code:    -32099,
			Message: "platform refused the question",
			Data:    map[string]any{"code": "refused", "message": "platform refused the question"},
		})
	case "refuse-sent":
		_ = conn.respond(*msg.ID, nil, &rpcError{
			Code:    -32099,
			Message: "platform connection lost after handing over the question",
			Data: map[string]any{
				"code":       "platform_lost",
				"message":    "platform connection lost after handing over the question",
				"dispatched": true,
			},
		})
		// The failure may still have reached the platform, so a late human
		// answer is possible and must be releasable here as well.
		go publishOnSignal(conn, ctl, stop, params.Request.CorrelationID, n, false)
	case "no-id":
		_ = conn.respond(*msg.ID, map[string]any{
			"receipt": map[string]any{"message_id": "", "sent_at": time.Now().UTC()},
		}, nil)
	case "answer":
		receipt(conn, *msg.ID, n)
		go publishOnSignal(conn, ctl, stop, params.Request.CorrelationID, n, false)
	case "answer-wrong":
		receipt(conn, *msg.ID, n)
		go publishOnSignal(conn, ctl, stop, "cor_foreign_"+fmt.Sprint(n), n, true)
	case "silent":
		receipt(conn, *msg.ID, n)
	case "hang":
		// The platform never answers the send. The gateway's own send timeout
		// decides the outcome, and that outcome must never be re-sent.
	default:
		_ = conn.respond(*msg.ID, nil, &rpcError{Code: -32602, Message: fmt.Sprintf("unknown target mode %q", mode)})
	}
}

func receipt(conn *hostConn, id int64, n int) {
	_ = conn.respond(id, map[string]any{
		"receipt": map[string]any{
			"message_id": fmt.Sprintf("pm_%d", n),
			"sent_at":    time.Now().UTC(),
		},
	}, nil)
}

// publishOnSignal releases the human's answer when the test writes go_<n>.
// The answer travels as an ordinary event of this App on the bound background
// scope, carrying the correlation id Core minted for the question.
func publishOnSignal(conn *hostConn, ctl *controlDirPath, stop chan struct{}, correlationID string, n int, foreign bool) {
	if !ctl.await(fmt.Sprintf("go_%d", n), stop) {
		return
	}
	conn.mu.Lock()
	scope := conn.scopes["askchannel"]
	conn.mu.Unlock()
	event := map[string]any{
		"app_id":         "askchannel",
		"type":           answerType,
		"correlation_id": correlationID,
		"occurred_at":    time.Now().UTC(),
		"data":           map[string]any{"answer": "yes", "sequence": n, "foreign": foreign},
	}
	resp, err := conn.call("ctx.publish", map[string]any{
		"scope_id": scope,
		"app_id":   "askchannel",
		"input":    event,
	})
	if err != nil {
		_ = ctl.write(fmt.Sprintf("answer_%d_error.json", n), map[string]any{"error": err.Error()})
		return
	}
	var accepted map[string]any
	_ = json.Unmarshal(resp.Result, &accepted)
	_ = ctl.write(fmt.Sprintf("answer_%d.json", n), map[string]any{
		"correlation_id": correlationID,
		"event":          accepted,
	})
}
