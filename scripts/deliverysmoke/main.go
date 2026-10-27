// Command deliverysmoke is the isolated gateway proof for FAC-41: it starts the
// real bin/amg serve binary, registers real sessions, publishes real events and
// observes the delivery windows through the public HTTP surface. New-session
// windows are served by an observable stdio runtime provider (this same binary in
// --provider mode) that records every creation request, so one window's one wake
// and one budget charge are counted rather than inferred.
//
// Every observation prints a JSON line; any failed expectation exits non-zero.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	runtimeID      = "fac41-proof-runtime"
	pluginID       = "fac41_proof_runtime"
	appID          = "github"
	proofWindow    = 3 * time.Second
	restartWindow  = 5 * time.Second
	createTimeout  = 15 * time.Second
	providerResult = `{"kind":"command","command":["true"]}`
)

func main() {
	providerJournal := ""
	bin := flag.String("gateway-bin", "./bin/amg", "gateway binary built by make build")
	repo := flag.String("repo", ".", "repository root that owns web/ and .amg/logs")
	evidence := flag.String("evidence-dir", "", "evidence directory (default <repo>/.amg/logs/delivery-smoke)")
	flag.StringVar(&providerJournal, "provider", "", "internal: run as the observable runtime provider, appending creations to this journal")
	flag.Parse()
	if providerJournal != "" {
		runProvider(providerJournal)
		return
	}

	repoPath, err := filepath.Abs(*repo)
	if err != nil {
		fatal("resolve repo: %v", err)
	}
	binPath, err := filepath.Abs(*bin)
	if err != nil {
		fatal("resolve gateway binary: %v", err)
	}
	if _, err := os.Stat(binPath); err != nil {
		fatal("gateway binary %s is unavailable; run make build first: %v", binPath, err)
	}
	evidencePath := *evidence
	if evidencePath == "" {
		evidencePath = filepath.Join(repoPath, ".amg", "logs", "delivery-smoke")
	}
	// The plugin process runs in its own base directory, so every path handed to
	// it must be absolute or the journal would land somewhere else.
	evidencePath, err = filepath.Abs(evidencePath)
	if err != nil {
		fatal("resolve evidence dir: %v", err)
	}
	if err := os.MkdirAll(evidencePath, 0o755); err != nil {
		fatal("create evidence dir: %v", err)
	}

	h := &harness{
		bin:      binPath,
		repo:     repoPath,
		evidence: evidencePath,
		client:   &http.Client{Timeout: 30 * time.Second},
	}
	if err := h.run(); err != nil {
		h.result(false, "delivery.harness", err.Error())
	}
	fmt.Printf("\nfac-41 delivery proof: %d pass / %d fail\n", h.passes, h.failures)
	h.writeSummary()
	if h.failures > 0 {
		os.Exit(1)
	}
}

func fatal(format string, args ...any) {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	os.Exit(1)
}

// runProvider is the observable Runtime side: it answers the plugin protocol and
// appends every creation request to its journal before answering created.
func runProvider(journal string) {
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64*1024), 8<<20)
	writer := bufio.NewWriter(os.Stdout)
	defer writer.Flush()
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var req rpcRequest
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			continue
		}
		result, stop, rpcErr := answer(req)
		resp := rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: result, Error: rpcErr}
		frame, err := json.Marshal(resp)
		if err != nil {
			continue
		}
		if _, err := writer.Write(append(frame, '\n')); err != nil {
			return
		}
		writer.Flush()
		if stop {
			return
		}
	}
}

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      int64           `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
}

type rpcResponse struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      int64     `json:"id"`
	Result  any       `json:"result,omitempty"`
	Error   *rpcError `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type createRequest struct {
	RequestID   string `json:"request_id"`
	TriggerID   string `json:"trigger_id"`
	Runtime     string `json:"runtime"`
	Harness     string `json:"harness"`
	Workspace   string `json:"workspace"`
	Instruction string `json:"instruction"`
}

type createResult struct {
	Status     string          `json:"status"`
	SessionRef string          `json:"session_ref,omitempty"`
	Entry      json.RawMessage `json:"entry,omitempty"`
}

func answer(req rpcRequest) (any, bool, *rpcError) {
	switch req.Method {
	case "initialize":
		return map[string]any{"protocol_version": 1, "plugin_id": pluginID}, false, nil
	case "apps", "runtimes":
		return []any{}, false, nil
	case "runtime.status":
		var p struct {
			RuntimeID string `json:"runtime_id"`
		}
		_ = json.Unmarshal(req.Params, &p)
		return map[string]any{"runtime_id": p.RuntimeID, "online": true, "state": "ready", "detail": "fac-41 observable provider"}, false, nil
	case "runtime.create_session":
		var create createRequest
		if err := json.Unmarshal(req.Params, &create); err != nil {
			return nil, false, &rpcError{Code: -32602, Message: err.Error()}
		}
		appendJournal(create)
		return createResult{
			Status:     "created",
			SessionRef: "proof://session/" + create.RequestID,
			Entry:      json.RawMessage(providerResult),
		}, false, nil
	case "runtime.request_status":
		var p struct {
			RequestID string `json:"request_id"`
		}
		_ = json.Unmarshal(req.Params, &p)
		return createResult{
			Status:     "created",
			SessionRef: "proof://session/" + p.RequestID,
			Entry:      json.RawMessage(providerResult),
		}, false, nil
	case "shutdown":
		return map[string]any{"ok": true}, true, nil
	default:
		return nil, false, &rpcError{Code: -32601, Message: "unsupported method " + req.Method}
	}
}

func appendJournal(create createRequest) {
	path := os.Getenv("AMG_FAC41_JOURNAL")
	if path == "" {
		return
	}
	line, err := json.Marshal(map[string]any{"at": time.Now().UTC(), "request": create})
	if err != nil {
		return
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	_, _ = f.Write(append(line, '\n'))
	_ = f.Close()
}

type harness struct {
	bin      string
	repo     string
	evidence string
	journal  string
	client   *http.Client
	g        *gateway

	passes   int
	failures int
}

func (h *harness) result(ok bool, name, detail string) {
	event := "pass"
	if !ok {
		event = "fail"
		h.failures++
	} else {
		h.passes++
	}
	line, _ := json.Marshal(map[string]any{"event": event, "name": name, "detail": detail})
	fmt.Println(string(line))
}

func (h *harness) check(name string, ok bool, detail string) bool {
	h.result(ok, name, detail)
	return ok
}

func (h *harness) run() error {
	dataDir, err := os.MkdirTemp("", "amg-fac41-proof-*")
	if err != nil {
		return fmt.Errorf("create data dir: %w", err)
	}
	defer os.RemoveAll(dataDir)
	h.journal = filepath.Join(h.evidence, "runtime-creations.jsonl")
	_ = os.Remove(h.journal)

	pluginDir := filepath.Join(dataDir, "provider")
	if err := os.MkdirAll(pluginDir, 0o755); err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return fmt.Errorf("resolve harness executable: %w", err)
	}
	manifest := map[string]any{
		"id":               pluginID,
		"name":             "FAC-41 Observable Runtime",
		"version":          "1.0.0",
		"protocol_version": 1,
		"command":          exe,
		"args":             []string{"--provider", h.journal},
		"env":              map[string]string{"AMG_FAC41_JOURNAL": h.journal},
		"apps":             []any{},
		"behaviors":        []any{},
		"runtimes": []any{
			map[string]any{"id": runtimeID, "name": "FAC-41 Proof Runtime", "harnesses": []string{"omp"}},
		},
	}
	manifestPath := filepath.Join(pluginDir, "plugin.json")
	rawManifest, _ := json.Marshal(manifest)
	if err := os.WriteFile(manifestPath, rawManifest, 0o644); err != nil {
		return err
	}
	configPath := filepath.Join(dataDir, "amg.json")
	rawConfig, _ := json.Marshal(map[string]any{"plugins": []any{map[string]any{"path": manifestPath}}})
	if err := os.WriteFile(configPath, rawConfig, 0o644); err != nil {
		return err
	}

	if err := h.startGateway(dataDir, configPath, "phase1"); err != nil {
		return err
	}
	h.scenarioWindow()
	h.scenarioNewSessionBudget()
	h.scenarioDND()
	h.scenarioCancelAndEnd()
	restartIDs, restartSub, restartOwner := h.prepareRestart()
	if err := h.stopGateway(); err != nil {
		return err
	}
	// The window comes due with no gateway running, which is the downtime the
	// restart reconciliation must finish exactly once.
	time.Sleep(restartWindow + 1500*time.Millisecond)

	if err := h.startGateway(dataDir, configPath, "phase2"); err != nil {
		return err
	}
	h.verifyRestart(restartOwner, restartSub, restartIDs)
	if err := h.stopGateway(); err != nil {
		return err
	}
	if err := h.startGateway(dataDir, configPath, "phase3"); err != nil {
		return err
	}
	time.Sleep(2500 * time.Millisecond)
	h.verifyNoSecondDelivery(restartIDs)
	if err := h.stopGateway(); err != nil {
		return err
	}

	// One window added three events, the budget window added two and the restart
	// window added two; the DND and cancelled windows must never reach the Runtime.
	if creates := h.creates(); len(creates) != 1 {
		h.check("delivery.runtime_creations_exactly_one", false, fmt.Sprintf("expected one Runtime create for the dispatched new-session window, got %d", len(creates)))
	} else {
		h.check("delivery.runtime_creations_exactly_one", true, "one Runtime create for the whole run")
	}
	return nil
}

func (h *harness) scenarioWindow() []string {
	h.registerSession("sess_fac41_window")
	h.createSubscription(map[string]any{
		"id": "sub_fac41_window", "owner_id": "sess_fac41_window", "app": appID, "mode": "in-session",
		"filters": []any{}, "enable-notify": true,
		"delivery-policy": map[string]any{"window-seconds": int(proofWindow / time.Second)},
	})
	g := h.g
	wait := make(chan *notification, 1)
	go func() {
		status, body, err := g.tool("sess_fac41_window", "amg_wait", map[string]any{"timeout_ms": 15000})
		if err != nil || status != http.StatusOK || len(bytes.TrimSpace(body)) == 0 || string(bytes.TrimSpace(body)) == "null" {
			wait <- nil
			return
		}
		var n notification
		if err := json.Unmarshal(body, &n); err != nil {
			wait <- nil
			return
		}
		wait <- &n
	}()

	alignWindow(proofWindow)
	ids := h.publishEvents(3, "window")
	time.Sleep(400 * time.Millisecond)
	if n := h.notificationCount("sess_fac41_window"); n != 0 {
		h.check("delivery.window_no_wake_at_admission", false, fmt.Sprintf("admission created %d notifications before the window ended", n))
	} else {
		h.check("delivery.window_no_wake_at_admission", true, "no notification and no wake at admission")
	}
	select {
	case early := <-wait:
		h.check("delivery.window_no_wake_at_admission", false, fmt.Sprintf("the waiter returned before the window ended: %+v", early))
	default:
	}

	var wake *notification
	select {
	case wake = <-wait:
	case <-time.After(createTimeout):
	}
	if wake == nil {
		h.check("delivery.window_single_wake_all_ids", false, "the window never woke the waiter")
		return ids
	}
	missing := missingIDs(wake.Summary.Body, ids)
	h.check("delivery.window_single_wake_all_ids", len(missing) == 0,
		fmt.Sprintf("one wake with all %d event ids; missing %v", len(ids), missing))
	h.check("delivery.window_aggregate_title", strings.Contains(wake.Summary.Title, fmt.Sprintf("%d 条事件", len(ids))),
		fmt.Sprintf("aggregate title %q names the window count", wake.Summary.Title))
	if stored := h.notifications("sess_fac41_window"); len(stored) != 1 {
		h.check("delivery.window_single_stored_notification", false, fmt.Sprintf("expected one stored notification, got %d", len(stored)))
	} else {
		h.check("delivery.window_single_stored_notification", true, "exactly one stored aggregate notification")
	}

	sub := h.waitDelivery("sess_fac41_window", "sub_fac41_window", "dispatched")
	if sub == nil || sub.Delivery == nil {
		h.check("delivery.window_summary_visible", false, "the subscription never exposed its dispatched window")
	} else {
		h.check("delivery.window_summary_visible",
			sub.Delivery.State == "dispatched" && sub.Delivery.EventCount == len(ids) && sub.Delivery.BlockedReason == "",
			fmt.Sprintf("delivery summary state=%s count=%d reason=%q", sub.Delivery.State, sub.Delivery.EventCount, sub.Delivery.BlockedReason))
	}

	// Every collected event stays an independent, individually openable event.
	before := h.eventStates("sess_fac41_window")
	seenAll := true
	for i, id := range ids {
		if !h.openEvent("sess_fac41_window", id) {
			seenAll = false
		}
		states := h.eventStates("sess_fac41_window")
		for _, other := range ids[i+1:] {
			if states[other].Seen {
				seenAll = false
			}
		}
	}
	for _, state := range before {
		if state.Seen {
			seenAll = false
		}
	}
	h.check("delivery.window_each_event_openable", seenAll,
		"each collected event opens on its own and opening one leaves its siblings unseen")
	return ids
}

func (h *harness) scenarioNewSessionBudget() {
	h.putAgent("agent_fac41_budget")
	h.createSubscription(map[string]any{
		"id": "sub_fac41_budget", "mode": "new-session", "owner_id": "agent_fac41_budget",
		"app": appID, "filters": []any{}, "enable-notify": false,
		"new-session-setup": map[string]any{
			"runtime": runtimeID, "harness": "omp", "workspace": "/tmp/fac41-budget", "instruction": "triage the window",
		},
		"delivery-policy": map[string]any{"window-seconds": int(proofWindow / time.Second)},
		"launch-budget":   map[string]any{"limit": 1, "window": "1h"},
	})
	alignWindow(proofWindow)
	ids := h.publishEvents(2, "budget")
	time.Sleep(400 * time.Millisecond)
	if n := len(h.creates()); n != 0 {
		h.check("delivery.new_session_no_create_before_due", false, fmt.Sprintf("the window created %d sessions before it came due", n))
	} else {
		h.check("delivery.new_session_no_create_before_due", true, "no Runtime create before the window came due")
	}

	sub := h.waitDelivery("agent_fac41_budget", "sub_fac41_budget", "dispatched")
	time.Sleep(700 * time.Millisecond)
	creates := h.creates()
	if len(creates) != 1 {
		h.check("delivery.new_session_one_create_all_ids", false, fmt.Sprintf("expected one Runtime create for the window, got %d", len(creates)))
		return
	}
	create := creates[0]
	missing := missingIDs(create.Instruction, ids)
	ok := len(missing) == 0 && strings.Contains(create.Instruction, "triage the window")
	h.check("delivery.new_session_one_create_all_ids", ok,
		fmt.Sprintf("one create with every event id (missing %v) and the frozen instruction", missing))
	if sub != nil && sub.Delivery != nil {
		h.check("delivery.new_session_window_summary", sub.Delivery.State == "dispatched" && sub.Delivery.EventCount == len(ids),
			fmt.Sprintf("delivery summary state=%s count=%d", sub.Delivery.State, sub.Delivery.EventCount))
	} else {
		h.check("delivery.new_session_window_summary", false, "the new-session window never exposed its summary")
	}
	triggers := h.triggers("agent_fac41_budget")
	if len(triggers) != 1 || triggers[0].BatchID == "" || triggers[0].EventID != ids[len(ids)-1] {
		h.check("delivery.new_session_one_trigger", false, fmt.Sprintf("expected one trigger bound to the window, got %+v", triggers))
	} else {
		h.check("delivery.new_session_one_trigger", true, "one trigger identifies the window and its last event")
	}

	// The next window is refused by the already spent budget: the charge happened
	// once, and the refusal never reaches the Runtime.
	alignWindow(proofWindow)
	h.publishEvents(1, "budget-overflow")
	blocked := h.waitDelivery("agent_fac41_budget", "sub_fac41_budget", "blocked")
	time.Sleep(700 * time.Millisecond)
	after := h.creates()
	if blocked == nil || blocked.Delivery == nil {
		h.check("delivery.new_session_budget_charged_once", false, "the second window never reached a visible state")
		return
	}
	h.check("delivery.new_session_budget_charged_once",
		strings.Contains(blocked.Delivery.BlockedReason, "launch budget exhausted") && len(after) == 1,
		fmt.Sprintf("second window blocked with %q and the Runtime still saw %d create(s)", blocked.Delivery.BlockedReason, len(after)))
}

func (h *harness) scenarioDND() {
	now := time.Now().UTC()
	quiet := map[string]any{
		"start": now.Add(-1 * time.Hour).Format("15:04"),
		"end":   now.Add(1 * time.Hour).Format("15:04"),
		"tz":    "UTC",
	}
	h.registerSession("sess_fac41_dnd")
	h.createSubscription(map[string]any{
		"id": "sub_fac41_dnd", "owner_id": "sess_fac41_dnd", "app": appID, "mode": "in-session",
		"filters": []any{}, "enable-notify": true,
		"delivery-policy": map[string]any{"window-seconds": int(proofWindow / time.Second), "dnd": quiet},
	})
	alignWindow(proofWindow)
	ids := h.publishEvents(2, "dnd")
	blocked := h.waitDelivery("sess_fac41_dnd", "sub_fac41_dnd", "blocked")
	if blocked == nil || blocked.Delivery == nil {
		h.check("delivery.dnd_blocked_visible_reason", false, "the quiet window never became visible")
		return
	}
	h.check("delivery.dnd_blocked_visible_reason",
		blocked.Delivery.State == "blocked" && strings.Contains(blocked.Delivery.BlockedReason, "免打扰") && blocked.Delivery.EventCount == len(ids),
		fmt.Sprintf("blocked state=%s reason=%q count=%d", blocked.Delivery.State, blocked.Delivery.BlockedReason, blocked.Delivery.EventCount))

	if n, err := h.waitNotification("sess_fac41_dnd", 1500*time.Millisecond); err != nil || n != nil {
		h.check("delivery.dnd_does_not_wake", false, fmt.Sprintf("a quiet window woke a waiter: %+v (err %v)", n, err))
	} else {
		h.check("delivery.dnd_does_not_wake", true, "amg_wait stayed silent through the quiet window")
	}
	time.Sleep(2500 * time.Millisecond)
	if stored := h.notifications("sess_fac41_dnd"); len(stored) != 0 {
		h.check("delivery.dnd_no_backfill_after_window", false, fmt.Sprintf("the blocked window was delivered later: %+v", stored))
	} else {
		h.check("delivery.dnd_no_backfill_after_window", true, "several sweeps after the window ended delivered nothing")
	}

	// A quiet new-session window records its reason and starts nothing.
	h.putAgent("agent_fac41_dnd")
	before := len(h.creates())
	h.createSubscription(map[string]any{
		"id": "sub_fac41_dnd_launch", "mode": "new-session", "owner_id": "agent_fac41_dnd",
		"app": appID, "filters": []any{},
		"new-session-setup": map[string]any{
			"runtime": runtimeID, "harness": "omp", "workspace": "/tmp/fac41-dnd", "instruction": "triage quietly",
		},
		"delivery-policy": map[string]any{"window-seconds": int(proofWindow / time.Second), "dnd": quiet},
	})
	alignWindow(proofWindow)
	h.publishEvents(1, "dnd-launch")
	quietBlocked := h.waitDelivery("agent_fac41_dnd", "sub_fac41_dnd_launch", "blocked")
	time.Sleep(700 * time.Millisecond)
	triggers := h.triggers("agent_fac41_dnd")
	reasonOK := quietBlocked != nil && quietBlocked.Delivery != nil && strings.Contains(quietBlocked.Delivery.BlockedReason, "免打扰")
	triggerOK := len(triggers) == 1 && triggers[0].Status == "failed" && strings.Contains(triggers[0].Error, "免打扰")
	h.check("delivery.dnd_new_session_no_create_visible_trigger",
		reasonOK && triggerOK && len(h.creates()) == before,
		fmt.Sprintf("blocked reason visible=%v trigger failed=%v creates before=%d after=%d", reasonOK, triggerOK, before, len(h.creates())))
}

func (h *harness) scenarioCancelAndEnd() {
	h.registerSession("sess_fac41_cancel")
	h.createSubscription(map[string]any{
		"id": "sub_fac41_cancel", "owner_id": "sess_fac41_cancel", "app": appID, "mode": "in-session",
		"filters": []any{}, "enable-notify": true,
		"delivery-policy": map[string]any{"window-seconds": int(restartWindow / time.Second)},
	})
	alignWindow(restartWindow)
	h.publishEvents(1, "cancel")
	if status, body, err := h.g.request(http.MethodDelete, "/api/v1/subscriptions/sub_fac41_cancel", nil, nil); err != nil || status != http.StatusOK {
		h.check("delivery.cancel_mid_window_no_dispatch", false, fmt.Sprintf("cancel failed: %d %s (%v)", status, body, err))
	} else {
		time.Sleep(restartWindow + 1500*time.Millisecond)
		stored := h.notifications("sess_fac41_cancel")
		h.check("delivery.cancel_mid_window_no_dispatch", len(stored) == 0,
			fmt.Sprintf("a cancelled window dispatched %d notification(s)", len(stored)))
	}

	h.registerSession("sess_fac41_end")
	h.createSubscription(map[string]any{
		"id": "sub_fac41_end", "owner_id": "sess_fac41_end", "app": appID, "mode": "in-session",
		"filters": []any{}, "enable-notify": true,
		"delivery-policy": map[string]any{"window-seconds": int(restartWindow / time.Second)},
	})
	alignWindow(restartWindow)
	h.publishEvents(1, "end")
	if status, body, err := h.g.request(http.MethodPost, "/api/v1/sessions/sess_fac41_end/end", nil, nil); err != nil || status != http.StatusOK {
		h.check("delivery.session_end_mid_window_no_dispatch", false, fmt.Sprintf("session end failed: %d %s (%v)", status, body, err))
	} else {
		time.Sleep(restartWindow + 1500*time.Millisecond)
		stored := h.notifications("sess_fac41_end")
		h.check("delivery.session_end_mid_window_no_dispatch", len(stored) == 0,
			fmt.Sprintf("an ended session's window dispatched %d notification(s)", len(stored)))
	}
}

func (h *harness) prepareRestart() ([]string, string, string) {
	h.registerSession("sess_fac41_restart")
	h.createSubscription(map[string]any{
		"id": "sub_fac41_restart", "owner_id": "sess_fac41_restart", "app": appID, "mode": "in-session",
		"filters": []any{}, "enable-notify": true,
		"delivery-policy": map[string]any{"window-seconds": int(restartWindow / time.Second)},
	})
	alignWindow(restartWindow)
	ids := h.publishEvents(2, "restart")
	return ids, "sub_fac41_restart", "sess_fac41_restart"
}

func (h *harness) verifyRestart(owner, subID string, ids []string) {
	sub := h.waitDelivery(owner, subID, "dispatched")
	if sub == nil || sub.Delivery == nil {
		h.check("delivery.restart_due_recovered_once", false, "the recovered window never reached dispatched")
		return
	}
	stored := h.notifications(owner)
	missing := ""
	if len(stored) == 1 {
		missing = strings.Join(missingIDs(stored[0].Summary.Body, ids), ",")
	} else {
		missing = fmt.Sprintf("%d notifications", len(stored))
	}
	h.check("delivery.restart_due_recovered_once",
		len(stored) == 1 && missing == "" && sub.Delivery.EventCount == len(ids),
		fmt.Sprintf("restart delivered once with every id (missing %q), count=%d", missing, sub.Delivery.EventCount))
}

func (h *harness) verifyNoSecondDelivery(ids []string) {
	stored := h.notifications("sess_fac41_restart")
	h.check("delivery.restart_no_second_delivery", len(stored) == 1 && len(missingIDs(stored[0].Summary.Body, ids)) == 0,
		fmt.Sprintf("a second restart left %d notification(s)", len(stored)))
}

func (h *harness) startGateway(dataDir, configPath, tag string) error {
	g, err := startGateway(h.bin, h.repo, dataDir, configPath, h.evidence, tag)
	if err != nil {
		return err
	}
	h.g = g
	return nil
}

func (h *harness) stopGateway() error {
	if h.g == nil {
		return nil
	}
	err := h.g.stop()
	h.g = nil
	return err
}

func (h *harness) registerSession(id string) {
	body := map[string]any{"id": id, "title": id}
	status, raw, err := h.g.request(http.MethodPost, "/api/v1/sessions", body, nil)
	if err != nil || status != http.StatusOK {
		h.result(false, "delivery.session_registered", fmt.Sprintf("%s: %d %s (%v)", id, status, raw, err))
	}
}

func (h *harness) putAgent(id string) {
	body := map[string]any{
		"title": id,
		"settings": map[string]any{
			"runtime": runtimeID, "harness": "omp", "workspace": "/tmp/" + id,
		},
	}
	status, raw, err := h.g.request(http.MethodPut, "/api/v1/agents/"+id, body, nil)
	if err != nil || status != http.StatusOK {
		h.result(false, "delivery.agent_registered", fmt.Sprintf("%s: %d %s (%v)", id, status, raw, err))
	}
}

func (h *harness) createSubscription(body map[string]any) {
	status, raw, err := h.g.request(http.MethodPost, "/api/v1/subscriptions", body, nil)
	if err != nil || status != http.StatusOK {
		h.result(false, "delivery.subscription_created", fmt.Sprintf("%v: %d %s (%v)", body["id"], status, raw, err))
	}
}

func (h *harness) publishEvents(n int, label string) []string {
	ids := make([]string, 0, n)
	for i := range n {
		body := map[string]any{
			"app_id": appID,
			"type":   "push",
			"summary": map[string]any{
				"title": "Push",
				"body":  fmt.Sprintf("fac-41 proof %s #%d", label, i),
			},
			"data": map[string]any{"action": "opened", "label": label, "index": i},
		}
		status, raw, err := h.g.request(http.MethodPost, "/api/v1/events", body, nil)
		if err != nil || status != http.StatusOK {
			h.result(false, "delivery.event_admitted", fmt.Sprintf("%s #%d: %d %s (%v)", label, i, status, raw, err))
			continue
		}
		var event struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(raw, &event); err != nil || event.ID == "" {
			h.result(false, "delivery.event_admitted", fmt.Sprintf("%s #%d returned no id: %s", label, i, raw))
			continue
		}
		ids = append(ids, event.ID)
	}
	return ids
}

func (h *harness) waitNotification(session string, timeout time.Duration) (*notification, error) {
	status, raw, err := h.g.tool(session, "amg_wait", map[string]any{"timeout_ms": int(timeout / time.Millisecond)})
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("amg_wait returned %d: %s", status, raw)
	}
	if string(bytes.TrimSpace(raw)) == "null" {
		return nil, nil
	}
	var n notification
	if err := json.Unmarshal(raw, &n); err != nil {
		return nil, err
	}
	return &n, nil
}

func (h *harness) notifications(session string) []notification {
	status, raw, err := h.g.request(http.MethodGet, "/api/v1/subscribers/"+session+"/notifications", nil, nil)
	if err != nil || status != http.StatusOK {
		h.result(false, "delivery.notifications_read", fmt.Sprintf("%s: %d %s (%v)", session, status, raw, err))
		return nil
	}
	var list []notification
	if err := json.Unmarshal(raw, &list); err != nil {
		h.result(false, "delivery.notifications_read", fmt.Sprintf("%s: %v", session, err))
	}
	return list
}

func (h *harness) notificationCount(session string) int {
	return len(h.notifications(session))
}

func (h *harness) triggers(owner string) []trigger {
	status, raw, err := h.g.request(http.MethodGet, "/api/v1/subscribers/"+owner+"/triggers", nil, nil)
	if err != nil || status != http.StatusOK {
		h.result(false, "delivery.triggers_read", fmt.Sprintf("%s: %d %s (%v)", owner, status, raw, err))
		return nil
	}
	var list []trigger
	if err := json.Unmarshal(raw, &list); err != nil {
		h.result(false, "delivery.triggers_read", fmt.Sprintf("%s: %v", owner, err))
	}
	return list
}

func (h *harness) eventStates(session string) map[string]state {
	result := map[string]state{}
	status, raw, err := h.g.request(http.MethodGet, "/api/v1/subscribers/"+session+"/apps/"+appID+"/events?limit=50", nil, nil)
	if err != nil || status != http.StatusOK {
		h.result(false, "delivery.events_read", fmt.Sprintf("%s: %d %s (%v)", session, status, raw, err))
		return result
	}
	var page struct {
		Events []struct {
			ID    string `json:"id"`
			State state  `json:"state"`
		} `json:"events"`
	}
	if err := json.Unmarshal(raw, &page); err != nil {
		h.result(false, "delivery.events_read", fmt.Sprintf("%s: %v", session, err))
		return result
	}
	for _, event := range page.Events {
		result[event.ID] = event.State
	}
	return result
}

func (h *harness) openEvent(session, id string) bool {
	status, raw, err := h.g.tool(session, "amg_open", map[string]any{"event_id": id})
	if err != nil || status != http.StatusOK {
		h.result(false, "delivery.event_opened", fmt.Sprintf("%s: %d %s (%v)", id, status, raw, err))
		return false
	}
	var detail struct {
		State state `json:"state"`
	}
	if err := json.Unmarshal(raw, &detail); err != nil {
		h.result(false, "delivery.event_opened", fmt.Sprintf("%s: %v", id, err))
		return false
	}
	return detail.State.Seen
}

func (h *harness) waitDelivery(owner, subID string, want ...string) *subscription {
	deadline := time.Now().Add(createTimeout)
	for {
		status, raw, err := h.g.request(http.MethodGet, "/api/v1/subscriptions?owner_id="+owner, nil, nil)
		if err == nil && status == http.StatusOK {
			var subs []subscription
			if json.Unmarshal(raw, &subs) == nil {
				for i := range subs {
					if subs[i].ID != subID || subs[i].Delivery == nil {
						continue
					}
					for _, state := range want {
						if subs[i].Delivery.State == state {
							return &subs[i]
						}
					}
				}
			}
		}
		if time.Now().After(deadline) {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (h *harness) creates() []createRequest {
	raw, err := os.ReadFile(h.journal)
	if err != nil {
		return nil
	}
	var result []createRequest
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var entry struct {
			Request createRequest `json:"request"`
		}
		if err := json.Unmarshal([]byte(line), &entry); err == nil {
			result = append(result, entry.Request)
		}
	}
	return result
}

func (h *harness) writeSummary() {
	summary := map[string]any{
		"started_at": time.Now().UTC().Format(time.RFC3339),
		"pass":       h.passes,
		"fail":       h.failures,
		"journal":    h.journal,
	}
	raw, _ := json.MarshalIndent(summary, "", "  ")
	_ = os.WriteFile(filepath.Join(h.evidence, "delivery-smoke.json"), raw, 0o644)
}

type notification struct {
	ID      string `json:"id"`
	EventID string `json:"event_id"`
	Summary struct {
		Title string `json:"title"`
		Body  string `json:"body"`
	} `json:"summary"`
}

type state struct {
	Seen bool `json:"seen"`
}

type subscription struct {
	ID       string `json:"id"`
	Delivery *struct {
		ID            string `json:"id"`
		State         string `json:"state"`
		WindowEndsAt  string `json:"window_ends_at"`
		EventCount    int    `json:"event_count"`
		BlockedReason string `json:"blocked_reason,omitempty"`
	} `json:"delivery"`
}

type trigger struct {
	ID          string `json:"id"`
	EventID     string `json:"event_id"`
	Status      string `json:"status"`
	Error       string `json:"error"`
	BatchID     string `json:"batch_id"`
	Instruction string `json:"instruction"`
}

// gateway owns one real bin/amg serve process and the URL it actually bound.
type gateway struct {
	cmd     *exec.Cmd
	url     string
	client  *http.Client
	done    chan struct{}
	once    sync.Once
	pipe    *os.File
	logFile *os.File
}

func startGateway(bin, repo, dataDir, configPath, evidence, tag string) (*gateway, error) {
	logPath := filepath.Join(evidence, "gateway-"+tag+".log")
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	pr, pw, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd := exec.Command(bin, "serve",
		"--data-dir", dataDir,
		"--listen", "127.0.0.1:0",
		"--config", configPath,
		"--web-dir", filepath.Join(repo, "web"),
	)
	cmd.Dir = repo
	cmd.Stdout = logFile
	cmd.Stderr = io.MultiWriter(logFile, pw)
	if err := cmd.Start(); err != nil {
		_ = pw.Close()
		_ = logFile.Close()
		return nil, err
	}

	urlCh := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(pr)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "AMG listening ") {
				select {
				case urlCh <- strings.TrimSpace(strings.TrimPrefix(line, "AMG listening ")):
				default:
				}
			}
		}
	}()
	var url string
	select {
	case url = <-urlCh:
	case <-time.After(20 * time.Second):
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		_ = pw.Close()
		_ = logFile.Close()
		return nil, fmt.Errorf("gateway did not report a listen address; see %s", logPath)
	}

	g := &gateway{cmd: cmd, url: url, client: &http.Client{Timeout: 30 * time.Second}, done: make(chan struct{}), pipe: pw, logFile: logFile}
	go func() {
		_ = cmd.Wait()
		close(g.done)
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		status, _, err := g.request(http.MethodGet, "/health", nil, nil)
		if err == nil && status == http.StatusOK {
			break
		}
		if time.Now().After(deadline) {
			_ = g.stop()
			return nil, fmt.Errorf("gateway %s never became healthy", url)
		}
		time.Sleep(100 * time.Millisecond)
	}
	return g, nil
}

func (g *gateway) stop() error {
	var err error
	g.once.Do(func() {
		if g.cmd.Process != nil {
			_ = g.cmd.Process.Signal(syscall.SIGTERM)
		}
		select {
		case <-g.done:
		case <-time.After(12 * time.Second):
			err = errors.New("gateway did not exit after SIGTERM")
			_ = g.cmd.Process.Kill()
			<-g.done
		}
	})
	if g.pipe != nil {
		_ = g.pipe.Close()
	}
	if g.logFile != nil {
		_ = g.logFile.Close()
	}
	return err
}

func (g *gateway) request(method, path string, body any, headers map[string]string) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, g.url+path, reader)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		req.Header.Set(key, value)
	}
	resp, err := g.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, raw, nil
}

func (g *gateway) tool(session, name string, args any) (int, []byte, error) {
	return g.request(http.MethodPost, "/api/v1/tools/"+name, args, map[string]string{"X-AMG-Session-ID": session})
}

// alignWindow waits until just after an epoch-aligned window boundary, so the
// admission checks below run inside the fresh window instead of racing its end.
func alignWindow(window time.Duration) {
	now := time.Now()
	rem := time.Duration(now.UnixNano() % int64(window))
	if rem < 0 {
		rem += window
	}
	if rem > 150*time.Millisecond {
		time.Sleep(window - rem + 100*time.Millisecond)
	}
}

func missingIDs(text string, ids []string) []string {
	var missing []string
	for _, id := range ids {
		if !strings.Contains(text, id) {
			missing = append(missing, id)
		}
	}
	return missing
}
