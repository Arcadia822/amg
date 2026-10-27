// Command lifecyclesmoke is the isolated acceptance program for the optional
// subscription lifecycle fields once and deadline (FAC-47). It drives a real
// gateway process over the same surfaces an Agent uses - the CLI subcommands and
// the public HTTP API - against one private data directory, and it restarts the
// process between phases so recovery is a real restart rather than an in-process
// pause.
//
// It never invents success: every observation is printed as a JSON line, every
// failed expectation increments the failure count, and the process exits non-zero
// when any expectation fails. Build the gateway first (make build), then run:
//
//	go run ./scripts/lifecyclesmoke --gateway-bin ./bin/amg --web-dir web
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var failures int

func emit(v any) {
	encoded, err := json.Marshal(v)
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to encode output: %v\n", err)
		os.Exit(2)
	}
	fmt.Println(string(encoded))
}

func pass(name, detail string) {
	emit(map[string]any{"event": "pass", "name": name, "detail": detail})
}

func fail(name, detail string) {
	failures++
	emit(map[string]any{"event": "fail", "name": name, "detail": detail})
}

func fatal(format string, args ...any) {
	emit(map[string]any{"event": "fatal", "detail": fmt.Sprintf(format, args...)})
	os.Exit(2)
}

// gateway owns one real gateway process and the isolated state it serves.
type gateway struct {
	bin      string
	webDir   string
	dataDir  string
	logDir   string
	listen   string
	baseURL  string
	cmd      *exec.Cmd
	logfile  *os.File
	stopped  bool
	phaseIdx int
}

func (g *gateway) start() error {
	host, port, err := freeAddress()
	if err != nil {
		return err
	}
	g.listen = net.JoinHostPort(host, port)
	g.baseURL = "http://" + g.listen
	g.phaseIdx++
	logPath := filepath.Join(g.logDir, fmt.Sprintf("gateway-%02d.log", g.phaseIdx))
	logfile, err := os.Create(logPath)
	if err != nil {
		return err
	}
	cmd := exec.Command(g.bin, "serve", "--data-dir", g.dataDir, "--listen", g.listen, "--web-dir", g.webDir)
	cmd.Stdout = logfile
	cmd.Stderr = logfile
	if err := cmd.Start(); err != nil {
		logfile.Close()
		return err
	}
	g.cmd = cmd
	g.logfile = logfile
	g.stopped = false
	deadline := time.Now().Add(15 * time.Second)
	for {
		if _, _, err := g.httpJSON("GET", "/health", nil, ""); err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("gateway readiness deadline exceeded (log %s)", logPath)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (g *gateway) stop() error {
	if g.cmd == nil || g.stopped {
		return nil
	}
	g.stopped = true
	_ = g.cmd.Process.Signal(os.Interrupt)
	done := make(chan error, 1)
	go func() { done <- g.cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		_ = g.cmd.Process.Kill()
		<-done
		return fmt.Errorf("gateway did not stop within 10s")
	}
	if g.logfile != nil {
		_ = g.logfile.Close()
	}
	return nil
}

func freeAddress() (string, string, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", "", err
	}
	defer listener.Close()
	host, port, err := net.SplitHostPort(listener.Addr().String())
	return host, port, err
}

func (g *gateway) httpJSON(method, path string, body any, session string) (int, []byte, error) {
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequest(method, g.baseURL+path, reader)
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	if session != "" {
		request.Header.Set("X-AMG-Session-ID", session)
	}
	response, err := (&http.Client{Timeout: 20 * time.Second}).Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		return response.StatusCode, nil, err
	}
	if response.StatusCode >= 300 {
		return response.StatusCode, payload, fmt.Errorf("HTTP %d: %s", response.StatusCode, strings.TrimSpace(string(payload)))
	}
	return response.StatusCode, payload, nil
}

// cli runs one gateway CLI command and returns its JSON output, so every
// subscription step goes through the same documented entry an Agent uses.
func (g *gateway) cli(args ...string) ([]byte, error) {
	full := append([]string{}, args...)
	full = append(full, "--url", g.baseURL)
	cmd := exec.Command(g.bin, full...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return nil, fmt.Errorf("amg %s failed: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.Bytes(), nil
}

func (g *gateway) tool(session, name string, args any) (any, error) {
	encoded, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	out, err := g.cli("tool", name, "--session", session, "--json", string(encoded))
	if err != nil {
		return nil, err
	}
	var decoded any
	if err := json.Unmarshal(out, &decoded); err != nil {
		return nil, fmt.Errorf("tool %s returned non-JSON output %q: %w", name, strings.TrimSpace(string(out)), err)
	}
	return decoded, nil
}

// publish admits one github pull_request event. The App's compiled root schema
// admits only GitHub's own normalized event types, so the scenario action names
// the type and the marker the scenario needs lives in the summary. Every scenario
// uses its own PR number so the App's per-pull-request merge key never folds two
// scenarios' notifications together.
func (g *gateway) publish(action, dedupKey string, prNumber int) (string, error) {
	eventType, platformAction := "pull_request.opened", "opened"
	if action == "closed" {
		eventType, platformAction = "pull_request.closed", "closed"
	}
	body := map[string]any{
		"app_id": "github",
		"type":   eventType,
		"summary": map[string]any{
			"title": "PR " + action,
			"body":  action,
		},
		"data": map[string]any{
			"action":     platformAction,
			"repository": map[string]any{"full_name": "acme/lifecycle"},
			"pull_request": map[string]any{
				"number": prNumber,
				"title":  "PR " + action,
			},
		},
	}
	if dedupKey != "" {
		body["dedup_key"] = dedupKey
	}
	_, payload, err := g.httpJSON("POST", "/api/v1/events", body, "")
	if err != nil {
		return "", err
	}
	var admitted struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(payload, &admitted); err != nil || admitted.ID == "" {
		return "", fmt.Errorf("event admission returned no id: %s", strings.TrimSpace(string(payload)))
	}
	return admitted.ID, nil
}

func object(value any, name string) map[string]any {
	obj, ok := value.(map[string]any)
	if !ok {
		fatal("%s is not a JSON object: %#v", name, value)
	}
	return obj
}

func array(value any, name string) []any {
	items, ok := value.([]any)
	if !ok {
		fatal("%s is not a JSON array: %#v", name, value)
	}
	return items
}

func subscriptionsOf(t *gateway, session string) []map[string]any {
	value, err := t.tool(session, "amg_subscriptions", map[string]any{})
	if err != nil {
		fatal("amg_subscriptions failed: %v", err)
	}
	items := array(value, "amg_subscriptions")
	out := make([]map[string]any, 0, len(items))
	for _, item := range items {
		out = append(out, object(item, "subscription"))
	}
	return out
}

func subscriptionByID(t *gateway, session, id string) map[string]any {
	for _, sub := range subscriptionsOf(t, session) {
		if sub["id"] == id {
			return sub
		}
	}
	fatal("subscription %s is not listed for %s", id, session)
	return nil
}

func notificationsOf(t *gateway, session string) []map[string]any {
	value, err := t.tool(session, "amg_notifications", map[string]any{})
	if err != nil {
		fatal("amg_notifications failed: %v", err)
	}
	items := array(value, "amg_notifications")
	out := make([]map[string]any, 0, len(items))
	for _, item := range items {
		out = append(out, object(item, "notification"))
	}
	return out
}

func unreadOf(t *gateway, session string) int {
	value, err := t.tool(session, "amg_apps", map[string]any{})
	if err != nil {
		fatal("amg_apps failed: %v", err)
	}
	for _, item := range array(value, "amg_apps") {
		app := object(item, "app badge")
		definition := object(app["app"], "app")
		if definition["id"] != "github" {
			continue
		}
		count, _ := app["unread_count"].(float64)
		return int(count)
	}
	return 0
}

func eventsOf(t *gateway, session string) []map[string]any {
	value, err := t.tool(session, "amg_app", map[string]any{"app_id": "github"})
	if err != nil {
		fatal("amg_app failed: %v", err)
	}
	page := object(value, "event page")
	items := array(page["events"], "event page events")
	out := make([]map[string]any, 0, len(items))
	for _, item := range items {
		out = append(out, object(item, "event"))
	}
	return out
}

func subscribe(t *gateway, session string, args map[string]any) map[string]any {
	value, err := t.tool(session, "amg_subscribe", args)
	if err != nil {
		fatal("amg_subscribe failed: %v", err)
	}
	return object(value, "created subscription")
}

func mustDeadline(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

func waitStatus(t *gateway, session, id, want string, within time.Duration) map[string]any {
	limit := time.Now().Add(within)
	for {
		current := subscriptionByID(t, session, id)
		if current["status"] == want {
			return current
		}
		if time.Now().After(limit) {
			fail("status change", fmt.Sprintf("subscription %s stayed %v instead of %q", id, current["status"], want))
			return current
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func failDetail(name, detail string) {
	fail(name, detail)
}

func main() {
	bin := flag.String("gateway-bin", "./bin/amg", "Gateway binary built by make build")
	webDir := flag.String("web-dir", "web", "Shared UI assets directory")
	dataDirRaw := flag.String("data-dir", "", "Isolated state directory (a temporary one is used when empty)")
	flag.Parse()

	dataDir := *dataDirRaw
	if dataDir == "" {
		var err error
		dataDir, err = os.MkdirTemp("", "amg-lifecyclesmoke-*")
		if err != nil {
			fatal("failed to create the isolated state directory: %v", err)
		}
		defer os.RemoveAll(dataDir)
	}
	logDir := filepath.Join(dataDir, "logs")
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		fatal("failed to create the evidence directory: %v", err)
	}
	if _, err := os.Stat(*bin); err != nil {
		fatal("gateway binary %s is not available: %v (run make build)", *bin, err)
	}

	g := &gateway{bin: *bin, webDir: *webDir, dataDir: dataDir, logDir: logDir}
	if err := g.start(); err != nil {
		fatal("failed to start the gateway: %v", err)
	}
	defer g.stop()
	emit(map[string]any{"event": "started", "base_url": g.baseURL, "data_dir": dataDir})

	session := "sess_lifecycle"
	if _, err := g.cli("session", "register", "--json", `{"id":"`+session+`","title":"Lifecycle Smoke"}`); err != nil {
		fatal("failed to register the session: %v", err)
	}

	// Phase 1: a once subscription delivers exactly its first selected event.
	once := subscribe(g, session, map[string]any{"app": "github", "once": true, "enable-notify": true})
	if once["status"] != "active" || once["once"] != true {
		fail("once created active", fmt.Sprintf("created record %v", once))
	} else {
		pass("once created active", "status=active once=true")
	}
	first, err := g.publish("opened", "lifecycle-once-1", 101)
	if err != nil {
		fatal("failed to publish the first event: %v", err)
	}
	second, err := g.publish("closed", "lifecycle-once-2", 102)
	if err != nil {
		fatal("failed to publish the second event: %v", err)
	}
	notifications := notificationsOf(g, session)
	if len(notifications) != 1 || notifications[0]["event_id"] != first {
		failDetail("once delivered once", fmt.Sprintf("notifications=%v first=%s second=%s", notifications, first, second))
	} else {
		pass("once delivered once", "exactly the first event raised a notification")
	}
	if unread := unreadOf(g, session); unread != 1 {
		failDetail("once one red dot", fmt.Sprintf("unread=%d", unread))
	} else {
		pass("once one red dot", "unread=1")
	}
	if events := eventsOf(g, session); len(events) != 1 || events[0]["id"] != first {
		failDetail("once one received event", fmt.Sprintf("events=%v", events))
	} else {
		pass("once one received event", "only the first event was admitted")
	}
	consumed := subscriptionByID(g, session, fmt.Sprint(once["id"]))
	if consumed["status"] != "consumed" || consumed["terminal_event_id"] != first {
		failDetail("once terminal fact", fmt.Sprintf("record=%v", consumed))
	} else {
		pass("once terminal fact", fmt.Sprintf("status=consumed terminal_event_id=%s terminated_at=%v", first, consumed["terminated_at"]))
	}

	// Phase 2: a deadline ends the subscription on time and blocks late events.
	liveDeadline := mustDeadline(time.Now().Add(600 * time.Millisecond))
	deadlineSub := subscribe(g, session, map[string]any{"app": "github", "deadline": liveDeadline, "enable-notify": true})
	if deadlineSub["status"] != "active" || deadlineSub["deadline"] != liveDeadline {
		failDetail("deadline created active", fmt.Sprintf("created record %v", deadlineSub))
	} else {
		pass("deadline created active", "deadline="+liveDeadline)
	}
	expired := waitStatus(g, session, fmt.Sprint(deadlineSub["id"]), "expired", 5*time.Second)
	if expired["expired_at"] != liveDeadline || expired["terminated_at"] == nil {
		failDetail("deadline expiry fact", fmt.Sprintf("record=%v", expired))
	} else {
		pass("deadline expiry fact", fmt.Sprintf("expired_at=%s terminated_at=%v", liveDeadline, expired["terminated_at"]))
	}
	if _, err := g.publish("late", "lifecycle-late-1", 103); err != nil {
		fatal("failed to publish the late event: %v", err)
	}
	if notifications := notificationsOf(g, session); len(notifications) != 1 {
		failDetail("deadline blocks late events", fmt.Sprintf("notifications=%v", notifications))
	} else {
		pass("deadline blocks late events", "no notification was delivered after expiry")
	}
	if unread := unreadOf(g, session); unread != 1 {
		failDetail("deadline keeps the red dot count", fmt.Sprintf("unread=%d", unread))
	} else {
		pass("deadline keeps the red dot count", "unread=1")
	}

	// Phase 3: the terminal facts and delivered history survive a real restart.
	if err := g.stop(); err != nil {
		fatal("failed to stop the gateway for the restart: %v", err)
	}
	if err := g.start(); err != nil {
		fatal("failed to restart the gateway: %v", err)
	}
	restarted := subscriptionByID(g, session, fmt.Sprint(once["id"]))
	if restarted["status"] != "consumed" || restarted["terminal_event_id"] != first {
		failDetail("consumption survives restart", fmt.Sprintf("record=%v", restarted))
	} else {
		pass("consumption survives restart", "status=consumed")
	}
	restartedExpiry := subscriptionByID(g, session, fmt.Sprint(deadlineSub["id"]))
	if restartedExpiry["status"] != "expired" || restartedExpiry["expired_at"] != liveDeadline {
		failDetail("expiry survives restart", fmt.Sprintf("record=%v", restartedExpiry))
	} else {
		pass("expiry survives restart", "status=expired")
	}
	if events := eventsOf(g, session); len(events) != 1 || events[0]["id"] != first {
		failDetail("history survives restart", fmt.Sprintf("events=%v", events))
	} else {
		pass("history survives restart", "the delivered event is still readable")
	}
	if _, err := g.publish("after-restart", "lifecycle-restart-1", 104); err != nil {
		fatal("failed to publish after the restart: %v", err)
	}
	if notifications := notificationsOf(g, session); len(notifications) != 1 {
		failDetail("restart does not redeliver", fmt.Sprintf("notifications=%v", notifications))
	} else {
		pass("restart does not redeliver", "no terminal subscription matched after restart")
	}

	// Phase 4: a deadline crossed while nothing was running is reconciled by the
	// restarted service from the persisted deadline alone.
	downDeadline := mustDeadline(time.Now().Add(700 * time.Millisecond))
	downSub := subscribe(g, session, map[string]any{"app": "github", "deadline": downDeadline})
	if err := g.stop(); err != nil {
		fatal("failed to stop the gateway across the deadline: %v", err)
	}
	time.Sleep(1200 * time.Millisecond)
	if err := g.start(); err != nil {
		fatal("failed to restart the gateway after the deadline: %v", err)
	}
	recovered := subscriptionByID(g, session, fmt.Sprint(downSub["id"]))
	if recovered["status"] != "expired" || recovered["expired_at"] != downDeadline {
		failDetail("downtime deadline reconciled", fmt.Sprintf("record=%v", recovered))
	} else {
		pass("downtime deadline reconciled", fmt.Sprintf("expired_at=%s terminated_at=%v", downDeadline, recovered["terminated_at"]))
	}

	// Phase 5: a session that owns an armed deadline ends cleanly through the CLI:
	// the end succeeds, its subscription disappears with the session, and the
	// armed one-shot is cancelled instead of being left to fire into nothing.
	endSession := "sess_end_armed"
	if _, err := g.cli("session", "register", "--json", `{"id":"`+endSession+`","title":"End Armed"}`); err != nil {
		fatal("failed to register the session that ends: %v", err)
	}
	endSub := subscribe(g, endSession, map[string]any{"app": "github", "deadline": mustDeadline(time.Now().Add(time.Hour))})
	if endSub["status"] != "active" {
		failDetail("end session armed active", fmt.Sprintf("record %v", endSub))
	}
	if _, err := g.cli("session", "end", endSession); err != nil {
		failDetail("end session with armed deadline", err.Error())
	} else {
		pass("end session with armed deadline", "the session ended while a deadline subscription was armed")
	}
	if remaining := subscriptionsOf(g, endSession); len(remaining) != 0 {
		failDetail("end session removes subscriptions", fmt.Sprintf("%v", remaining))
	} else {
		pass("end session removes subscriptions", "no subscription stayed readable")
	}

	// Phase 6: once and cancel racing one event converge on exactly one terminal
	// state, and the surviving state matches the delivered facts.
	raceSub := subscribe(g, session, map[string]any{"app": "github", "once": true, "enable-notify": true})
	raceID := fmt.Sprint(raceSub["id"])
	before := len(notificationsOf(g, session))
	var wg sync.WaitGroup
	var publishErr, cancelErr error
	var racedEvent string
	wg.Add(2)
	start := make(chan struct{})
	go func() {
		defer wg.Done()
		<-start
		racedEvent, publishErr = g.publish("raced", "lifecycle-race-1", 105)
	}()
	go func() {
		defer wg.Done()
		<-start
		_, cancelErr = g.cli("tool", "amg_unsubscribe", "--session", session, "--json", `{"subscription_id":"`+raceID+`"}`)
	}()
	close(start)
	wg.Wait()
	if publishErr != nil {
		fatal("failed to publish the racing event: %v", publishErr)
	}
	final := subscriptionByID(g, session, raceID)
	after := notificationsOf(g, session)
	switch final["status"] {
	case "consumed":
		if len(after) != before+1 || final["terminal_event_id"] != racedEvent {
			failDetail("race consumed consistently", fmt.Sprintf("notifications=%d->%d terminal_event_id=%v raced=%s", before, len(after), final["terminal_event_id"], racedEvent))
		} else {
			pass("race consumed consistently", "the racing event is the single terminal selection")
		}
	case "cancelled":
		if len(after) != before {
			failDetail("race cancelled consistently", fmt.Sprintf("notifications=%d->%d", before, len(after)))
		} else {
			pass("race cancelled consistently", "the cancelled record never delivered the racing event")
		}
		if cancelErr != nil {
			failDetail("race cancel result", cancelErr.Error())
		}
	default:
		failDetail("race single terminal", fmt.Sprintf("status=%v record=%v", final["status"], final))
	}

	emit(map[string]any{"event": "summary", "failures": failures})
	if failures > 0 {
		os.Exit(1)
	}
}
