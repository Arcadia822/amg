package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/arcadia/amg/internal/outbox"
)

// offlineAck is the durable enqueue answer. It says local-queued, never "sent":
// the gateway has not seen this message, and delivery is a separate, explicit
// flush the caller runs.
type offlineAck struct {
	Enqueued   bool         `json:"enqueued"`
	Delivery   string       `json:"delivery"`
	State      outbox.State `json:"state"`
	Duplicate  bool         `json:"duplicate,omitempty"`
	Note       string       `json:"note"`
	OutboxDir  string       `json:"outbox_dir"`
	Entry      outbox.View  `json:"entry"`
	QueueBytes int          `json:"queue_bytes"`
}

// outboxStatus is the read-only queue report. It never echoes a payload: the
// queue holds business content and the bearer token is never written into it.
type outboxStatus struct {
	OutboxDir     string               `json:"outbox_dir"`
	FormatVersion int                  `json:"format_version"`
	Counts        map[outbox.State]int `json:"counts"`
	Entries       []outbox.View        `json:"entries"`
}

// outboxFlushOutput is one flush run: the report flattened next to its directory.
type outboxFlushOutput struct {
	OutboxDir string `json:"outbox_dir"`
	outbox.FlushReport
}

// resolveOutboxDir resolves the queue directory: the explicit flag (which also
// carries AMG_OUTBOX_DIR), else the client's own default. It is never Core's data
// directory, and the engine takes its own lock here.
func resolveOutboxDir(flagValue string) (string, error) {
	if trimmed := strings.TrimSpace(flagValue); trimmed != "" {
		abs, err := filepath.Abs(trimmed)
		if err != nil {
			return "", fmt.Errorf("invalid outbox directory %q: %w", trimmed, err)
		}
		return abs, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("cannot resolve the default outbox directory: %w", err)
	}
	return filepath.Join(home, ".amg", "outbox"), nil
}

// enqueueOffline writes one amg_send into the durable queue. It never contacts
// the gateway and never reads a credential: the payload is validated against the
// same contract the gateway enforces, the operation identity is assigned once,
// and the queue document is committed atomically before the ack is printed.
func enqueueOffline(pos []string, raw string, session, operationID, outboxDir string) error {
	if len(pos) != 1 || pos[0] != outbox.SendTool {
		return fmt.Errorf("--offline is supported for `tool %s` only", outbox.SendTool)
	}
	if strings.TrimSpace(session) == "" {
		return errors.New("offline enqueue requires --session or AMG_SESSION_ID: the send belongs to one caller identity")
	}
	dir, err := resolveOutboxDir(outboxDir)
	if err != nil {
		return err
	}
	store, err := outbox.Open(dir)
	if err != nil {
		return err
	}
	defer store.Close()

	result, err := store.Enqueue(context.Background(), outbox.EnqueueRequest{
		SessionID:   session,
		Tool:        outbox.SendTool,
		OperationID: operationID,
		Args:        json.RawMessage(raw),
	})
	if err != nil {
		return err
	}
	ack := offlineAck{
		Enqueued:   true,
		Delivery:   "local-queued",
		State:      result.Entry.State,
		Duplicate:  result.Duplicate,
		Note:       "durable local enqueue, not a Hub send; run `amg outbox flush` to deliver it",
		OutboxDir:  store.Dir(),
		Entry:      result.Entry.View(),
		QueueBytes: result.QueueBytes,
	}
	return printJSON(ack)
}

// runOutbox implements the explicit queue surface: status reads the queue, flush
// delivers it. There is no daemon and no background retry: every delivery run is
// a command the caller issued.
func runOutbox(args []string) error {
	if len(args) == 0 {
		return errors.New("outbox requires status, flush or prune")
	}
	switch args[0] {
	case "status":
		return runOutboxStatus(args[1:])
	case "flush":
		return runOutboxFlush(args[1:])
	case "prune":
		return runOutboxPrune(args[1:])
	default:
		return fmt.Errorf("unknown outbox command %q", args[0])
	}
}

func runOutboxStatus(args []string) error {
	f := flag.NewFlagSet("outbox status", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	dir := f.String("outbox-dir", os.Getenv("AMG_OUTBOX_DIR"), "Outbox queue directory (default ~/.amg/outbox)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) > 0 {
		return errors.New("unexpected arguments")
	}
	resolved, err := resolveOutboxDir(*dir)
	if err != nil {
		return err
	}
	store, err := outbox.Open(resolved)
	if err != nil {
		return err
	}
	defer store.Close()
	entries, err := store.Entries(context.Background())
	if err != nil {
		return err
	}
	counts := map[outbox.State]int{
		outbox.StatePending:   0,
		outbox.StateUnknown:   0,
		outbox.StateConfirmed: 0,
		outbox.StateFailure:   0,
	}
	views := make([]outbox.View, 0, len(entries))
	for _, entry := range entries {
		counts[entry.State]++
		views = append(views, entry.View())
	}
	return printJSON(outboxStatus{
		OutboxDir:     store.Dir(),
		FormatVersion: outbox.FormatVersion,
		Counts:        counts,
		Entries:       views,
	})
}

func runOutboxFlush(args []string) error {
	f := flag.NewFlagSet("outbox flush", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	dir := f.String("outbox-dir", os.Getenv("AMG_OUTBOX_DIR"), "Outbox queue directory (default ~/.amg/outbox)")
	url := f.String("url", defaultGatewayURL(), "Gateway URL")
	tokenFile := f.String("token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	limit := f.Int("limit", 0, "Maximum entries to process (0 processes every eligible entry)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) > 0 {
		return errors.New("unexpected arguments")
	}
	if *limit < 0 {
		return errors.New("--limit cannot be negative")
	}
	resolved, err := resolveOutboxDir(*dir)
	if err != nil {
		return err
	}
	store, err := outbox.Open(resolved)
	if err != nil {
		return err
	}
	defer store.Close()

	token, err := readToken(*tokenFile)
	if err != nil {
		return err
	}
	gateway := &outbox.HTTPGateway{BaseURL: *url, Token: token}
	report, err := outbox.Flush(context.Background(), store, gateway, outbox.FlushOptions{Limit: *limit})
	if err != nil {
		return err
	}
	return printJSON(outboxFlushOutput{OutboxDir: store.Dir(), FlushReport: report})
}

// runOutboxPrune removes every terminal entry (confirmed and failure). It is the
// maintenance path a queue needs after it reaches its document limit: delivered
// sends are already events in Core, and a failure is a decision the user saw.
func runOutboxPrune(args []string) error {
	f := flag.NewFlagSet("outbox prune", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	dir := f.String("outbox-dir", os.Getenv("AMG_OUTBOX_DIR"), "Outbox queue directory (default ~/.amg/outbox)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if len(f.Args()) > 0 {
		return errors.New("unexpected arguments")
	}
	resolved, err := resolveOutboxDir(*dir)
	if err != nil {
		return err
	}
	store, err := outbox.Open(resolved)
	if err != nil {
		return err
	}
	defer store.Close()
	result, err := store.Prune(context.Background())
	if err != nil {
		return err
	}
	return printJSON(outboxPruneOutput{OutboxDir: store.Dir(), PruneResult: result})
}

// outboxPruneOutput flattens one prune run next to its directory.
type outboxPruneOutput struct {
	OutboxDir string `json:"outbox_dir"`
	outbox.PruneResult
}

// readToken reads the caller's credential at delivery time. It is never stored
// in the queue, so a rotated or revoked token takes effect on the next flush.
func readToken(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("failed to read token file %s: %w", path, err)
	}
	return strings.TrimSpace(string(b)), nil
}

func defaultGatewayURL() string {
	if url := os.Getenv("AMG_URL"); url != "" {
		return url
	}
	return "http://127.0.0.1:17890"
}

func printJSON(value any) error {
	b, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	fmt.Println(string(b))
	return nil
}
