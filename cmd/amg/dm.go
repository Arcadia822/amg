package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
)

const dmUsage = `amg dm ls [--status active|closed] [--peer PEER] [--session ID] [--url URL] [--token-file PATH] [--json]
amg dm open <peer> [--id SLUG] [--title T] [--session ID] [--url URL] [--token-file PATH] [--json]
amg dm send <dm_id_or_peer> <message> [--session ID] [--operation-id ID] [--url URL] [--token-file PATH] [--json]
amg dm read <dm_id_or_peer> [--after-seq N] [--limit N] [--session ID] [--url URL] [--token-file PATH] [--json]
amg dm close <dm_id_or_peer> [--reason R] [--session ID] [--url URL] [--token-file PATH] [--json]`

// Wire structs matching the Phase 3 1v1 Agent DM HTTP contract.
type dmPeer struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

func (p dmPeer) String() string {
	if p.Kind == "" {
		return p.ID
	}
	if p.ID == "" {
		return p.Kind
	}
	return p.Kind + ":" + p.ID
}

type dmRecord struct {
	ID               string         `json:"id"`
	PairKey          string         `json:"pair_key,omitempty"`
	PeerA            dmPeer         `json:"peer_a"`
	PeerB            dmPeer         `json:"peer_b"`
	Title            string         `json:"title,omitempty"`
	Status           string         `json:"status"`
	Stopped          bool           `json:"stopped"`
	StoppedBy        string         `json:"stopped_by,omitempty"`
	StoppedAt        *time.Time     `json:"stopped_at,omitempty"`
	CreatedByOwner   string         `json:"created_by_owner,omitempty"`
	CreatedBySession string         `json:"created_by_session,omitempty"`
	ClosedBy         string         `json:"closed_by,omitempty"`
	CloseReason      string         `json:"close_reason,omitempty"`
	ClosedAt         *time.Time     `json:"closed_at,omitempty"`
	Metadata         map[string]any `json:"metadata,omitempty"`
	CreatedAt        time.Time      `json:"created_at"`
	UpdatedAt        time.Time      `json:"updated_at"`
}

type dmMessage struct {
	Seq             int64          `json:"seq"`
	ID              string         `json:"id"`
	DMID            string         `json:"dm_id"`
	SenderKind      string         `json:"sender_kind"`
	SenderID        string         `json:"sender_id"`
	SenderSessionID string         `json:"sender_session_id,omitempty"`
	Body            string         `json:"body"`
	Metadata        map[string]any `json:"metadata,omitempty"`
	OperationID     string         `json:"operation_id,omitempty"`
	DeliveryState   string         `json:"delivery_state,omitempty"`
	CreatedAt       time.Time      `json:"created_at"`
}

type dmListResponse struct {
	DMs []dmRecord `json:"dms"`
}

type dmMessagesResponse struct {
	DMID     string      `json:"dm_id,omitempty"`
	Status   string      `json:"status,omitempty"`
	Stopped  bool        `json:"stopped,omitempty"`
	Messages []dmMessage `json:"messages"`
}

type dmOpenPayload struct {
	Peer  string `json:"peer"`
	ID    string `json:"id,omitempty"`
	Title string `json:"title,omitempty"`
}

type dmSendPayload struct {
	Body string `json:"body"`
}

type dmClosePayload struct {
	Reason string `json:"reason,omitempty"`
}

func runDM(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Println(dmUsage)
		return nil
	}
	switch args[0] {
	case "ls", "list":
		return runDMList(args[1:])
	case "open":
		return runDMOpen(args[1:])
	case "send":
		return runDMSend(args[1:])
	case "read":
		return runDMRead(args[1:])
	case "close":
		return runDMClose(args[1:])
	default:
		return fmt.Errorf("unknown dm subcommand %q\n%s", args[0], dmUsage)
	}
}

func runDMList(args []string) error {
	var rawURL, tokenFile, session, status, peer string
	var jsonOut bool
	f := flag.NewFlagSet("dm ls", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.StringVar(&status, "status", "", "Filter by status: active or closed")
	f.StringVar(&peer, "peer", "", "Filter by peer (e.g. luna, agent:luna, session:<id>)")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(dmUsage)
			return nil
		}
		return err
	}
	if len(pos) != 0 {
		return fmt.Errorf("dm ls takes no positional arguments\n%s", dmUsage)
	}

	status = strings.TrimSpace(status)
	if status != "" && status != "active" && status != "closed" {
		return fmt.Errorf("invalid --status %q: must be active or closed", status)
	}

	q := url.Values{}
	if status != "" {
		q.Set("status", status)
	}
	if p := strings.TrimSpace(peer); p != "" {
		q.Set("peer", p)
	}
	path := "/api/v1/dms"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}

	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.do(http.MethodGet, path, nil, nil)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	var out dmListResponse
	if err := json.Unmarshal(resp, &out); err != nil {
		return fmt.Errorf("invalid dm list response: %w", err)
	}
	if len(out.DMs) == 0 {
		fmt.Println("No DMs found.")
		return nil
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tPEERS\tSTATUS\tUPDATED\tTITLE")
	for _, dm := range out.DMs {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n",
			dm.ID,
			formatDMPeers(dm),
			formatDMStatus(dm),
			formatDMUpdated(dm.UpdatedAt),
			dashIfEmpty(dm.Title),
		)
	}
	return tw.Flush()
}

func runDMOpen(args []string) error {
	var rawURL, tokenFile, session, idSlug, title string
	var jsonOut bool
	f := flag.NewFlagSet("dm open", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.StringVar(&idSlug, "id", "", "Optional readable DM ID slug")
	f.StringVar(&title, "title", "", "Optional DM title")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(dmUsage)
			return nil
		}
		return err
	}
	if len(pos) != 1 || strings.TrimSpace(pos[0]) == "" {
		return fmt.Errorf("dm open requires <peer>\n%s", dmUsage)
	}

	payload := dmOpenPayload{
		Peer:  strings.TrimSpace(pos[0]),
		ID:    strings.TrimSpace(idSlug),
		Title: strings.TrimSpace(title),
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.do(http.MethodPost, "/api/v1/dms", body, nil)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	var dm dmRecord
	if err := json.Unmarshal(resp, &dm); err != nil {
		return fmt.Errorf("invalid dm open response: %w", err)
	}
	fmt.Printf("DM %s: %s\n", dashIfEmpty(formatDMStatus(dm)), dashIfEmpty(dm.ID))
	fmt.Printf("  Peers:  %s\n", formatDMPeers(dm))
	if dm.Title != "" {
		fmt.Printf("  Title:  %s\n", dm.Title)
	}
	return nil
}

func runDMSend(args []string) error {
	var rawURL, tokenFile, session, operationID string
	var jsonOut bool
	f := flag.NewFlagSet("dm send", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.StringVar(&operationID, "operation-id", os.Getenv("AMG_OPERATION_ID"), "Idempotency key for retry deduplication")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(dmUsage)
			return nil
		}
		return err
	}
	if len(pos) != 2 || strings.TrimSpace(pos[0]) == "" || strings.TrimSpace(pos[1]) == "" {
		return fmt.Errorf("dm send requires <dm_id_or_peer> <message>\n%s", dmUsage)
	}
	target := strings.TrimSpace(pos[0])
	message := pos[1]

	body, err := json.Marshal(dmSendPayload{Body: message})
	if err != nil {
		return err
	}
	var headers map[string]string
	if opID := strings.TrimSpace(operationID); opID != "" {
		headers = map[string]string{"Idempotency-Key": opID}
	}

	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.do(http.MethodPost, "/api/v1/dms/"+pathEscape(target)+"/messages", body, headers)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	var msg dmMessage
	if err := json.Unmarshal(resp, &msg); err != nil {
		return fmt.Errorf("invalid dm send response: %w", err)
	}
	var b strings.Builder
	b.WriteString("Sent")
	if msg.Seq > 0 {
		fmt.Fprintf(&b, " #%d", msg.Seq)
	}
	if msg.ID != "" {
		fmt.Fprintf(&b, " (%s)", msg.ID)
	}
	if msg.DeliveryState != "" {
		fmt.Fprintf(&b, " [%s]", msg.DeliveryState)
	}
	if msg.DMID != "" {
		fmt.Fprintf(&b, " to %s", msg.DMID)
	}
	fmt.Println(b.String())
	return nil
}

func runDMRead(args []string) error {
	var rawURL, tokenFile, session string
	var afterSeq int64
	var limit int
	var jsonOut bool
	f := flag.NewFlagSet("dm read", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.Int64Var(&afterSeq, "after-seq", 0, "Return messages strictly after this sequence number")
	f.IntVar(&limit, "limit", 0, "Maximum number of messages to return (1-200)")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(dmUsage)
			return nil
		}
		return err
	}
	if len(pos) != 1 || strings.TrimSpace(pos[0]) == "" {
		return fmt.Errorf("dm read requires <dm_id_or_peer>\n%s", dmUsage)
	}
	if afterSeq < 0 {
		return fmt.Errorf("invalid --after-seq %d: must be >= 0", afterSeq)
	}
	limitSet := false
	f.Visit(func(fl *flag.Flag) {
		if fl.Name == "limit" {
			limitSet = true
		}
	})
	if limitSet && (limit < 1 || limit > 200) {
		return fmt.Errorf("invalid --limit %d: must be between 1 and 200", limit)
	}

	target := strings.TrimSpace(pos[0])
	q := url.Values{}
	if afterSeq > 0 {
		q.Set("after_seq", strconv.FormatInt(afterSeq, 10))
	}
	if limitSet {
		q.Set("limit", strconv.Itoa(limit))
	}
	path := "/api/v1/dms/" + pathEscape(target) + "/messages"
	if enc := q.Encode(); enc != "" {
		path += "?" + enc
	}

	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.do(http.MethodGet, path, nil, nil)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	var out dmMessagesResponse
	if err := json.Unmarshal(resp, &out); err != nil {
		return fmt.Errorf("invalid dm messages response: %w", err)
	}
	if len(out.Messages) == 0 {
		id := dashIfEmpty(out.DMID)
		if id == "-" {
			id = target
		}
		fmt.Printf("No messages in DM %s.\n", id)
		return nil
	}
	for _, msg := range out.Messages {
		fmt.Printf("#%d [%s] %s: %s\n",
			msg.Seq,
			formatDMMessageTime(msg.CreatedAt),
			formatDMSender(msg),
			msg.Body,
		)
	}
	return nil
}

func runDMClose(args []string) error {
	var rawURL, tokenFile, session, reason string
	var jsonOut bool
	f := flag.NewFlagSet("dm close", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.StringVar(&reason, "reason", "", "Optional close reason")
	f.BoolVar(&jsonOut, "json", false, "Print raw JSON response")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(dmUsage)
			return nil
		}
		return err
	}
	if len(pos) != 1 || strings.TrimSpace(pos[0]) == "" {
		return fmt.Errorf("dm close requires <dm_id_or_peer>\n%s", dmUsage)
	}
	target := strings.TrimSpace(pos[0])

	body, err := json.Marshal(dmClosePayload{Reason: strings.TrimSpace(reason)})
	if err != nil {
		return err
	}

	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	resp, err := client.do(http.MethodPost, "/api/v1/dms/"+pathEscape(target)+"/close", body, nil)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(resp)
		return nil
	}
	var dm dmRecord
	if err := json.Unmarshal(resp, &dm); err != nil {
		return fmt.Errorf("invalid dm close response: %w", err)
	}
	id := dm.ID
	if id == "" {
		id = target
	}
	fmt.Printf("DM %s closed.\n", id)
	if dm.CloseReason != "" {
		fmt.Printf("  Reason: %s\n", dm.CloseReason)
	}
	return nil
}

func formatDMPeers(dm dmRecord) string {
	a := dashIfEmpty(dm.PeerA.String())
	b := dashIfEmpty(dm.PeerB.String())
	return a + " <-> " + b
}

func formatDMStatus(dm dmRecord) string {
	st := dashIfEmpty(dm.Status)
	if dm.Stopped && dm.Status != "closed" {
		return st + " (stopped)"
	}
	return st
}

func formatDMUpdated(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format("2006-01-02 15:04:05")
}

func formatDMMessageTime(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.UTC().Format("2006-01-02 15:04:05")
}

func formatDMSender(msg dmMessage) string {
	if msg.SenderKind != "" && msg.SenderID != "" {
		return msg.SenderKind + ":" + msg.SenderID
	}
	if msg.SenderID != "" {
		return msg.SenderID
	}
	if msg.SenderSessionID != "" {
		return "session:" + msg.SenderSessionID
	}
	return "-"
}
