package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
)

const traceUsage = `amg trace <id> [--json] [--session ID] [--url URL] [--token-file PATH]`

type traceStage struct {
	Timestamp string `json:"timestamp,omitempty"`
	At        string `json:"at,omitempty"`
	Stage     string `json:"stage,omitempty"`
	Kind      string `json:"kind,omitempty"`
	Status    string `json:"status,omitempty"`
	Summary   string `json:"summary,omitempty"`
	Detail    string `json:"detail,omitempty"`
	ID        string `json:"id,omitempty"`
	RefID     string `json:"ref_id,omitempty"`
	Actor     string `json:"actor,omitempty"`
	Target    string `json:"target,omitempty"`
}

type traceDocument struct {
	Schema      string          `json:"schema"`
	Query       string          `json:"query"`
	MatchedKind string          `json:"matched_kind"`
	Summary     json.RawMessage `json:"summary,omitempty"`
	Timeline    []traceStage    `json:"timeline"`
	RelatedIDs  map[string]any  `json:"related_ids,omitempty"`
}

func runTrace(args []string) error {
	if len(args) > 0 && (args[0] == "help" || args[0] == "--help" || args[0] == "-h") {
		fmt.Println(traceUsage)
		return nil
	}
	var rawURL, session, tokenFile string
	var jsonOut bool
	f := flag.NewFlagSet("trace", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&rawURL, "url", os.Getenv("AMG_URL"), "Gateway URL")
	f.StringVar(&session, "session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	f.StringVar(&tokenFile, "token-file", os.Getenv("AMG_TOKEN_FILE"), "Path to private bearer token file")
	f.BoolVar(&jsonOut, "json", false, "Print raw amg.trace.v1 JSON")

	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(traceUsage)
			return nil
		}
		return err
	}
	if len(pos) != 1 || strings.TrimSpace(pos[0]) == "" {
		return fmt.Errorf("trace requires ID\n%s", traceUsage)
	}
	id := strings.TrimSpace(pos[0])

	client, err := newCLIClient(rawURL, tokenFile, session)
	if err != nil {
		return err
	}
	body, err := client.do("GET", "/api/v1/trace/"+pathEscape(id), nil, nil)
	if err != nil {
		return err
	}
	if jsonOut {
		printPrettyJSON(body)
		return nil
	}

	var doc traceDocument
	if err := json.Unmarshal(body, &doc); err != nil {
		return fmt.Errorf("invalid trace document from gateway: %w", err)
	}
	printTraceHuman(os.Stdout, doc)
	return nil
}

func printTraceHuman(w *os.File, doc traceDocument) {
	query := doc.Query
	if query == "" {
		query = "(unknown)"
	}
	kind := doc.MatchedKind
	if kind == "" {
		kind = "unknown"
	}
	fmt.Fprintf(w, "Trace: %s (%s)\n", query, kind)
	printTraceSummary(w, doc.Summary)
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Timeline:")
	if len(doc.Timeline) == 0 {
		fmt.Fprintln(w, "  (no timeline stages recorded)")
	} else {
		for _, stage := range doc.Timeline {
			ts := strings.TrimSpace(stage.Timestamp)
			if ts == "" {
				ts = strings.TrimSpace(stage.At)
			}
			if ts == "" {
				ts = "-"
			}
			tag := strings.TrimSpace(stage.Kind)
			if tag == "" {
				tag = "-"
			}
			name := strings.TrimSpace(stage.Stage)
			if name == "" {
				name = strings.TrimSpace(stage.Status)
			} else if strings.TrimSpace(stage.Status) != "" && stage.Status != stage.Stage {
				name = name + ":" + stage.Status
			}
			if name == "" {
				name = "-"
			}
			summary := strings.TrimSpace(stage.Summary)
			if summary == "" {
				summary = strings.TrimSpace(stage.Detail)
			}
			ref := strings.TrimSpace(stage.ID)
			if ref == "" {
				ref = strings.TrimSpace(stage.RefID)
			}
			line := fmt.Sprintf("  %s  [%-10s]  %-14s  %s", ts, tag, name, summary)
			if ref != "" {
				line += fmt.Sprintf(" (%s)", ref)
			}
			actor := strings.TrimSpace(stage.Actor)
			target := strings.TrimSpace(stage.Target)
			switch {
			case actor != "" && target != "":
				line += fmt.Sprintf(" [%s -> %s]", actor, target)
			case actor != "":
				line += fmt.Sprintf(" [by %s]", actor)
			case target != "":
				line += fmt.Sprintf(" [-> %s]", target)
			}
			fmt.Fprintln(w, strings.TrimRight(line, " "))
		}
	}
	printTraceRelatedIDs(w, doc.RelatedIDs)
}

func printTraceSummary(w *os.File, raw json.RawMessage) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return
	}
	var str string
	if json.Unmarshal([]byte(trimmed), &str) == nil {
		if strings.TrimSpace(str) != "" {
			fmt.Fprintf(w, "Summary: %s\n", str)
		}
		return
	}
	var obj map[string]any
	if json.Unmarshal([]byte(trimmed), &obj) == nil {
		if len(obj) == 0 {
			return
		}
		fmt.Fprintln(w, "Summary:")
		keys := make([]string, 0, len(obj))
		for k := range obj {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Fprintf(w, "  %s: %s\n", k, formatTraceValue(obj[k]))
		}
		return
	}
	fmt.Fprintf(w, "Summary: %s\n", trimmed)
}

func formatTraceValue(v any) string {
	switch typed := v.(type) {
	case string:
		return typed
	case []any:
		items := make([]string, 0, len(typed))
		for _, item := range typed {
			s := strings.TrimSpace(formatTraceValue(item))
			if s != "" {
				items = append(items, s)
			}
		}
		return strings.Join(items, ", ")
	case map[string]any:
		b, err := json.Marshal(typed)
		if err == nil {
			return string(b)
		}
		return fmt.Sprint(typed)
	default:
		if v == nil {
			return ""
		}
		return fmt.Sprint(v)
	}
}

func printTraceRelatedIDs(w *os.File, related map[string]any) {
	if len(related) == 0 {
		return
	}
	fmt.Fprintln(w)
	fmt.Fprintln(w, "Related IDs:")
	keys := make([]string, 0, len(related))
	for k := range related {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		formatted := strings.TrimSpace(formatTraceValue(related[k]))
		if formatted != "" {
			fmt.Fprintf(w, "  %s: %s\n", k, formatted)
		}
	}
}
