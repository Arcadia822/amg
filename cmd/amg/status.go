package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/arcadia/amg/pkg/model"
)

// StatusReport is the stable machine document `amg status --json` prints. It is a
// snapshot of this caller's identity and the gateway facts around it: no checks, no
// verdicts and no recommendations, which belong to `amg doctor`.
type StatusReport struct {
	Schema   string          `json:"schema"`
	Gateway  GatewaySnapshot `json:"gateway"`
	Identity StatusIdentity  `json:"identity"`
	Runtime  StatusRuntimes  `json:"runtime"`
}

// StatusIdentity states who the caller is according to its own environment and the
// gateway. State no_identity and not_registered are never reported as active.
type StatusIdentity struct {
	SessionID string `json:"session_id"`
	Source    string `json:"source"`
	State     string `json:"state"`
	Harness   string `json:"harness,omitempty"`
	Workspace string `json:"workspace,omitempty"`
	Title     string `json:"title,omitempty"`
}

// StatusRuntimes counts the execution targets the gateway declares. Known is
// false when the runtime directory could not be read: the counts are then absent
// instead of being reported as zero.
type StatusRuntimes struct {
	Known      bool `json:"known"`
	Registered *int `json:"registered,omitempty"`
	Online     *int `json:"online,omitempty"`
}

const (
	statusSchema = "amg.status.v1"

	identityNoIdentity    = "no_identity"
	identityActive        = "active"
	identityEnded         = "ended"
	identityNotRegistered = "not_registered"
	identityNotSession    = "not_a_session"
	identityUnverified    = "unverified"

	sourceFlag = "flag"
	sourceEnv  = "env"
	sourceNone = "none"
)

type statusOptions struct {
	URL     string
	Session string
	Source  string
	Token   string
	Timeout time.Duration
}

func runStatus(args []string) error {
	f := flag.NewFlagSet("status", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	jsonOut := f.Bool("json", false, "Emit the snapshot as stable JSON on stdout")
	url := f.String("url", os.Getenv("AMG_URL"), "Gateway URL")
	session := f.String("session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	tokenFile := f.String("token-file", "", "Path to private bearer token file (default: AMG_TOKEN_FILE, or the binding for this gateway)")
	timeout := f.Duration("timeout", 5*time.Second, "Per-request timeout")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", f.Args())
	}
	if !*jsonOut {
		return errors.New("only --json output is supported; add --json")
	}
	source := sourceNone
	if strings.TrimSpace(*session) != "" {
		source = sourceEnv
	}
	f.Visit(func(visited *flag.Flag) {
		if visited.Name == "session" {
			source = sourceFlag
		}
	})
	resolvedURL, resolvedToken, err := resolveGatewayCredential(*url, *tokenFile)
	if err != nil {
		return err
	}
	path := strings.TrimSpace(resolvedToken)
	token := ""
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("failed to read token file %s: %w", path, err)
		}
		token = strings.TrimSpace(string(b))
	}
	report, err := status(context.Background(), statusOptions{
		URL:     strings.TrimSpace(resolvedURL),
		Session: strings.TrimSpace(*session),
		Source:  source,
		Token:   token,
		Timeout: *timeout,
	})
	if err != nil {
		return err
	}
	data, marshalErr := json.MarshalIndent(report, "", "  ")
	if marshalErr != nil {
		return fmt.Errorf("failed to encode status report: %w", marshalErr)
	}
	fmt.Println(string(data))
	return nil
}

func status(ctx context.Context, opts statusOptions) (StatusReport, error) {
	opts.URL = strings.TrimSpace(opts.URL)
	if opts.URL == "" {
		opts.URL = "http://127.0.0.1:17890"
	}
	if opts.Timeout <= 0 {
		opts.Timeout = 5 * time.Second
	}
	probe := newGatewayProbe(doctorOptions{
		URL:     opts.URL,
		Session: opts.Session,
		Token:   opts.Token,
		Timeout: opts.Timeout,
	})
	hello, helloErr := probeHello(ctx, probe)
	report := StatusReport{
		Schema:  statusSchema,
		Gateway: gatewaySnapshot(opts.URL, hello, helloErr),
		Identity: StatusIdentity{
			SessionID: opts.Session,
			Source:    opts.Source,
			State:     identityNoIdentity,
		},
	}
	if report.Identity.Source == "" {
		report.Identity.Source = sourceNone
	}
	report.Runtime = statusRuntimes(ctx, probe)
	if opts.Session == "" {
		return report, nil
	}

	subscribers, probeErr := probeSubscribers(ctx, probe)
	if probeErr != nil {
		report.Identity.State = identityUnverified
		return report, nil
	}
	for _, sub := range subscribers {
		if sub.ID != opts.Session {
			continue
		}
		report.Identity.Harness = sub.Harness
		report.Identity.Workspace = sub.Workspace
		report.Identity.Title = sub.Title
		switch {
		case sub.Kind != "session":
			report.Identity.State = identityNotSession
		case sub.Status == "ended":
			report.Identity.State = identityEnded
		default:
			report.Identity.State = identityActive
		}
		return report, nil
	}
	report.Identity.State = identityNotRegistered
	return report, nil
}

func statusRuntimes(ctx context.Context, probe *gatewayProbe) StatusRuntimes {
	body, err := probe.get(ctx, "/api/v1/runtimes")
	if err != nil {
		return StatusRuntimes{}
	}
	var specs []model.RuntimeSpec
	if err := json.Unmarshal(body, &specs); err != nil {
		return StatusRuntimes{}
	}
	registered, online := len(specs), 0
	for _, spec := range specs {
		if spec.Enabled && spec.Online {
			online++
		}
	}
	return StatusRuntimes{Known: true, Registered: &registered, Online: &online}
}
