package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/clientconfig"
	"github.com/arcadia/amg/pkg/model"
)

// StatusReport is the stable machine document `amg status --json` prints. It is a
// snapshot of this caller's identity and the gateway facts around it: no checks, no
// verdicts and no recommendations, which belong to `amg doctor`.
type StatusReport struct {
	Schema       string          `json:"schema"`
	ConfigSource string          `json:"config_source,omitempty"`
	Gateway      GatewaySnapshot `json:"gateway"`
	Identity     StatusIdentity  `json:"identity"`
	Sessions     *StatusSessions `json:"sessions,omitempty"`
	Runtime      StatusRuntimes  `json:"runtime"`
	Channels     *StatusChannels `json:"channels,omitempty"`
	Work         *StatusWork     `json:"work,omitempty"`
}

// StatusIdentity states who the caller is according to its own environment and the
// gateway. State no_identity and not_registered are never reported as active.
type StatusIdentity struct {
	SessionID string `json:"session_id"`
	OwnerID   string `json:"owner_id,omitempty"`
	Source    string `json:"source"`
	State     string `json:"state"`
	Harness   string `json:"harness,omitempty"`
	Workspace string `json:"workspace,omitempty"`
	Title     string `json:"title,omitempty"`
	Connected *bool  `json:"connected,omitempty"`
}

// StatusSessions summarizes registered agents, sessions, live endpoints, and
// held mail counts when the gateway exposes them.
type StatusSessions struct {
	ActiveSessions    int  `json:"active_sessions"`
	EndedSessions     int  `json:"ended_sessions"`
	Agents            int  `json:"agents"`
	ConnectedSessions int  `json:"connected_sessions"`
	MailHoldsTotal    *int `json:"mail_holds_total,omitempty"`
	MailHoldsMine     *int `json:"mail_holds_mine,omitempty"`
}

// StatusRuntimes counts the execution targets the gateway declares. Known is
// false when the runtime directory could not be read: the counts are then absent
// instead of being reported as zero.
type StatusRuntimes struct {
	Known      bool                `json:"known"`
	Registered *int                `json:"registered,omitempty"`
	Online     *int                `json:"online,omitempty"`
	Runtimes   []StatusRuntimeItem `json:"runtimes,omitempty"`
}

// StatusRuntimeItem is one concise runtime entry for status display.
type StatusRuntimeItem struct {
	ID        string   `json:"id"`
	Name      string   `json:"name,omitempty"`
	Enabled   bool     `json:"enabled"`
	Online    bool     `json:"online"`
	Harnesses []string `json:"harnesses,omitempty"`
	Error     string   `json:"error,omitempty"`
}

// StatusChannels summarizes bot-channel support, binding, and verification facts
// across apps returned by GET /api/v1/channels.
type StatusChannels struct {
	Apps []StatusChannelApp `json:"apps"`
}

// StatusChannelApp holds per-app supported/bound/verified counts and bindings.
type StatusChannelApp struct {
	AppID     string                  `json:"app_id"`
	AppName   string                  `json:"app_name,omitempty"`
	Supported bool                    `json:"supported"`
	Bound     int                     `json:"bound"`
	Verified  int                     `json:"verified"`
	Resources []StatusChannelResource `json:"resources,omitempty"`
}

// StatusChannelResource is one readable resource-to-owner channel binding.
type StatusChannelResource struct {
	ResourceID string `json:"resource_id"`
	Name       string `json:"name,omitempty"`
	OwnerID    string `json:"owner_id,omitempty"`
	Bound      bool   `json:"bound"`
	Verified   bool   `json:"verified"`
}

// StatusWork summarizes active work and attention counts.
type StatusWork struct {
	ActiveTasks    *int `json:"active_tasks,omitempty"`
	PreparingTasks *int `json:"preparing_tasks,omitempty"`
	ActiveGroups   *int `json:"active_groups,omitempty"`
	ActiveDMs      *int `json:"active_dms,omitempty"`
	Unread         *int `json:"unread,omitempty"`
	NeedsYou       *int `json:"needs_you,omitempty"`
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
	URL          string
	ConfigSource string
	Session      string
	Source       string
	Token        string
	Timeout      time.Duration
}

func runStatus(args []string) error {
	f := flag.NewFlagSet("status", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	jsonOut := f.Bool("json", false, "Emit the snapshot as stable JSON on stdout")
	url := f.String("url", "", "Gateway URL (default: AMG_URL, persisted binding, or http://127.0.0.1:17890)")
	session := f.String("session", os.Getenv("AMG_SESSION_ID"), "Harness Session ID")
	tokenFile := f.String("token-file", "", "Path to private bearer token file (default: AMG_TOKEN_FILE, or the binding for this gateway)")
	timeout := f.Duration("timeout", 5*time.Second, "Per-request timeout")
	f.Usage = func() {
		fmt.Fprintln(f.Output(), "Usage: amg status [--json] [--url URL] [--session ID] [--token-file PATH] [--timeout 5s]")
		f.PrintDefaults()
	}
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			f.Usage()
			return nil
		}
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", f.Args())
	}
	source := sourceNone
	if strings.TrimSpace(*session) != "" {
		source = sourceEnv
	}
	urlFlagSet := false
	f.Visit(func(visited *flag.Flag) {
		switch visited.Name {
		case "session":
			source = sourceFlag
		case "url":
			urlFlagSet = true
		}
	})
	urlArg := ""
	if urlFlagSet {
		urlArg = *url
	}
	resolvedURL, configSource, err := clientconfig.ResolveURL(urlArg)
	if err != nil {
		return err
	}
	resolvedToken, _, err := clientconfig.ResolveTokenFor(resolvedURL, *tokenFile)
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
		URL:          strings.TrimSpace(resolvedURL),
		ConfigSource: configSource,
		Session:      strings.TrimSpace(*session),
		Source:       source,
		Token:        token,
		Timeout:      *timeout,
	})
	if err != nil {
		return err
	}
	if *jsonOut {
		data, marshalErr := json.MarshalIndent(report, "", "  ")
		if marshalErr != nil {
			return fmt.Errorf("failed to encode status report: %w", marshalErr)
		}
		fmt.Println(string(data))
		return nil
	}
	fmt.Print(formatStatusHuman(report))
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
		Schema:       statusSchema,
		ConfigSource: opts.ConfigSource,
		Gateway:      gatewaySnapshot(opts.URL, hello, helloErr),
		Identity: StatusIdentity{
			SessionID: opts.Session,
			Source:    opts.Source,
			State:     identityNoIdentity,
		},
	}
	if report.Identity.Source == "" {
		report.Identity.Source = sourceNone
	}
	// When the gateway did not answer at all, avoid stalling across every
	// secondary endpoint.
	if !report.Gateway.Reachable {
		if opts.Session != "" {
			report.Identity.State = identityUnverified
		}
		return report, nil
	}

	report.Runtime = statusRuntimes(ctx, probe)

	subscribers, subErr := probeSubscribers(ctx, probe)
	if subErr == nil {
		sessions := &StatusSessions{}
		for _, sub := range subscribers {
			switch sub.Kind {
			case "agent":
				sessions.Agents++
			case "session":
				if sub.Status == "ended" {
					sessions.EndedSessions++
				} else {
					sessions.ActiveSessions++
					if sub.Connected {
						sessions.ConnectedSessions++
					}
				}
			}
			if opts.Session != "" && sub.ID == opts.Session {
				report.Identity.OwnerID = sub.OwnerID
				report.Identity.Harness = sub.Harness
				report.Identity.Workspace = sub.Workspace
				report.Identity.Title = sub.Title
				connected := sub.Connected
				report.Identity.Connected = &connected
				switch {
				case sub.Kind != "session":
					report.Identity.State = identityNotSession
				case sub.Status == "ended":
					report.Identity.State = identityEnded
				default:
					report.Identity.State = identityActive
				}
			}
		}
		if opts.Session != "" && report.Identity.State == identityNoIdentity {
			report.Identity.State = identityNotRegistered
		}
		report.Sessions = sessions
	} else if opts.Session != "" {
		report.Identity.State = identityUnverified
	}

	if channels, chErr := probeChannels(ctx, probe); chErr == nil {
		report.Channels = summarizeStatusChannels(channels)
	}

	work := &StatusWork{}
	hasWork := false
	diagHadActiveDMs := false

	if diag, diagErr := probeStatusDiagnosticsSummary(ctx, probe); diagErr == nil {
		if diag.MailHolds != nil {
			if report.Sessions == nil {
				report.Sessions = &StatusSessions{}
			}
			total := diag.MailHolds.HeldTotal
			report.Sessions.MailHoldsTotal = &total
			ownerKey := report.Identity.OwnerID
			if ownerKey == "" && opts.Session != "" {
				ownerKey = opts.Session
			}
			if ownerKey != "" {
				mine := 0
				if diag.MailHolds.ByOwner != nil {
					mine = diag.MailHolds.ByOwner[ownerKey]
				}
				report.Sessions.MailHoldsMine = &mine
			}
		}
		if diag.Tasks != nil {
			active := diag.Tasks.Active
			preparing := diag.Tasks.Preparing
			work.ActiveTasks = &active
			work.PreparingTasks = &preparing
			hasWork = true
		}
		if diag.Unread != nil && opts.Session != "" {
			unread := diag.Unread.Total
			work.Unread = &unread
			hasWork = true
		}
		if diag.ActiveDMs != nil {
			diagHadActiveDMs = true
			if *diag.ActiveDMs > 0 {
				activeDMs := *diag.ActiveDMs
				work.ActiveDMs = &activeDMs
				hasWork = true
			}
		}
	}

	if groupsCount, grpErr := probeActiveGroupCount(ctx, probe); grpErr == nil {
		work.ActiveGroups = &groupsCount
		hasWork = true
	}

	if !diagHadActiveDMs {
		if dmCount, dmErr := probeActiveDMCount(ctx, probe); dmErr == nil && dmCount > 0 {
			work.ActiveDMs = &dmCount
			hasWork = true
		}
	}

	if needsYou, ovErr := probeOverviewNeedsYou(ctx, probe); ovErr == nil && needsYou != nil {
		work.NeedsYou = needsYou
		hasWork = true
	}

	if hasWork {
		report.Work = work
	}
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
	items := make([]StatusRuntimeItem, 0, len(specs))
	for _, spec := range specs {
		if spec.Enabled && spec.Online {
			online++
		}
		harnesses := append([]string(nil), spec.Harnesses...)
		sort.Strings(harnesses)
		items = append(items, StatusRuntimeItem{
			ID:        spec.ID,
			Name:      spec.Name,
			Enabled:   spec.Enabled,
			Online:    spec.Online,
			Harnesses: harnesses,
			Error:     spec.Error,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].ID < items[j].ID
	})
	return StatusRuntimes{
		Known:      true,
		Registered: &registered,
		Online:     &online,
		Runtimes:   items,
	}
}

func summarizeStatusChannels(channels []model.BotChannel) *StatusChannels {
	apps := make([]StatusChannelApp, 0, len(channels))
	for _, ch := range channels {
		app := StatusChannelApp{
			AppID:     ch.AppID,
			AppName:   ch.AppName,
			Supported: ch.Supported,
		}
		for _, res := range ch.Resources {
			if res.Bound {
				app.Bound++
			}
			if res.Verified {
				app.Verified++
			}
			app.Resources = append(app.Resources, StatusChannelResource{
				ResourceID: res.ResourceID,
				Name:       res.Name,
				OwnerID:    res.OwnerID,
				Bound:      res.Bound,
				Verified:   res.Verified,
			})
		}
		sort.Slice(app.Resources, func(i, j int) bool {
			return app.Resources[i].ResourceID < app.Resources[j].ResourceID
		})
		apps = append(apps, app)
	}
	sort.Slice(apps, func(i, j int) bool {
		return apps[i].AppID < apps[j].AppID
	})
	return &StatusChannels{Apps: apps}
}

type statusDiagnosticsSummary struct {
	diagnosticsSummary
	ActiveDMs *int `json:"active_dms,omitempty"`
}

func probeStatusDiagnosticsSummary(ctx context.Context, probe *gatewayProbe) (statusDiagnosticsSummary, *probeError) {
	body, err := probe.get(ctx, "/api/v1/diagnostics/summary")
	if err != nil {
		return statusDiagnosticsSummary{}, err
	}
	var summary statusDiagnosticsSummary
	if err := json.Unmarshal(body, &summary); err != nil {
		return statusDiagnosticsSummary{}, &probeError{kind: probeInvalid, err: err}
	}
	return summary, nil
}

func probeActiveGroupCount(ctx context.Context, probe *gatewayProbe) (int, *probeError) {
	body, err := probe.get(ctx, "/api/v1/groups?status=active")
	if err != nil {
		return 0, err
	}
	var payload struct {
		Groups []model.Group `json:"groups"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return 0, &probeError{kind: probeInvalid, err: err}
	}
	return len(payload.Groups), nil
}

func probeActiveDMCount(ctx context.Context, probe *gatewayProbe) (int, *probeError) {
	body, err := probe.get(ctx, "/api/v1/dms?status=active")
	if err != nil {
		return 0, err
	}
	var payload dmListResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		return 0, &probeError{kind: probeInvalid, err: err}
	}
	return len(payload.DMs), nil
}

func probeOverviewNeedsYou(ctx context.Context, probe *gatewayProbe) (*int, *probeError) {
	body, err := probe.get(ctx, "/api/v1/overview")
	if err != nil {
		return nil, err
	}
	var payload struct {
		Available bool `json:"available"`
		Totals    struct {
			NeedsYou int `json:"needs_you"`
		} `json:"totals"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, &probeError{kind: probeInvalid, err: err}
	}
	if !payload.Available {
		return nil, nil
	}
	n := payload.Totals.NeedsYou
	return &n, nil
}

func formatStatusHuman(report StatusReport) string {
	var b strings.Builder

	// 1. Connection & Identity
	b.WriteString("1. Connection & Identity\n")
	reach := "unreachable"
	if report.Gateway.Reachable {
		reach = "reachable"
	}
	src := report.ConfigSource
	if src == "" {
		src = "default"
	}
	fmt.Fprintf(&b, "   Gateway:   %s (source: %s)  %s\n", redactUserinfo(report.Gateway.URL), src, reach)
	if report.Gateway.Reachable && report.Gateway.Error == "" {
		name := report.Gateway.Name
		if name == "" {
			name = "amg"
		}
		fmt.Fprintf(&b, "   Server:    %s %s  protocol %s (cli %s)  mode %s\n",
			name, report.Gateway.Version, report.Gateway.Protocol, report.Gateway.SupportedProtocol, report.Gateway.Mode)
	} else if report.Gateway.Error != "" {
		fmt.Fprintf(&b, "   Error:     %s\n", redactUserinfo(report.Gateway.Error))
	}
	idLabel := report.Identity.SessionID
	if idLabel == "" {
		idLabel = "none"
	}
	fmt.Fprintf(&b, "   Identity:  %s (source: %s, state: %s)\n", idLabel, report.Identity.Source, report.Identity.State)
	var idDetails []string
	if report.Identity.OwnerID != "" {
		idDetails = append(idDetails, "owner: "+report.Identity.OwnerID)
	}
	if report.Identity.Harness != "" {
		idDetails = append(idDetails, "harness: "+report.Identity.Harness)
	}
	if report.Identity.Workspace != "" {
		idDetails = append(idDetails, "workspace: "+report.Identity.Workspace)
	}
	if len(idDetails) > 0 {
		fmt.Fprintf(&b, "              %s\n", strings.Join(idDetails, "  "))
	}

	// 2. Agents & Sessions
	b.WriteString("\n2. Agents & Sessions\n")
	switch {
	case !report.Gateway.Reachable:
		b.WriteString("   Unavailable (gateway unreachable)\n")
	case report.Sessions == nil:
		b.WriteString("   Unavailable\n")
	default:
		fmt.Fprintf(&b, "   Sessions:  %d active (%d live endpoint), %d ended\n",
			report.Sessions.ActiveSessions, report.Sessions.ConnectedSessions, report.Sessions.EndedSessions)
		fmt.Fprintf(&b, "   Agents:    %d registered\n", report.Sessions.Agents)
		if report.Sessions.MailHoldsTotal != nil {
			if report.Sessions.MailHoldsMine != nil {
				fmt.Fprintf(&b, "   Mail Hold: %d total (%d mine)\n", *report.Sessions.MailHoldsTotal, *report.Sessions.MailHoldsMine)
			} else {
				fmt.Fprintf(&b, "   Mail Hold: %d total\n", *report.Sessions.MailHoldsTotal)
			}
		} else {
			b.WriteString("   Mail Hold: unavailable\n")
		}
	}

	// 3. Online Runners / Runtimes
	b.WriteString("\n3. Online Runners / Runtimes\n")
	switch {
	case !report.Runtime.Known:
		if !report.Gateway.Reachable {
			b.WriteString("   Unknown (gateway unreachable)\n")
		} else {
			b.WriteString("   Unknown\n")
		}
	case report.Runtime.Registered == nil || *report.Runtime.Registered == 0:
		b.WriteString("   None registered\n")
	default:
		fmt.Fprintf(&b, "   Runtimes:  %d/%d online\n", *report.Runtime.Online, *report.Runtime.Registered)
		for _, rt := range report.Runtime.Runtimes {
			state := "offline"
			switch {
			case !rt.Enabled:
				state = "disabled"
			case rt.Online:
				state = "online"
			}
			harnesses := "any"
			if len(rt.Harnesses) > 0 {
				harnesses = strings.Join(rt.Harnesses, ", ")
			}
			line := fmt.Sprintf("     - %s  %s  harnesses: %s", rt.ID, state, harnesses)
			if rt.Error != "" && !rt.Online && rt.Enabled {
				line += fmt.Sprintf("  (%s)", rt.Error)
			}
			b.WriteString(line + "\n")
		}
	}

	// 4. Channels
	b.WriteString("\n4. Channels\n")
	switch {
	case !report.Gateway.Reachable:
		b.WriteString("   Unavailable (gateway unreachable)\n")
	case report.Channels == nil:
		b.WriteString("   Unavailable\n")
	case len(report.Channels.Apps) == 0:
		b.WriteString("   None declared\n")
	default:
		for _, app := range report.Channels.Apps {
			sup := "no"
			if app.Supported {
				sup = "yes"
			}
			label := app.AppID
			if app.AppName != "" && app.AppName != app.AppID {
				label = fmt.Sprintf("%s (%s)", app.AppID, app.AppName)
			}
			fmt.Fprintf(&b, "   - %s: supported=%s  bound=%d  verified=%d\n", label, sup, app.Bound, app.Verified)
			for _, res := range app.Resources {
				owner := res.OwnerID
				if owner == "" {
					owner = "unbound"
				}
				state := "unbound"
				switch {
				case res.Verified:
					state = "verified"
				case res.Bound:
					state = "bound"
				}
				resLabel := res.ResourceID
				if res.Name != "" && res.Name != res.ResourceID {
					resLabel = fmt.Sprintf("%s (%s)", res.ResourceID, res.Name)
				}
				fmt.Fprintf(&b, "       %s -> %s  [%s]\n", resLabel, owner, state)
			}
		}
	}

	// 5. Active Work & Attention
	b.WriteString("\n5. Active Work & Attention\n")
	switch {
	case !report.Gateway.Reachable:
		b.WriteString("   Unavailable (gateway unreachable)\n")
	case report.Work == nil:
		b.WriteString("   Unavailable\n")
	default:
		if report.Work.ActiveTasks != nil {
			if report.Work.PreparingTasks != nil && *report.Work.PreparingTasks > 0 {
				fmt.Fprintf(&b, "   Tasks:     %d active (%d preparing)\n", *report.Work.ActiveTasks, *report.Work.PreparingTasks)
			} else {
				fmt.Fprintf(&b, "   Tasks:     %d active\n", *report.Work.ActiveTasks)
			}
		}
		if report.Work.ActiveGroups != nil {
			fmt.Fprintf(&b, "   Groups:    %d active\n", *report.Work.ActiveGroups)
		}
		if report.Work.ActiveDMs != nil && *report.Work.ActiveDMs > 0 {
			fmt.Fprintf(&b, "   DMs:       %d active\n", *report.Work.ActiveDMs)
		}
		if report.Work.Unread != nil {
			fmt.Fprintf(&b, "   Unread:    %d\n", *report.Work.Unread)
		}
		if report.Work.NeedsYou != nil {
			fmt.Fprintf(&b, "   Needs You: %d\n", *report.Work.NeedsYou)
		}
	}

	return b.String()
}
