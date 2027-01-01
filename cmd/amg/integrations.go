package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"text/tabwriter"
	"time"

	"github.com/arcadia/amg/internal/clientconfig"
	"github.com/arcadia/amg/internal/harness"
	"github.com/arcadia/amg/internal/harness/setup"
)

type integrationView struct {
	harness.Integration
	InstalledVersion string `json:"installed_version,omitempty"`
	CurrentVersion   string `json:"current_version,omitempty"`
	NeedsUpgrade     bool   `json:"needs_upgrade,omitempty"`
	DriftReason      string `json:"drift_reason,omitempty"`
	setupInstalled   bool
}

// runIntegrations implements `amg integrations [--json] [--no-probe] [--harness ID] [--state-dir PATH]`.
// It reads the authoritative harness registry and optionally probes the local
// environment without any write side effects, then prints a human-readable
// table by default or a stable JSON document with --json.
// Exit codes: 0 = success (probe completed or --no-probe), 1 = error (unknown
// harness ID, marshal failure). The command never touches the gateway.
func runIntegrations(args []string) error {
	f := flag.NewFlagSet("integrations", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	jsonOut := f.Bool("json", false, "Emit the registry as stable JSON on stdout")
	noProbe := f.Bool("no-probe", false, "Skip live environment probing; emit static registry definitions only")
	harnessID := f.String("harness", "", "Emit only the specified harness ID (e.g. omp, codex, claude-code)")
	stateDirFlag := f.String("state-dir", "", "AMG-owned setup state directory for drift inspection")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", f.Args())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var items []harness.Integration
	if *harnessID != "" {
		if *noProbe {
			item, ok := harness.Get(*harnessID)
			if !ok {
				return fmt.Errorf("unknown harness %q", *harnessID)
			}
			items = []harness.Integration{item}
		} else {
			item, err := harness.Detect(ctx, *harnessID)
			if err != nil {
				return err
			}
			items = []harness.Integration{item}
		}
	} else {
		if *noProbe {
			items = harness.List()
		} else {
			items = harness.DetectAll(ctx)
		}
	}

	stateDir := setupStateDir(*stateDirFlag)
	var activeGatewayURL string
	if !*noProbe {
		if cfg, err := clientconfig.Load(clientconfig.Path("")); err == nil && cfg != nil {
			activeGatewayURL = cfg.GatewayURL
		}
	}
	views := make([]integrationView, 0, len(items))
	for _, item := range items {
		view := integrationView{Integration: item}
		if !*noProbe {
			drift, err := setup.InspectDrift(item, setup.Options{
				StateDir:   stateDir,
				GatewayURL: activeGatewayURL,
			})
			if err == nil && drift.Installed {
				view.setupInstalled = true
				view.InstalledVersion = drift.InstalledVersion
				view.CurrentVersion = drift.CurrentVersion
				view.NeedsUpgrade = drift.NeedsUpgrade
				view.DriftReason = drift.Reason
			} else if err == nil {
				view.CurrentVersion = drift.CurrentVersion
			}
		}
		views = append(views, view)
	}

	if !*jsonOut {
		printIntegrationsTable(views, *noProbe)
		return nil
	}

	payload := struct {
		Schema       string            `json:"schema"`
		Integrations []integrationView `json:"integrations"`
	}{
		Schema:       "amg.integrations.v1",
		Integrations: views,
	}

	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to encode integrations: %w", err)
	}
	fmt.Println(string(data))
	return nil
}

func printIntegrationsTable(views []integrationView, noProbe bool) {
	w := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(w, "HARNESS\tDETECTED\tSETUP\tVERSION\tDRIFT")
	for _, v := range views {
		detected := "-"
		setupState := "-"
		ver := "-"
		drift := "-"
		if !noProbe {
			if v.Detected != nil && v.Detected.Installed {
				detected = "yes"
			} else {
				detected = "no"
			}
			switch {
			case v.setupInstalled:
				setupState = "installed"
				if v.InstalledVersion != "" {
					ver = v.InstalledVersion
				} else {
					ver = "legacy"
				}
				if v.NeedsUpgrade {
					if v.DriftReason != "" {
						drift = "upgrade (" + v.DriftReason + ")"
					} else {
						drift = "upgrade"
					}
				} else {
					drift = "ok"
				}
			case v.Autonomy.Setup == harness.AutonomyManual:
				setupState = "manual"
			default:
				setupState = "not installed"
			}
		} else if v.Autonomy.Setup == harness.AutonomyManual {
			setupState = "manual"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", v.ID, detected, setupState, ver, drift)
	}
	_ = w.Flush()
}
