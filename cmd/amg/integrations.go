package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/arcadia/amg/internal/harness"
)

// runIntegrations implements `amg integrations [--json] [--no-probe] [--harness ID]`.
// It reads the authoritative harness registry and optionally probes the local
// environment without any write side effects, then emits a stable JSON document.
// Exit codes: 0 = success (probe completed or --no-probe), 1 = error (unknown
// harness ID, marshal failure). The command never touches the gateway.
func runIntegrations(args []string) error {
	f := flag.NewFlagSet("integrations", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	jsonOut := f.Bool("json", false, "Emit the registry as stable JSON on stdout")
	noProbe := f.Bool("no-probe", false, "Skip live environment probing; emit static registry definitions only")
	harnessID := f.String("harness", "", "Emit only the specified harness ID (e.g. omp, codex, claude-code)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", f.Args())
	}
	if !*jsonOut {
		return fmt.Errorf("only --json output is supported; add --json")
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

	payload := struct {
		Schema       string                `json:"schema"`
		Integrations []harness.Integration `json:"integrations"`
	}{
		Schema:       "amg.integrations.v1",
		Integrations: items,
	}

	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to encode integrations: %w", err)
	}
	fmt.Println(string(data))
	return nil
}
