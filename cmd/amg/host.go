package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/arcadia/amg/internal/host"
	"github.com/arcadia/amg/internal/plugin"
)

// runHost starts one outbound Runtime host: it owns the local plugin processes
// and the transport to one Hub, and nothing else. It never serves an inbound
// connection and never runs a Harness itself.
func runHost(args []string) error {
	f := flag.NewFlagSet("host", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	hubURL := f.String("url", "", "Hub URL this host can reach (overrides hub_url in --config)")
	configPath := f.String("config", "", "Private host configuration file (0600)")
	dataDir := f.String("data-dir", ".amg/host", "Host state directory (one writer per directory)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("unexpected host arguments")
	}
	if *configPath == "" {
		return errors.New("host requires --config pointing at its 0600 host configuration")
	}

	cfg, err := host.LoadConfig(*configPath)
	if err != nil {
		return err
	}
	address := *hubURL
	if address == "" {
		address = cfg.HubURL
	}
	address, err = host.NormalizeHubURL(address)
	if err != nil {
		return err
	}
	if host.IsLoopbackHub(address) {
		fmt.Fprintf(os.Stderr, "WARNING: Hub URL %s is loopback. Only a host on the same machine can reach it; a host on another machine needs the Hub's tailnet or private address.\n", address)
	}

	release, err := host.LockDataDir(*dataDir)
	if err != nil {
		return err
	}
	defer func() { _ = release() }()

	state, err := host.LoadState(*dataDir, cfg.HostID)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The host owns its plugin processes and their journals; the Hub owns
	// triggers, budgets, subscriptions and sessions.
	registry, err := plugin.New(ctx, plugin.Options{DataDir: *dataDir})
	if err != nil {
		return err
	}
	defer registry.Close()
	for _, p := range cfg.Plugins {
		path := resolvePluginPath(*configPath, p.Path)
		if err := registry.ApplyConfigured(ctx, path, p.Enabled); err != nil {
			return fmt.Errorf("plugin %s: %w", p.Path, err)
		}
	}

	declared := map[string]host.Binding{}
	for _, rh := range registry.RuntimeHosts() {
		for _, spec := range rh.Specs {
			declared[spec.ID] = host.Binding{Spec: spec, Runtime: rh.Runtime}
		}
	}
	bindings, err := host.SelectBindings(cfg.ExportRuntimes, declared)
	if err != nil {
		return err
	}

	client, err := host.NewClient(host.ClientOptions{
		HubURL:   address,
		HostID:   state.HostID,
		Bindings: bindings,
		Entries:  cfg.Entries,
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "amg host %s starting: exporting %d runtime(s) to %s\n", state.HostID, len(bindings), address)
	return client.Run(ctx)
}
