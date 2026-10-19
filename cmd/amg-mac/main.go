package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"syscall"
)

func main() {
	runtime.LockOSThread()

	var gatewayBin, dataDir, configPath, webDir string
	flag.StringVar(&gatewayBin, "gateway-bin", "", "path to amg binary (auto-resolved when empty)")
	flag.StringVar(&dataDir, "data-dir", "", "gateway data directory (default: <repo>/.amg/data)")
	flag.StringVar(&configPath, "config", "", "JSON configuration file passed to amg serve")
	flag.StringVar(&webDir, "web-dir", "", "shared UI assets directory (auto-resolved when empty)")
	flag.Parse()
	if dataDir == "" {
		dataDir = defaultDataDir()
	}
	if webDir == "" {
		if resolved, ok := resolveResource("web"); ok {
			webDir = resolved
		}
	}

	logger, err := NewLogger(filepath.Join(dataDir, "logs"))
	if err != nil {
		fmt.Fprintf(os.Stderr, "amg-mac: %v\n", err)
		os.Exit(1)
	}
	defer logger.Close()

	logger.Infof("amg-mac start pid=%d data-dir=%s web-dir=%s", os.Getpid(), dataDir, webDir)

	gateway := NewGatewayManager(GatewayConfig{
		GatewayBin: gatewayBin,
		DataDir:    dataDir,
		Config:     configPath,
		WebDir:     webDir,
	}, logger)
	app := NewApp(logger, gateway)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		app.Quit()
	}()

	initMacApp()
	app.StartServices(ctx)

	runMacApp()
	logger.Infof("amg-mac exit")
}
