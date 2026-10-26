package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestServerPackageLoopbackSmoke exercises the standalone server startup behavior
// using the package directory layout (data, config, web) and loopback binding.
func TestServerPackageLoopbackSmoke(t *testing.T) {
	tempDir := t.TempDir()
	dataDir := filepath.Join(tempDir, "data")
	configDir := filepath.Join(tempDir, "config")
	if err := os.MkdirAll(configDir, 0o755); err != nil {
		t.Fatalf("mkdir config: %v", err)
	}

	configFile := filepath.Join(configDir, "amg.json")
	if err := os.WriteFile(configFile, []byte(`{"agents":[],"subscriptions":[],"plugins":[]}`), 0o644); err != nil {
		t.Fatalf("write config: %v", err)
	}

	// Choose a free loopback port
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	webDir := filepath.Join("..", "..", "web")
	if _, err := os.Stat(filepath.Join(webDir, "index.html")); err != nil {
		webDir = "web"
	}

	go func() {
		_ = run([]string{
			"serve",
			"--data-dir", dataDir,
			"--config", configFile,
			"--web-dir", webDir,
			"--listen", addr,
		})
	}()

	baseURL := fmt.Sprintf("http://%s", addr)
	client := &http.Client{Timeout: 2 * time.Second}

	// 1. Wait for health endpoint
	var lastErr error
	ready := false
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := client.Get(baseURL + "/health")
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				ready = true
				var health map[string]any
				if err := json.Unmarshal(body, &health); err != nil {
					t.Fatalf("health response is not valid JSON: %v", err)
				}
				if ok, present := health["ok"].(bool); !present || !ok {
					t.Fatalf("expected ok=true in health response, got %v", health["ok"])
				}
				break
			}
		}
		lastErr = err
		time.Sleep(100 * time.Millisecond)
	}

	if !ready {
		t.Fatalf("server failed to become ready at %s within 10s: %v", baseURL, lastErr)
	}

	// 2. Verify static web UI served at /
	resp, err := client.Get(baseURL + "/")
	if err != nil {
		t.Fatalf("get / failed: %v", err)
	}
	webBody, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from web root, got %d", resp.StatusCode)
	}
	if len(webBody) == 0 {
		t.Fatalf("web root body is empty")
	}

	// 3. Verify API tool schemas endpoint
	resp, err = client.Get(baseURL + "/api/v1/tool-schemas")
	if err != nil {
		t.Fatalf("get tool-schemas failed: %v", err)
	}
	schemaBody, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from tool-schemas, got %d", resp.StatusCode)
	}
	var schemas []any
	if err := json.Unmarshal(schemaBody, &schemas); err != nil {
		t.Fatalf("tool-schemas response is not valid JSON: %v", err)
	}
}
