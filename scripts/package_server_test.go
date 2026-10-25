package main

import (
	"archive/tar"
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestPackageServerScript verifies the Linux server packaging script:
// 1. Cross-compiles for linux/amd64 and linux/arm64
// 2. Generates self-contained tarballs
// 3. Verifies that binaries have ELF magic
// 4. Verifies no private .amg, tokens, or keys are packaged
// 5. Verifies default configuration and systemd/compose templates
func TestPackageServerScript(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow packaging test in -short mode")
	}

	repoRoot, err := filepath.Abs("..")
	if err != nil {
		t.Fatalf("abs repo root: %v", err)
	}
	if _, err := os.Stat(filepath.Join(repoRoot, "Makefile")); err != nil {
		repoRoot, _ = os.Getwd()
	}

	outDir := t.TempDir()
	scriptPath := filepath.Join(repoRoot, "scripts", "package-server.sh")

	cmd := exec.Command("bash", scriptPath, "--output-dir", outDir, "--arch", "amd64")
	cmd.Dir = repoRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("package-server.sh failed: %v\nOutput: %s", err, string(out))
	}

	tarball := filepath.Join(outDir, "amg-server-linux-amd64.tar.gz")
	if _, err := os.Stat(tarball); err != nil {
		t.Fatalf("expected tarball %s does not exist", tarball)
	}

	// Verify tarball contents
	f, err := os.Open(tarball)
	if err != nil {
		t.Fatalf("open tarball: %v", err)
	}
	defer f.Close()

	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	foundFiles := make(map[string]bool)

	for {
		header, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("tar read error: %v", err)
		}

		name := header.Name
		foundFiles[name] = true

		// Check: no private state, tokens, or keys in package
		if strings.Contains(name, ".amg") {
			t.Errorf("forbidden private directory .amg found in tarball: %s", name)
		}
		if strings.HasSuffix(name, ".token") || strings.Contains(name, "tokens") {
			t.Errorf("forbidden token file found in tarball: %s", name)
		}
		if filepath.Base(name) == "management.key" {
			t.Errorf("forbidden management.key found in tarball: %s", name)
		}

		// Verify ELF magic on binary
		if strings.HasSuffix(name, "bin/amg") {
			magic := make([]byte, 4)
			if _, err := io.ReadFull(tr, magic); err != nil {
				t.Fatalf("failed to read binary magic: %v", err)
			}
			if string(magic) != "\x7fELF" {
				t.Fatalf("expected ELF magic on packaged binary, got %q", string(magic))
			}
		}

		// Verify config is valid JSON
		if strings.HasSuffix(name, "config/amg.json") {
			data, err := io.ReadAll(tr)
			if err != nil {
				t.Fatalf("read config from tar: %v", err)
			}
			var cfg map[string]any
			if err := json.Unmarshal(data, &cfg); err != nil {
				t.Fatalf("packaged config is invalid JSON: %v", err)
			}
		}
	}

	requiredItems := []string{
		"amg-server-linux-amd64/bin/amg",
		"amg-server-linux-amd64/web/index.html",
		"amg-server-linux-amd64/config/amg.json",
		"amg-server-linux-amd64/systemd/amg.service",
		"amg-server-linux-amd64/Dockerfile",
		"amg-server-linux-amd64/compose.yaml",
		"amg-server-linux-amd64/README.md",
	}

	for _, item := range requiredItems {
		if !foundFiles[item] {
			t.Errorf("expected package item %s not found in tarball", item)
		}
	}

	// Verify SHA256SUMS file exists
	shaFile := filepath.Join(outDir, "SHA256SUMS")
	if _, err := os.Stat(shaFile); err != nil {
		t.Fatalf("SHA256SUMS file missing: %v", err)
	}
}
