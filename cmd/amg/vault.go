package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// vaultUsage documents the credential commands.
const vaultUsage = `vault list APP
  vault put APP NAME [--value-file PATH] [--rev N]
  vault reveal APP NAME
  vault revoke APP NAME --rev N`

// runVault implements the human management commands for stored credentials and
// settings.
//
// A value is never accepted as an argument. Arguments are visible in the process list,
// shell history and often in a terminal transcript, so the value comes from stdin or
// from --value-file, and the request carries it in the body of one PUT. Reads are by
// name only, and reveal prints exactly one value to stdout with nothing around it.
func runVault(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" {
		fmt.Println(vaultUsage)
		return nil
	}
	sub := args[0]
	url := os.Getenv("AMG_URL")
	if url == "" {
		url = "http://127.0.0.1:17890"
	}
	f := flag.NewFlagSet("vault "+sub, flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	f.StringVar(&url, "url", url, "Gateway URL")
	valueFile := f.String("value-file", "", "Read the value from this file instead of stdin")
	rev := f.Uint64("rev", 0, "Revision the write expects to replace (0 = no value stored yet)")
	pos := []string{}
	rest := args[1:]
	for len(rest) > 0 && !strings.HasPrefix(rest[0], "-") {
		pos = append(pos, rest[0])
		rest = rest[1:]
	}
	if err := f.Parse(rest); err != nil {
		return err
	}
	if len(f.Args()) > 0 {
		return errors.New("unexpected arguments")
	}

	client := &http.Client{Timeout: 30 * time.Second}
	call := func(method, path string, body []byte) ([]byte, error) {
		var reader io.Reader
		if body != nil {
			reader = bytes.NewReader(body)
		}
		req, err := http.NewRequest(method, strings.TrimRight(url, "/")+path, reader)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer func() { _ = resp.Body.Close() }()
		out, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode >= 300 {
			return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(out)))
		}
		return out, nil
	}

	if len(pos) == 0 {
		return fmt.Errorf("vault %s requires APP\n%s", sub, vaultUsage)
	}
	app := pos[0]
	base := "/api/v1/apps/" + pathEscape(app) + "/vault"

	switch sub {
	case "list":
		if len(pos) != 1 {
			return errors.New("vault list requires APP")
		}
		out, err := call(http.MethodGet, base, nil)
		if err != nil {
			return err
		}
		fmt.Println(strings.TrimSpace(string(out)))
		return nil
	case "put":
		if len(pos) != 2 {
			return errors.New("vault put requires APP NAME")
		}
		name := pos[1]
		value, err := readVaultValue(*valueFile, os.Stdin)
		if err != nil {
			return err
		}
		body, err := json.Marshal(map[string]any{"value": value, "rev": *rev})
		if err != nil {
			return err
		}
		out, err := call(http.MethodPut, base+"/"+pathEscape(name), body)
		if err != nil {
			return err
		}
		// The answer is metadata only: the stored value is never echoed back.
		fmt.Println(strings.TrimSpace(string(out)))
		return nil
	case "revoke":
		if len(pos) != 2 {
			return errors.New("vault revoke requires APP NAME")
		}
		name := pos[1]
		body, err := json.Marshal(map[string]any{"rev": *rev})
		if err != nil {
			return err
		}
		out, err := call(http.MethodDelete, base+"/"+pathEscape(name), body)
		if err != nil {
			return err
		}
		fmt.Println(strings.TrimSpace(string(out)))
		return nil
	case "reveal":
		if len(pos) != 2 {
			return errors.New("vault reveal requires APP NAME")
		}
		name := pos[1]
		out, err := call(http.MethodGet, base+"/"+pathEscape(name)+"/reveal", nil)
		if err != nil {
			return err
		}
		var envelope struct {
			Value string `json:"value"`
		}
		if err := json.Unmarshal(out, &envelope); err != nil {
			return fmt.Errorf("decode reveal response: %w", err)
		}
		// A single value on stdout, so it can be piped. Nothing else is printed.
		fmt.Println(envelope.Value)
		return nil
	default:
		return fmt.Errorf("unknown vault command %q\n%s", sub, vaultUsage)
	}
}

// readVaultValue reads the value from a file or stdin. A terminal is refused on
// purpose: echoing a secret to a terminal leaks it, and silently reading until EOF
// looks like a hang. A pipe or a file is explicit about where the value comes from.
func readVaultValue(path string, stdin *os.File) (string, error) {
	var raw []byte
	var err error
	if path != "" {
		raw, err = os.ReadFile(path)
		if err != nil {
			return "", fmt.Errorf("read value file %s: %w", path, err)
		}
	} else {
		if info, statErr := stdin.Stat(); statErr == nil && info.Mode()&os.ModeCharDevice != 0 {
			return "", errors.New("refusing to read the value from a terminal: pipe it on stdin (printf '%s' \"$VALUE\" | amg vault put …) or pass --value-file")
		}
		raw, err = io.ReadAll(stdin)
		if err != nil {
			return "", fmt.Errorf("read value from stdin: %w", err)
		}
	}
	value := strings.TrimSuffix(string(raw), "\n")
	if value == "" {
		return "", errors.New("the value is empty; revoke the entry instead of storing an empty secret")
	}
	return value, nil
}

// pathEscape escapes one path segment for a management URL.
func pathEscape(segment string) string {
	return url.PathEscape(segment)
}
