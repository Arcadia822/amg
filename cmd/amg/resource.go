package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/arcadia/amg/internal/clientconfig"
)

const resourceUsage = `resource owner APP RESOURCE_ID [--url URL]
  resource bind APP RESOURCE_ID --owner OWNER_ID [--url URL]
  resource unbind APP RESOURCE_ID --owner OWNER_ID [--url URL]`

// runResource implements the trusted management commands for explicit-owner
// concrete App resources. Requests deliberately omit X-AMG-Session-ID and
// Authorization so ambient session or token environment variables never turn a
// management action into a rejected session-bearing call.
func runResource(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Println(resourceUsage)
		return nil
	}
	sub := args[0]
	switch sub {
	case "owner", "bind", "unbind":
	default:
		return fmt.Errorf("unknown resource command %q\n%s", sub, resourceUsage)
	}

	var rawURL string
	var ownerID string
	f := flag.NewFlagSet("resource "+sub, flag.ContinueOnError)
	f.SetOutput(io.Discard)
	f.StringVar(&rawURL, "url", "", "Gateway URL")
	if sub == "bind" || sub == "unbind" {
		f.StringVar(&ownerID, "owner", "", "Stable Agent owner ID")
	}

	var pos []string
	rest := args[1:]
	for len(rest) > 0 {
		if err := f.Parse(rest); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				fmt.Println(resourceUsage)
				return nil
			}
			return fmt.Errorf("%w\n%s", err, resourceUsage)
		}
		rem := f.Args()
		if len(rem) == 0 {
			break
		}
		pos = append(pos, rem[0])
		rest = rem[1:]
	}
	if len(pos) != 2 {
		return fmt.Errorf("resource %s requires APP RESOURCE_ID\n%s", sub, resourceUsage)
	}
	appID, resourceID := strings.TrimSpace(pos[0]), strings.TrimSpace(pos[1])
	if appID == "" || resourceID == "" {
		return fmt.Errorf("resource %s requires non-empty APP and RESOURCE_ID\n%s", sub, resourceUsage)
	}

	if sub == "bind" || sub == "unbind" {
		ownerID = strings.TrimSpace(ownerID)
		if ownerID == "" {
			return fmt.Errorf("resource %s requires --owner OWNER_ID\n%s", sub, resourceUsage)
		}
	}

	resolvedURL, _, err := clientconfig.ResolveURL(rawURL)
	if err != nil {
		return err
	}
	gatewayURL, err := normalizeGatewayURL(resolvedURL)
	if err != nil {
		return err
	}

	path := "/api/v1/apps/" + pathEscape(appID) + "/resources/" + pathEscape(resourceID) + "/owner"
	var method string
	var body []byte
	switch sub {
	case "owner":
		method = http.MethodGet
	case "bind":
		method = http.MethodPut
		body, err = json.Marshal(map[string]string{"owner_id": ownerID})
		if err != nil {
			return err
		}
	case "unbind":
		method = http.MethodDelete
		body, err = json.Marshal(map[string]string{"owner_id": ownerID})
		if err != nil {
			return err
		}
	}

	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequest(method, strings.TrimRight(gatewayURL, "/")+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(out)))
	}
	fmt.Println(strings.TrimSpace(string(out)))
	return nil
}
