package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/arcadia/amg/internal/clientconfig"
	"github.com/arcadia/amg/pkg/model"
)

const (
	oauthDeviceGrantType = "urn:ietf:params:oauth:grant-type:device_code"
	authUsage            = `amg auth login [--url URL] [--device-name NAME] [--token-file PATH] [--json]
amg auth pending [--url URL] [--token-file PATH] [--json]
amg auth approve <user_code> [--id SLUG] [--url URL] [--token-file PATH] [--json]
amg auth deny <user_code> [--url URL] [--token-file PATH] [--json]
amg auth tokens [--all] [--url URL] [--token-file PATH] [--json]
amg auth revoke <id> [--url URL] [--token-file PATH] [--json]`
)

type deviceFlowLoginResult struct {
	GatewayURL string `json:"gateway_url"`
	TokenFile  string `json:"token_file"`
	TokenID    string `json:"token_id"`
	DeviceName string `json:"device_name"`
	Scope      string `json:"scope"`
}

func runAuth(args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Println(authUsage)
		return nil
	}
	switch args[0] {
	case "pending":
		return runAuthPending(args[1:])
	case "approve":
		return runAuthApprove(args[1:])
	case "deny":
		return runAuthDeny(args[1:])
	case "tokens", "ls", "list":
		return runAuthTokens(args[1:])
	case "revoke":
		return runAuthRevoke(args[1:])
	case "login":
		return runAuthLogin(args[1:])
	default:
		return fmt.Errorf("unknown auth subcommand %q\n%s", args[0], authUsage)
	}
}

func runAuthPending(args []string) error {
	f := flag.NewFlagSet("auth pending", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	rawURL := f.String("url", "", "Gateway URL")
	tokenFile := f.String("token-file", "", "Path to private bearer token file")
	jsonOut := f.Bool("json", false, "Emit JSON output")
	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(authUsage)
			return nil
		}
		return err
	}
	if len(pos) != 0 {
		return errors.New("usage: amg auth pending [--url URL] [--token-file PATH] [--json]")
	}
	client, err := newCLIClient(*rawURL, *tokenFile, "")
	if err != nil {
		return err
	}
	body, err := client.do(http.MethodGet, "/api/v1/auth/device/pending", nil, nil)
	if err != nil {
		return err
	}
	if *jsonOut {
		printPrettyJSON(body)
		return nil
	}
	var resp struct {
		Codes []model.OAuthDeviceCode `json:"codes"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return fmt.Errorf("failed to decode pending device codes: %w", err)
	}
	if len(resp.Codes) == 0 {
		fmt.Println("No pending device authorization requests.")
		return nil
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "USER_CODE\tSTATUS\tDEVICE\tCLIENT\tEXPIRES_AT")
	for _, c := range resp.Codes {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", c.UserCode, c.Status, c.DeviceName, c.ClientName, c.ExpiresAt.Format(time.RFC3339))
	}
	return tw.Flush()
}

func runAuthApprove(args []string) error {
	f := flag.NewFlagSet("auth approve", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	tokenID := f.String("id", "", "Optional readable token ID slug")
	rawURL := f.String("url", "", "Gateway URL")
	tokenFile := f.String("token-file", "", "Path to private bearer token file")
	jsonOut := f.Bool("json", false, "Emit JSON output")
	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(authUsage)
			return nil
		}
		return err
	}
	if len(pos) != 1 {
		return errors.New("usage: amg auth approve <user_code> [--id SLUG] [--url URL] [--token-file PATH] [--json]")
	}
	client, err := newCLIClient(*rawURL, *tokenFile, "")
	if err != nil {
		return err
	}
	payload := map[string]string{
		"user_code": strings.TrimSpace(pos[0]),
	}
	if id := strings.TrimSpace(*tokenID); id != "" {
		payload["token_id"] = id
	}
	reqBody, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	body, err := client.do(http.MethodPost, "/api/v1/auth/device/approve", reqBody, nil)
	if err != nil {
		return err
	}
	if *jsonOut {
		printPrettyJSON(body)
		return nil
	}
	var rec model.OAuthDeviceCode
	if err := json.Unmarshal(body, &rec); err != nil {
		return fmt.Errorf("failed to decode approval response: %w", err)
	}
	if rec.RequestedTokenID != "" {
		fmt.Printf("Approved %s (token id: %s, device: %s)\n", rec.UserCode, rec.RequestedTokenID, rec.DeviceName)
	} else {
		fmt.Printf("Approved %s (device: %s)\n", rec.UserCode, rec.DeviceName)
	}
	return nil
}

func runAuthDeny(args []string) error {
	f := flag.NewFlagSet("auth deny", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	rawURL := f.String("url", "", "Gateway URL")
	tokenFile := f.String("token-file", "", "Path to private bearer token file")
	jsonOut := f.Bool("json", false, "Emit JSON output")
	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(authUsage)
			return nil
		}
		return err
	}
	if len(pos) != 1 {
		return errors.New("usage: amg auth deny <user_code> [--url URL] [--token-file PATH] [--json]")
	}
	client, err := newCLIClient(*rawURL, *tokenFile, "")
	if err != nil {
		return err
	}
	reqBody, err := json.Marshal(map[string]string{
		"user_code": strings.TrimSpace(pos[0]),
	})
	if err != nil {
		return err
	}
	body, err := client.do(http.MethodPost, "/api/v1/auth/device/deny", reqBody, nil)
	if err != nil {
		return err
	}
	if *jsonOut {
		printPrettyJSON(body)
		return nil
	}
	var rec model.OAuthDeviceCode
	if err := json.Unmarshal(body, &rec); err != nil {
		return fmt.Errorf("failed to decode deny response: %w", err)
	}
	fmt.Printf("Denied %s\n", rec.UserCode)
	return nil
}

func runAuthTokens(args []string) error {
	f := flag.NewFlagSet("auth tokens", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	includeAll := f.Bool("all", false, "Include revoked tokens")
	rawURL := f.String("url", "", "Gateway URL")
	tokenFile := f.String("token-file", "", "Path to private bearer token file")
	jsonOut := f.Bool("json", false, "Emit JSON output")
	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(authUsage)
			return nil
		}
		return err
	}
	if len(pos) != 0 {
		return errors.New("usage: amg auth tokens [--all] [--url URL] [--token-file PATH] [--json]")
	}
	client, err := newCLIClient(*rawURL, *tokenFile, "")
	if err != nil {
		return err
	}
	endpoint := "/api/v1/auth/tokens"
	if *includeAll {
		endpoint += "?include_revoked=1"
	}
	body, err := client.do(http.MethodGet, endpoint, nil, nil)
	if err != nil {
		return err
	}
	if *jsonOut {
		printPrettyJSON(body)
		return nil
	}
	var resp struct {
		Tokens []model.OAuthClientToken `json:"tokens"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return fmt.Errorf("failed to decode tokens response: %w", err)
	}
	if len(resp.Tokens) == 0 {
		fmt.Println("No OAuth client tokens found.")
		return nil
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tSTATUS\tDEVICE\tSCOPES\tLAST_USED\tCREATED_AT")
	for _, tok := range resp.Tokens {
		status := "active"
		if tok.RevokedAt != nil {
			status = "revoked"
		}
		lastUsed := "-"
		if tok.LastUsedAt != nil {
			lastUsed = tok.LastUsedAt.Format(time.RFC3339)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n", tok.ID, status, tok.DeviceName, strings.Join(tok.Scopes, ","), lastUsed, tok.CreatedAt.Format(time.RFC3339))
	}
	return tw.Flush()
}

func runAuthRevoke(args []string) error {
	f := flag.NewFlagSet("auth revoke", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	rawURL := f.String("url", "", "Gateway URL")
	tokenFile := f.String("token-file", "", "Path to private bearer token file")
	jsonOut := f.Bool("json", false, "Emit JSON output")
	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(authUsage)
			return nil
		}
		return err
	}
	if len(pos) != 1 {
		return errors.New("usage: amg auth revoke <id> [--url URL] [--token-file PATH] [--json]")
	}
	id := strings.TrimSpace(pos[0])
	if id == "" {
		return errors.New("token id is required")
	}
	client, err := newCLIClient(*rawURL, *tokenFile, "")
	if err != nil {
		return err
	}
	body, err := client.do(http.MethodDelete, "/api/v1/auth/tokens/"+pathEscape(id), nil, nil)
	if err != nil {
		return err
	}
	if *jsonOut {
		printPrettyJSON(body)
		return nil
	}
	fmt.Printf("Revoked token %s\n", id)
	return nil
}

func runAuthLogin(args []string) error {
	f := flag.NewFlagSet("auth login", flag.ContinueOnError)
	f.SetOutput(os.Stderr)
	rawURL := f.String("url", "", "Gateway URL")
	deviceName := f.String("device-name", "", "Device name shown on the approval prompt (default: hostname)")
	tokenFile := f.String("token-file", "", "Path to save the issued bearer token (0600)")
	jsonOut := f.Bool("json", false, "Emit JSON metadata (never the raw token)")
	pos, err := parseInterleavedFlags(f, args)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Println(authUsage)
			return nil
		}
		return err
	}
	if len(pos) != 0 {
		return errors.New("usage: amg auth login [--url URL] [--device-name NAME] [--token-file PATH] [--json]")
	}
	resolvedURL, _, err := clientconfig.ResolveURL(*rawURL)
	if err != nil {
		return err
	}
	baseURL, err := normalizeGatewayURL(resolvedURL)
	if err != nil {
		return err
	}
	res, err := runDeviceFlowLogin(context.Background(), baseURL, *deviceName, *tokenFile, os.Stderr)
	if err != nil {
		return err
	}
	if *jsonOut {
		b, err := json.MarshalIndent(res, "", "  ")
		if err != nil {
			return err
		}
		fmt.Println(string(b))
		return nil
	}
	fmt.Printf("Authenticated as token %s\ntoken file: %s\n", res.TokenID, res.TokenFile)
	return nil
}

// runDeviceFlowLogin executes RFC 8628 OAuth 2.0 Device Authorization Grant
// against gatewayURL, writing all interactive prompts to stderr so stdout
// remains clean for --json callers. The raw device_code and access_token are
// never written to stdout or stderr.
func runDeviceFlowLogin(ctx context.Context, gatewayURL, deviceName, tokenPath string, stderr io.Writer) (*deviceFlowLoginResult, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(gatewayURL), "/")
	if baseURL == "" {
		return nil, errors.New("gateway URL is required for device login")
	}
	if stderr == nil {
		stderr = io.Discard
	}
	deviceName = strings.TrimSpace(deviceName)
	if deviceName == "" {
		if h, err := os.Hostname(); err == nil && strings.TrimSpace(h) != "" {
			deviceName = strings.TrimSpace(h)
		} else {
			deviceName = "amg-cli"
		}
	}
	if strings.TrimSpace(tokenPath) == "" {
		tokenPath = clientconfig.TokenPathForGateway(baseURL)
	}
	absTokenPath, err := filepath.Abs(strings.TrimSpace(tokenPath))
	if err != nil {
		return nil, fmt.Errorf("failed to resolve token path %s: %w", tokenPath, err)
	}

	httpClient := &http.Client{Timeout: 30 * time.Second}
	codeReqBody, err := json.Marshal(map[string]string{
		"device_name": deviceName,
		"client_name": "amg-cli",
	})
	if err != nil {
		return nil, err
	}
	codeReq, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/v1/auth/device/code", bytes.NewReader(codeReqBody))
	if err != nil {
		return nil, err
	}
	codeReq.Header.Set("Content-Type", "application/json")
	codeRespHTTP, err := httpClient.Do(codeReq)
	if err != nil {
		return nil, fmt.Errorf("failed to request device authorization code: %w", err)
	}
	codeBody, err := io.ReadAll(io.LimitReader(codeRespHTTP.Body, 64<<10))
	_ = codeRespHTTP.Body.Close()
	if err != nil {
		return nil, fmt.Errorf("failed to read device authorization response: %w", err)
	}
	if codeRespHTTP.StatusCode >= 300 {
		return nil, formatCLIHTTPError(codeRespHTTP.StatusCode, codeBody)
	}

	var codeResp struct {
		DeviceCode              string `json:"device_code"`
		UserCode                string `json:"user_code"`
		VerificationURI         string `json:"verification_uri"`
		VerificationURIComplete string `json:"verification_uri_complete"`
		ExpiresIn               int    `json:"expires_in"`
		Interval                int    `json:"interval"`
	}
	if err := json.Unmarshal(codeBody, &codeResp); err != nil {
		return nil, fmt.Errorf("invalid device authorization response: %w", err)
	}
	if strings.TrimSpace(codeResp.DeviceCode) == "" || strings.TrimSpace(codeResp.UserCode) == "" {
		return nil, errors.New("gateway returned an incomplete device authorization response")
	}

	verifyURI := strings.TrimSpace(codeResp.VerificationURIComplete)
	if verifyURI == "" {
		verifyURI = strings.TrimSpace(codeResp.VerificationURI)
	}
	fmt.Fprintf(stderr, "Device authorization required for %s\n", baseURL)
	fmt.Fprintf(stderr, "  User code: %s\n", codeResp.UserCode)
	if verifyURI != "" {
		fmt.Fprintf(stderr, "  Open:      %s\n", verifyURI)
	}
	fmt.Fprintf(stderr, "  Or run on the Hub: amg auth approve %s\n", codeResp.UserCode)
	fmt.Fprintln(stderr, "Waiting for approval...")

	interval := time.Duration(codeResp.Interval) * time.Second
	if interval <= 0 {
		interval = 5 * time.Second
	}
	var deadline time.Time
	if codeResp.ExpiresIn > 0 {
		deadline = time.Now().Add(time.Duration(codeResp.ExpiresIn) * time.Second)
	}

	tokenReqBody, err := json.Marshal(map[string]string{
		"grant_type":  oauthDeviceGrantType,
		"device_code": codeResp.DeviceCode,
	})
	if err != nil {
		return nil, err
	}

	for {
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		if !deadline.IsZero() && time.Now().After(deadline) {
			return nil, errors.New("device authorization expired before approval")
		}

		tokReq, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/v1/auth/device/token", bytes.NewReader(tokenReqBody))
		if err != nil {
			return nil, err
		}
		tokReq.Header.Set("Content-Type", "application/json")
		tokRespHTTP, err := httpClient.Do(tokReq)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("failed to poll device token endpoint: %w", err)
		}
		tokBody, err := io.ReadAll(io.LimitReader(tokRespHTTP.Body, 64<<10))
		_ = tokRespHTTP.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("failed to read device token response: %w", err)
		}

		if tokRespHTTP.StatusCode == http.StatusOK {
			var tokResp struct {
				AccessToken string `json:"access_token"`
				TokenType   string `json:"token_type"`
				TokenID     string `json:"token_id"`
				DeviceName  string `json:"device_name"`
				Scope       string `json:"scope"`
			}
			if err := json.Unmarshal(tokBody, &tokResp); err != nil {
				return nil, fmt.Errorf("invalid device token response: %w", err)
			}
			if strings.TrimSpace(tokResp.AccessToken) == "" {
				return nil, errors.New("gateway returned an empty access_token")
			}
			if err := clientconfig.SaveTokenFile(absTokenPath, tokResp.AccessToken); err != nil {
				return nil, err
			}
			fmt.Fprintf(stderr, "Device approved (token id: %s, saved to %s)\n", tokResp.TokenID, absTokenPath)
			return &deviceFlowLoginResult{
				GatewayURL: baseURL,
				TokenFile:  absTokenPath,
				TokenID:    tokResp.TokenID,
				DeviceName: tokResp.DeviceName,
				Scope:      tokResp.Scope,
			}, nil
		}

		if tokRespHTTP.StatusCode == http.StatusBadRequest {
			var errResp struct {
				Error            string `json:"error"`
				ErrorDescription string `json:"error_description"`
				Interval         int    `json:"interval"`
			}
			if json.Unmarshal(tokBody, &errResp) == nil {
				switch errResp.Error {
				case "authorization_pending":
					continue
				case "slow_down":
					if errResp.Interval > 0 {
						interval = time.Duration(errResp.Interval) * time.Second
					} else {
						interval += 5 * time.Second
					}
					continue
				case "access_denied":
					return nil, errors.New("device authorization denied")
				case "expired_token":
					return nil, errors.New("device authorization expired")
				case "invalid_grant":
					return nil, errors.New("device authorization grant is invalid or already consumed")
				}
			}
		}

		return nil, formatCLIHTTPError(tokRespHTTP.StatusCode, tokBody)
	}
}
