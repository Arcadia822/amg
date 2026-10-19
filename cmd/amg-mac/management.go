package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// managementKeyName is the gateway's operator key file (0600) inside its data
// directory; `amg management key` prints the same value. The native host reads it for
// management-scope requests so the key never reaches the web view, page storage, a
// tool argument or an HTTP route of ours.
const managementKeyName = "management.key"

// nativeRequest is what the injected page bridge sends: a gateway-relative path and
// method, never a credential.
type nativeRequest struct {
	ID     string `json:"id"`
	Method string `json:"method"`
	Path   string `json:"path"`
	Body   string `json:"body,omitempty"`
}

// nativeResult is what the page bridge receives back. Status 0 means the call never
// reached the gateway, and Body then carries the reason.
type nativeResult struct {
	ID     string `json:"id"`
	Status int    `json:"status"`
	Body   string `json:"body"`
}

// encodeNativeResult renders one envelope as JSON. A struct of string and int fields
// cannot fail to marshal; should that ever change, the page still sees an explicit
// failure instead of an empty envelope.
func encodeNativeResult(result nativeResult) string {
	encoded, err := json.Marshal(result)
	if err != nil {
		return fmt.Sprintf(`{"id":%q,"status":0,"body":%q}`, result.ID, "native result could not be encoded: "+err.Error())
	}
	return string(encoded)
}

// onNativeRequest serves one page-bridge request and always answers the page, so a
// rejection is visible instead of a promise that never settles. The frame origin is
// re-checked here against the gateway this host actually launched: the Cocoa side
// reads it from the native frame, and the payload's own claims are never consulted.
func (a *App) onNativeRequest(payload string, frameOrigin string) {
	if !a.servesOrigin(frameOrigin) {
		a.logger.Warnf("native bridge request refused: frame origin %q is not the gateway document", frameOrigin)
		resolveNativeRequest(encodeNativeResult(nativeResult{Body: "the native bridge serves the gateway document only"}))
		return
	}
	var req nativeRequest
	if err := json.Unmarshal([]byte(payload), &req); err != nil {
		a.logger.Errorf("native bridge request rejected: %v", err)
		resolveNativeRequest(encodeNativeResult(nativeResult{Body: fmt.Sprintf("malformed bridge request: %v", err)}))
		return
	}
	resolveNativeRequest(encodeNativeResult(a.proxyManagementRequest(req)))
}

// trustedOrigin is the one document origin the management bridge serves: the
// scheme://host:port of the gateway child this host launched. It is empty until the
// gateway reports its listen address, and an empty value refuses every request.
func (a *App) trustedOrigin() string {
	raw := strings.TrimSpace(a.gateway.URL())
	if raw == "" {
		return ""
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" {
		return ""
	}
	scheme := parsed.Scheme
	if scheme == "" {
		scheme = "http"
	}
	return scheme + "://" + parsed.Host
}

// servesOrigin reports whether one frame origin is the gateway document this host
// launched. A navigated-to external document carries the same injected bridge, so
// its request is refused here rather than being answered with the operator key.
func (a *App) servesOrigin(frameOrigin string) bool {
	trusted := a.trustedOrigin()
	return trusted != "" && strings.TrimSpace(frameOrigin) == trusted
}

// proxyManagementRequest performs one management-scope call with the gateway's
// operator key. It serves reads on any /api/v1/ route and one deliberate write: the
// resource close action a human explicitly confirms in the UI. Every other write
// stays outside the bridge, so a page that does not hold a credential cannot use it
// to mutate the gateway. Only the response status and body travel back to the page;
// the key is never logged, returned, or embedded in page script.
func (a *App) proxyManagementRequest(req nativeRequest) nativeResult {
	baseURL := a.gateway.URL()
	if baseURL == "" {
		return nativeResult{ID: req.ID, Body: "the gateway listen address is not known yet"}
	}
	method := strings.ToUpper(strings.TrimSpace(req.Method))
	if method == "" {
		method = http.MethodGet
	}
	path := req.Path
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	if !strings.HasPrefix(path, "/api/v1/") {
		path = "/api/v1/" + strings.TrimPrefix(path, "/")
	}
	if !servesManagementRequest(method, path) {
		return nativeResult{ID: req.ID, Body: "the native bridge serves management reads and the resource close action only"}
	}

	key, err := a.managementKey()
	if err != nil {
		a.logger.Warnf("management bridge call has no credential: %v", err)
		return nativeResult{ID: req.ID, Body: err.Error()}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var bodyReader io.Reader
	if len(req.Body) > 0 {
		bodyReader = strings.NewReader(req.Body)
	} else if method == http.MethodPost {
		bodyReader = strings.NewReader(`{}`)
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(baseURL, "/")+path, bodyReader)
	if err != nil {
		return nativeResult{ID: req.ID, Body: err.Error()}
	}
	httpReq.Header.Set("Authorization", "Bearer "+key)
	httpReq.Header.Set("Accept", "application/json")
	if bodyReader != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		a.logger.Errorf("management bridge call failed path=%s err=%v", req.Path, err)
		return nativeResult{ID: req.ID, Body: err.Error()}
	}
	defer func() { _ = resp.Body.Close() }()

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if readErr != nil {
		a.logger.Errorf("management bridge read failed path=%s err=%v", req.Path, readErr)
		return nativeResult{ID: req.ID, Status: resp.StatusCode, Body: readErr.Error()}
	}
	if resp.StatusCode >= 400 {
		a.logger.Warnf("management bridge call refused status=%d path=%s", resp.StatusCode, req.Path)
	} else {
		a.logger.Infof("management bridge call served status=%d path=%s", resp.StatusCode, req.Path)
	}
	return nativeResult{ID: req.ID, Status: resp.StatusCode, Body: string(body)}
}

// servesManagementRequest reports whether the bridge may forward one management
// call: any GET read under /api/v1/, and the POST close action on an app resource.
// The close action is a single explicit human confirmation, so it is the only write
// the bridge exposes.
func servesManagementRequest(method, path string) bool {
	if method == http.MethodGet {
		return strings.HasPrefix(path, "/api/v1/")
	}
	if method != http.MethodPost {
		return false
	}
	segments := strings.Split(path, "/")
	if len(segments) != 8 {
		return false
	}
	return segments[0] == "" && segments[1] == "api" && segments[2] == "v1" && segments[3] == "apps" &&
		segments[5] == "resources" && segments[7] == "close" &&
		segments[4] != "" && segments[6] != ""
}

// managementKey reads the operator key the gateway keeps inside its data directory.
// It is read per request, so a key created after this host started is picked up, and
// the value only ever reaches the Authorization header.
func (a *App) managementKey() (string, error) {
	path := filepath.Join(a.gateway.DataDir(), managementKeyName)
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("management key %s is unavailable: %v (run `amg management key`)", path, err)
	}
	key := strings.TrimSpace(string(raw))
	if key == "" {
		return "", fmt.Errorf("management key %s is empty; run `amg management key`", path)
	}
	return key, nil
}
