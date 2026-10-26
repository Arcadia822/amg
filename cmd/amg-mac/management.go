package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)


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
// its request is refused here rather than being served.
func (a *App) servesOrigin(frameOrigin string) bool {
	trusted := a.trustedOrigin()
	return trusted != "" && strings.TrimSpace(frameOrigin) == trusted
}

// proxyManagementRequest performs one management-scope call against the local gateway.
// It serves reads on any /api/v1/ route and one deliberate write: the resource close action
// a human explicitly confirms in the UI.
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
		return nativeResult{ID: req.ID, Body: "the native bridge serves management reads, the resource close action and credential writes only"}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var bodyReader io.Reader
	if len(req.Body) > 0 {
		bodyReader = strings.NewReader(req.Body)
	} else if method != http.MethodGet {
		bodyReader = strings.NewReader(`{}`)
	}
	httpReq, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(baseURL, "/")+path, bodyReader)
	if err != nil {
		return nativeResult{ID: req.ID, Body: err.Error()}
	}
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
// call: any GET read under /api/v1/, the POST close action on an App resource, and the
// credential writes that store or revoke one declared value. A credential write is a
// single explicit human action per value, and its value travels in the request body,
// never in the URL.
func servesManagementRequest(method, path string) bool {
	if method == http.MethodGet {
		return strings.HasPrefix(path, "/api/v1/")
	}
	segments := strings.Split(path, "/")
	if len(segments) < 2 || segments[0] != "" || segments[1] != "api" {
		return false
	}
	switch method {
	case http.MethodPost:
		// /api/v1/apps/{app}/resources/{id}/close
		return len(segments) == 8 && segments[2] == "v1" && segments[3] == "apps" &&
			segments[5] == "resources" && segments[7] == "close" &&
			segments[4] != "" && segments[6] != ""
	case http.MethodPut, http.MethodDelete:
		// /api/v1/apps/{app}/vault/{name}
		return len(segments) == 7 && segments[2] == "v1" && segments[3] == "apps" &&
			segments[5] == "vault" && segments[4] != "" && segments[6] != ""
	}
	return false
}

