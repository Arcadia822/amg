package api

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"
)

// csrfMiddleware guards state-changing requests on /api/* and /mcp against
// cross-site browser requests (CSRF) while leaving /webhook open to arbitrary
// external senders and non-browser CLI/plugin clients unaffected.
//
// It enforces two orthogonal checks on POST, PUT, PATCH, and DELETE:
//  1. Cross-origin / Fetch-Metadata guard: reject with 403 Forbidden if
//     Sec-Fetch-Site is "cross-site" or if an Origin header is present and does
//     not match the request Host (allowing http/https on matching host and port,
//     including loopback aliases 127.0.0.1, localhost, and [::1] on the same port).
//  2. Content-Type guard (POST, PUT, PATCH with a non-empty body): require
//     Content-Type media type to be application/json, otherwise reject with
//     415 Unsupported Media Type. Absent Content-Type is rejected when browser
//     fetch metadata headers (Origin or Sec-Fetch-Site) are present, and allowed
//     for non-browser clients with no browser headers to avoid breaking raw Go
//     test callers.
func csrfMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isCSRFProtectedRequest(r) {
			if errMsg := checkCSRFOrigin(r); errMsg != "" {
				writeCSRFError(w, http.StatusForbidden, errMsg)
				return
			}
			if r.Method != http.MethodDelete {
				if errMsg := checkJSONContentType(r); errMsg != "" {
					writeCSRFError(w, http.StatusUnsupportedMediaType, errMsg)
					return
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}

func isCSRFProtectedRequest(r *http.Request) bool {
	switch r.Method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
	default:
		return false
	}
	p := path.Clean(r.URL.Path)
	return p == "/api" || strings.HasPrefix(p, "/api/") || p == "/mcp" || strings.HasPrefix(p, "/mcp/")
}

func checkCSRFOrigin(r *http.Request) string {
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")), "cross-site") {
		return "cross-site request blocked"
	}
	origin := strings.TrimSpace(r.Header.Get("Origin"))
	if origin == "" {
		return ""
	}
	if !originMatchesHost(origin, r) {
		return "cross-origin request blocked"
	}
	return ""
}

func originMatchesHost(origin string, r *http.Request) bool {
	if origin == "null" {
		return false
	}
	originURL, err := url.Parse(origin)
	if err != nil {
		return false
	}
	scheme := strings.ToLower(originURL.Scheme)
	if scheme != "http" && scheme != "https" {
		return false
	}
	if originURL.Opaque != "" || originURL.User != nil || originURL.Path != "" || originURL.RawQuery != "" || originURL.Fragment != "" || originURL.Host == "" {
		return false
	}
	reqHostRaw := strings.TrimSpace(r.Host)
	if reqHostRaw == "" {
		return false
	}

	originHost, originPort, ok := splitHostPortRaw(originURL.Host)
	if !ok {
		return false
	}
	reqHost, reqPort, ok := splitHostPortRaw(reqHostRaw)
	if !ok {
		return false
	}

	if !hostsMatch(originHost, reqHost) {
		return false
	}

	if originPort == "" {
		originPort = defaultPortForScheme(scheme)
	}
	if reqPort != "" {
		return originPort == reqPort
	}
	// Request Host has no explicit port.
	if r.TLS != nil {
		return originPort == "443"
	}
	// Behind a TLS-terminating proxy (e.g. Tailscale Serve) r.TLS is nil and Host
	// carries no port; allow default HTTP/HTTPS ports for an exact non-loopback
	// host match unless X-Forwarded-Proto explicitly contradicts the scheme.
	if originHost == reqHost && !isLoopbackHost(reqHost) {
		xfp := strings.ToLower(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")))
		if xfp == "http" {
			return originPort == "80"
		}
		if xfp == "https" {
			return originPort == "443"
		}
		return originPort == "80" || originPort == "443"
	}
	return originPort == "80"
}

func splitHostPortRaw(hostport string) (host, port string, ok bool) {
	if strings.HasPrefix(hostport, "[") {
		if strings.HasSuffix(hostport, "]") {
			return strings.ToLower(hostport[1 : len(hostport)-1]), "", true
		}
		h, p, err := net.SplitHostPort(hostport)
		if err != nil || h == "" || p == "" {
			return "", "", false
		}
		return strings.ToLower(h), p, true
	}
	if strings.Contains(hostport, ":") {
		h, p, err := net.SplitHostPort(hostport)
		if err != nil || h == "" || p == "" {
			return "", "", false
		}
		return strings.ToLower(h), p, true
	}
	return strings.ToLower(hostport), "", true
}

func defaultPortForScheme(scheme string) string {
	if scheme == "https" {
		return "443"
	}
	return "80"
}

func hostsMatch(a, b string) bool {
	if a == b {
		return true
	}
	return isLoopbackHost(a) && isLoopbackHost(b)
}

func isLoopbackHost(h string) bool {
	return h == "localhost" || h == "127.0.0.1" || h == "::1"
}

func checkJSONContentType(r *http.Request) string {
	cts := r.Header.Values("Content-Type")
	if len(cts) > 1 {
		return "Content-Type must be application/json"
	}
	ct := ""
	if len(cts) == 1 {
		ct = strings.TrimSpace(cts[0])
	}
	if ct != "" {
		mediaType, _, err := mime.ParseMediaType(ct)
		if err != nil || mediaType != "application/json" {
			return "Content-Type must be application/json"
		}
		return ""
	}
	// For requests without browser metadata (CLI, curl, raw Go tests), leave
	// absent Content-Type untouched without reading r.Body.
	if strings.TrimSpace(r.Header.Get("Origin")) == "" && strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")) == "" {
		return ""
	}
	// Browser request with absent Content-Type: allow only when body is empty
	// (blocks typeless Blob / sendBeacon CSRF carrying a payload).
	if !requestHasBody(r) {
		return ""
	}
	return "Content-Type must be application/json"
}

func requestHasBody(r *http.Request) bool {
	if r.Body == nil || r.Body == http.NoBody {
		return false
	}
	if r.ContentLength > 0 {
		return true
	}
	if r.ContentLength == 0 && len(r.TransferEncoding) == 0 {
		return false
	}
	var peek [1]byte
	n, err := r.Body.Read(peek[:])
	if n > 0 {
		r.Body = readCloser{
			Reader: io.MultiReader(bytes.NewReader(peek[:n]), r.Body),
			Closer: r.Body,
		}
		return true
	}
	if err == io.EOF {
		return false
	}
	return true
}

type readCloser struct {
	io.Reader
	io.Closer
}

func writeCSRFError(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(newCSRFErrorEnvelope(status, msg))
}
