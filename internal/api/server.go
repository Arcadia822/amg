package api

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/arcadia/amg/internal/core"
	"github.com/arcadia/amg/internal/plugin"
	"github.com/arcadia/amg/internal/runtime"
	"github.com/arcadia/amg/internal/version"
	"github.com/arcadia/amg/pkg/model"
	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type Server struct {
	Core     *core.Service
	Plugins  *plugin.Registry
	Tools    *Tools
	Mode     string
	Loopback bool
	AuthMode string
	Version  string
	Protocol string
	// Hosts is the reverse-runtime directory. The host endpoints exist only
	// where a directory is wired, so a local-only gateway never publishes a
	// transport it cannot serve.
	Hosts *runtime.Directory
	mux   *http.ServeMux
	// staticAuthTokenHash stores only the SHA-256 hex digest of an optional
	// static admin bearer token.
	staticAuthTokenHash string
	oauthLimiter        *oauthDeviceRateLimiter
	oauthTouchMu        sync.Mutex
	oauthLastTouch      map[string]time.Time
	oauthClock          func() time.Time
	// publisher owns the MCP tool list, so a catalog change is republished to
	// connected clients instead of leaving the startup definitions in place.
	publisher *ToolPublisher
	// schemas caches the tool catalog's JSON: the payload is the largest answer the
	// gateway serves, it only changes when the catalog does, and every session
	// revalidates it by ETag instead of downloading it again.
	schemasMu   sync.Mutex
	schemasBody []byte
	schemasETag string
	// changeMu/changeCh/changeSeq drive the event-driven /api/v1/stream SSE feed.
	changeMu        sync.Mutex
	changeCh        chan struct{}
	changeSeq       atomic.Uint64
	streamDebounce  time.Duration
	streamKeepalive time.Duration
}

const (
	defaultStreamDebounce  = 120 * time.Millisecond
	defaultStreamKeepalive = 25 * time.Second
)

// changeSnapshot returns the current monotonic change sequence and the channel
// that closes on the next mutation notification.
func (s *Server) changeSnapshot() (uint64, <-chan struct{}) {
	s.changeMu.Lock()
	if s.changeCh == nil {
		s.changeCh = make(chan struct{})
	}
	ch := s.changeCh
	seq := s.changeSeq.Load()
	s.changeMu.Unlock()
	return seq, ch
}

// NotifyChange bumps the stream change version and wakes all connected SSE
// subscribers. Multiple rapid notifications coalesce inside each subscriber's
// debounce window before a single `event: change` frame is emitted.
func (s *Server) NotifyChange() {
	s.changeMu.Lock()
	s.changeSeq.Add(1)
	if s.changeCh != nil {
		close(s.changeCh)
	}
	s.changeCh = make(chan struct{})
	s.changeMu.Unlock()
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

func (r *statusRecorder) Flush() {
	if flusher, ok := r.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

var readOnlyToolNames = map[string]bool{
	"amg_apps":          true,
	"amg_runtimes":      true,
	"amg_session_facts": true,
	"amg_channels":      true,
	"amg_app":           true,
	"amg_notifications": true,
	"amg_wait":          true,
	"amg_subscriptions": true,
	"amg_catalog":       true,
	"amg_validate":      true,
	"amg_group_list":    true,
	"amg_group_messages": true,
	"amg_dm_list":       true,
	"amg_dm_messages":   true,
	"amg_inbox_list":    true,
	"amg_timer_list":    true,
}

func shouldNotifyChange(r *http.Request) bool {
	switch r.Method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
	default:
		return false
	}
	path := r.URL.Path
	if strings.HasSuffix(path, "/heartbeat") || path == "/api/v1/auth/device/token" || path == "/api/v1/auth/device/code" {
		return false
	}
	if strings.HasPrefix(path, "/api/v1/tools/") {
		toolName := strings.TrimPrefix(path, "/api/v1/tools/")
		if readOnlyToolNames[toolName] {
			return false
		}
	}
	return true
}

type ServerOption func(*Server)

func WithMode(mode string) ServerOption {
	return func(s *Server) {
		s.Mode = mode
	}
}

func WithLoopback(loopback bool) ServerOption {
	return func(s *Server) {
		s.Loopback = loopback
	}
}

func WithVersion(v string) ServerOption {
	return func(s *Server) {
		s.Version = v
	}
}

// WithHostDirectory serves the three host transport endpoints through the one
// runtime directory that owns local and remote runtime ids.
func WithHostDirectory(dir *runtime.Directory) ServerOption {
	return func(s *Server) {
		s.Hosts = dir
	}
}

// New builds the Gateway HTTP surface. It fails instead of registering a partial
// tool list, so a malformed definition can never leave a host with missing tools.
func New(service *core.Service, registry *plugin.Registry, opts ...ServerOption) (*Server, error) {
	s := &Server{
		Core:           service,
		Plugins:        registry,
		Tools:          &Tools{Core: service, Catalog: registry},
		Mode:           "local",
		Loopback:       true,
		AuthMode:       model.AuthModeNone,
		Version:        version.Get(),
		Protocol:       fmt.Sprintf("%d", plugin.SupportedProtocolVersion),
		mux:            http.NewServeMux(),
		oauthLimiter:   newOAuthDeviceRateLimiter(oauthDeviceRateLimitPerIP, oauthDeviceRateLimitGlobal, oauthDeviceRateLimitWindow),
		oauthLastTouch: make(map[string]time.Time),
	}
	for _, opt := range opts {
		opt(s)
	}
	if s.Mode == "" {
		s.Mode = "local"
	}
	if s.AuthMode == "" {
		s.AuthMode = model.AuthModeNone
	}
	if s.AuthMode != model.AuthModeNone && s.AuthMode != model.AuthModeDeviceOAuth {
		return nil, fmt.Errorf("invalid auth mode %q: must be %q or %q", s.AuthMode, model.AuthModeNone, model.AuthModeDeviceOAuth)
	}
	if s.Version == "" {
		s.Version = version.Get()
	}
	if s.Protocol == "" {
		s.Protocol = fmt.Sprintf("%d", plugin.SupportedProtocolVersion)
	}
	if err := s.routes(); err != nil {
		return nil, err
	}
	return s, nil
}

// accessContext derives one request's authorization from the headers it presented:
// the calling Harness Session ID, the bearer credential, and operation ID.
// In device_oauth mode, Hub OAuth tokens stay strictly separated from App receiver
// tokens (read from X-AMG-App-Token) and Management reflects loopback or admin scope.
func (s *Server) accessContext(r *http.Request) model.AccessContext {
	resourceID := ""
	if r.URL != nil {
		resourceID = strings.TrimSpace(r.URL.Query().Get("resource_id"))
	}
	if s.authMode() == model.AuthModeDeviceOAuth {
		principal := oauthPrincipalFrom(r.Context())
		return model.AccessContext{
			SessionID:   r.Header.Get("X-AMG-Session-ID"),
			Token:       strings.TrimSpace(r.Header.Get("X-AMG-App-Token")),
			Management:  principal.IsManagement(),
			OperationID: strings.TrimSpace(r.Header.Get("Idempotency-Key")),
			ResourceID:  resourceID,
		}
	}
	auth := r.Header.Get("Authorization")
	token := ""
	if strings.HasPrefix(strings.ToLower(auth), "bearer ") {
		token = strings.TrimSpace(auth[7:])
	}
	return model.AccessContext{
		SessionID:   r.Header.Get("X-AMG-Session-ID"),
		Token:       token,
		Management:  true,
		OperationID: strings.TrimSpace(r.Header.Get("Idempotency-Key")),
		ResourceID:  resourceID,
	}
}

type HelloResponse struct {
	Name           string `json:"name"`
	Version        string `json:"version"`
	Protocol       string `json:"protocol"`
	Mode           string `json:"mode"`
	AuthMode       string `json:"auth_mode,omitempty"`
	TrustedNetwork string `json:"trusted_network"`
}

func (s *Server) Hello() HelloResponse {
	authMode := s.authMode()
	trusted := "AMG operates without authentication on a trusted loopback boundary."
	if authMode == model.AuthModeDeviceOAuth {
		trusted = "OAuth 2.0 device flow authentication is active on this gateway."
	} else if !s.Loopback {
		trusted = "WARNING: AMG is running without authentication on a non-loopback interface. It must only be accessible over a trusted network boundary (e.g. Tailscale or private LAN)."
	}
	return HelloResponse{
		Name:           "amg",
		Version:        s.Version,
		Protocol:       s.Protocol,
		Mode:           s.Mode,
		AuthMode:       authMode,
		TrustedNetwork: trusted,
	}
}

func (s *Server) Handler() http.Handler {
	return csrfMiddleware(s.oauthAuthMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := model.WithAccessContext(r.Context(), s.accessContext(r))
		if !shouldNotifyChange(r) {
			s.mux.ServeHTTP(w, r.WithContext(ctx))
			return
		}
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		s.mux.ServeHTTP(rec, r.WithContext(ctx))
		if rec.status < http.StatusBadRequest {
			s.NotifyChange()
		}
	})))
}

// publishMCP republishes the live catalog's tool definitions to the MCP server after
// a successful catalog change (install, enable/disable, uninstall). The registry
// change has already happened, so a republish failure is reported as its own error
// rather than hidden: the SDK validates the whole list first and the previously
// published tools stay in place, so a caller never sees a partial tool list.
func (s *Server) publishMCP() error {
	if s.publisher == nil {
		return nil
	}
	s.invalidateSchemas()
	if err := s.publisher.Publish(Definitions(s.Plugins)); err != nil {
		return fmt.Errorf("catalog changed but the MCP tool list could not be republished: %w", err)
	}
	return nil
}

// gzipMinBytes avoids compressing small answers whose gzip envelope would be
// larger than the JSON itself. The tool catalog is the large one: it is mostly
// repeated field and operator enums, so gzip cuts it by an order of magnitude.
const gzipMinBytes = 1024

func reply(w http.ResponseWriter, r *http.Request, value any, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Add("Vary", "Accept-Encoding")
	status := http.StatusOK
	payload := value
	if err != nil {
		status, payload = classifyAPIError(err)
	}

	var raw bytes.Buffer
	if encodeErr := json.NewEncoder(&raw).Encode(payload); encodeErr != nil {
		return
	}
	writeJSONBytes(w, r, status, raw.Bytes())
}

// writeJSONBytes writes an encoded JSON body, compressing it when the caller
// accepts gzip and the body is large enough for the envelope to pay off.
func writeJSONBytes(w http.ResponseWriter, r *http.Request, status int, raw []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Add("Vary", "Accept-Encoding")
	if len(raw) >= gzipMinBytes && acceptsGzip(r.Header.Get("Accept-Encoding")) {
		var compressed bytes.Buffer
		writer := gzip.NewWriter(&compressed)
		_, writeErr := writer.Write(raw)
		closeErr := writer.Close()
		if writeErr == nil && closeErr == nil {
			w.Header().Set("Content-Encoding", "gzip")
			w.WriteHeader(status)
			_, _ = w.Write(compressed.Bytes())
			return
		}
	}
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

// toolSchemas serves the cached catalog with an ETag. A session that already
// holds this catalog revalidates it with one round trip (304) instead of
// pulling the whole payload again, which matters on a tailnet or a thin uplink.
func (s *Server) toolSchemas(w http.ResponseWriter, r *http.Request) {
	body, etag, err := s.schemaPayload()
	if err != nil {
		reply(w, r, nil, err)
		return
	}
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "no-cache")
	if etagMatches(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	writeJSONBytes(w, r, http.StatusOK, body)
}

// schemaPayload renders the catalog once and keeps the bytes until the catalog
// changes, so repeated discovery does not re-render every tool schema.
func (s *Server) schemaPayload() ([]byte, string, error) {
	s.schemasMu.Lock()
	defer s.schemasMu.Unlock()
	if s.schemasBody == nil {
		raw, err := json.Marshal(Definitions(s.Plugins))
		if err != nil {
			return nil, "", fmt.Errorf("encode tool schemas: %w", err)
		}
		sum := sha256.Sum256(raw)
		s.schemasBody = raw
		s.schemasETag = `"` + hex.EncodeToString(sum[:16]) + `"`
	}
	return s.schemasBody, s.schemasETag, nil
}

// invalidateSchemas drops the cached catalog after a catalog change.
func (s *Server) invalidateSchemas() {
	s.schemasMu.Lock()
	s.schemasBody = nil
	s.schemasETag = ""
	s.schemasMu.Unlock()
}

// etagMatches reports whether an If-None-Match header names etag, honoring the
// list form and weak validators (W/"..." carries the same payload identity).
func etagMatches(header, etag string) bool {
	header = strings.TrimSpace(header)
	if header == "" {
		return false
	}
	for _, candidate := range strings.Split(header, ",") {
		candidate = strings.TrimSpace(candidate)
		if candidate == "*" || candidate == etag || strings.TrimPrefix(candidate, "W/") == etag {
			return true
		}
	}
	return false
}

// acceptsGzip honors an explicit "gzip;q=0" while accepting the gzip token or
// the "*" wildcard otherwise.
func acceptsGzip(header string) bool {
	for _, part := range strings.Split(header, ",") {
		fields := strings.Split(part, ";")
		token := strings.TrimSpace(fields[0])
		if token != "*" && !strings.EqualFold(token, "gzip") {
			continue
		}
		for _, param := range fields[1:] {
			param = strings.TrimSpace(param)
			if !strings.HasPrefix(param, "q=") {
				continue
			}
			q, parseErr := strconv.ParseFloat(strings.TrimPrefix(param, "q="), 64)
			if parseErr == nil && q == 0 {
				return false
			}
		}
		return true
	}
	return false
}

// subscriberRead wraps one session-scoped read route. A request that presents a
// session header may only read that session's own rows, so naming another
// subscriber in the path is refused instead of trusted. The trusted-network
// management surface sends no session header and keeps its read.
func (s *Server) subscriberRead(h func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if caller := strings.TrimSpace(model.AccessContextFrom(r.Context()).SessionID); caller != "" && caller != id {
			reply(w, r, nil, fmt.Errorf("%w: a session may read only its own subscriber rows", model.ErrForbidden))
			return
		}
		h(w, r, id)
	}
}

// sanitizeWebhookHeaders drops every credential-bearing header before plugin
// recognition and event persistence. The keyword markers are the whole rule: a
// signature, token, secret or API key header is never something a plugin or a
// stored event may observe.
func sanitizeWebhookHeaders(header http.Header) map[string]string {
	headers := make(map[string]string, len(header))
	for k := range header {
		if credentialHeader(k) {
			continue
		}
		headers[k] = header.Get(k)
	}
	return headers
}

// credentialHeader reports whether one raw webhook header carries authentication
// material that must never reach plugin recognition or event persistence: an
// Authorization / Proxy-Authorization / Cookie value, the gateway's own session
// header, or a per-provider shared secret such as an API key, a webhook token, an
// HMAC signature or a temporary cloud credential. Source identity headers (event
// kind, delivery id, hook target) are kept, so a plugin still recognizes the raw
// request exactly as before.
func credentialHeader(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	switch lower {
	case "authorization", "proxy-authorization", "proxy_authorization",
		"cookie", "set-cookie", "set_cookie",
		"x-amg-session-id", "x-amg-session", "x-amg-token", "x-amg-management-key", "x-amg-endpoint-generation":
		return true
	}
	for _, marker := range []string{"token", "secret", "signature", "api-key", "apikey", "credential", "bearer"} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

func decode(w http.ResponseWriter, r *http.Request, v any) error {
	r.Body = http.MaxBytesReader(w, r.Body, 8<<20)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	var extra any
	if err := d.Decode(&extra); err != io.EOF {
		return errors.New("body must contain one JSON value")
	}
	return nil
}

func (s *Server) routes() error {
	s.mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) { reply(w, r, map[string]any{"ok": true}, nil) })
	s.mux.HandleFunc("GET /api/v1/hello", func(w http.ResponseWriter, r *http.Request) { reply(w, r, s.Hello(), nil) })
	s.registerOAuthRoutes()
	s.mux.HandleFunc("GET /api/v1/tool-schemas", s.toolSchemas)
	s.mux.HandleFunc("GET /api/v1/runtimes", func(w http.ResponseWriter, r *http.Request) { reply(w, r, s.Core.Runtimes(), nil) })
	if s.Hosts != nil {
		// The reverse-runtime transport: one whole-batch registration, one
		// command stream per generation, one result channel. They are one
		// versioned surface and are registered together.
		s.mux.HandleFunc("POST /api/v1/hosts/register", s.hostRegister)
		s.mux.HandleFunc("GET /api/v1/hosts/{host_id}/commands", s.hostCommands)
		s.mux.HandleFunc("POST /api/v1/hosts/{host_id}/results", s.hostResults)
	}
	s.mux.HandleFunc("POST /webhook", func(w http.ResponseWriter, r *http.Request) {
		// POST /webhook is the gateway's own inbound endpoint. It carries no
		// account, token or session credential gate: publication is public by
		// design, and the FAC-23 cutover removed the old account-auth remnants
		// together with the agent_message/webhook fallback Apps. The raw body is
		// read once and handed to recognition as these exact bytes: a parsed or
		// rewritten copy would no longer be what the sender delivered. Only
		// non-credential headers are kept and the raw body is preserved. A request
		// an installed plugin claims is ingested under that App; anything
		// unclaimed, or claimed but refused by the claimed App's schema, is staged
		// under the Unrecognized App for debugging - stored with its failure
		// reason and never delivered as a wake-up.
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8<<20))
		if err != nil {
			reply(w, r, nil, err)
			return
		}
		headers := sanitizeWebhookHeaders(r.Header)
		claimed, failure := s.Plugins.RecognizeInbound(r.Context(), headers, body)
		if claimed != nil {
			// The gateway, never the plugin, decides what this request proved. No
			// inbound verification exists, so a recognized delivery is recorded as
			// an unverified source even if the recognizing plugin asserted
			// otherwise: an App never marks its own source verified.
			claimed.Source.Verified = false
			admitted, err := s.Core.Ingest(r.Context(), *claimed)
			if err == nil {
				reply(w, r, publishAdmission(s.Core, r.Context(), admitted), nil)
				return
			}
			if !errors.Is(err, core.ErrAdmissionRejected) {
				reply(w, r, nil, err)
				return
			}
			// The claim was recognized but the gateway refused the event: stage
			// it with the refusal so the malformed delivery stays inspectable.
			failure = plugin.UnrecognizedFailure{Reason: plugin.UnrecognizedReasonSchemaInvalid, Detail: err.Error()}
		}
		staged := plugin.StageUnrecognizedEvent(headers, body, r.Header.Get("Content-Type"), failure, time.Now().UTC())
		admitted, err := s.Core.Ingest(r.Context(), staged)
		if err != nil {
			reply(w, r, nil, err)
			return
		}
		reply(w, r, publishAdmission(s.Core, r.Context(), admitted), nil)
	})
	s.mux.HandleFunc("POST /api/v1/events", func(w http.ResponseWriter, r *http.Request) {
		var p model.Event
		if err := decode(w, r, &p); err != nil {
			reply(w, r, nil, err)
			return
		}
		p.Source.Verified = false
		admitted, err := s.Core.Ingest(r.Context(), p)
		if err != nil {
			reply(w, r, nil, err)
			return
		}
		reply(w, r, publishAdmission(s.Core, r.Context(), admitted), nil)
	})
	s.mux.HandleFunc("GET /api/v1/subscribers", func(w http.ResponseWriter, r *http.Request) {
		v, err := s.Core.Subscribers(r.Context())
		reply(w, r, v, err)
	})
	s.mux.HandleFunc("POST /api/v1/sessions", func(w http.ResponseWriter, r *http.Request) {
		var p model.Subscriber
		if err := decode(w, r, &p); err != nil {
			reply(w, r, nil, err)
			return
		}
		v, err := s.Core.RegisterSession(r.Context(), p)
		reply(w, r, v, err)
	})
	s.mux.HandleFunc("POST /api/v1/sessions/{id}/end", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		generation := strings.TrimSpace(r.Header.Get("X-AMG-Endpoint-Generation"))
		claim := strings.TrimSpace(r.Header.Get("X-AMG-Endpoint-Claim"))
		access := model.AccessContextFrom(r.Context())
		if access.SessionID != "" && (access.SessionID != id || (generation == "" && claim == "")) {
			reply(w, r, nil, core.ErrForbidden)
			return
		}
		err := s.Core.EndSessionOwnership(r.Context(), id, generation, claim)
		reply(w, r, map[string]any{"ok": err == nil}, err)
	})
	// The session endpoint is the session's one live notification stream. It is
	// an SSE attach, not the placeholder /api/v1/stream below: the response is
	// framed as ready + notification events, the caller must present its own
	// session id, and a new attach replaces the previous one.
	s.mux.HandleFunc("GET /api/v1/sessions/{id}/endpoint", s.sessionEndpoint)
	s.mux.HandleFunc("POST /api/v1/sessions/{id}/endpoint/heartbeat", s.sessionEndpointHeartbeat)
	s.mux.HandleFunc("POST /api/v1/sessions/{id}/heartbeat", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if id == "" || strings.TrimSpace(r.Header.Get("X-AMG-Session-ID")) != id {
			reply(w, r, nil, fmt.Errorf("%w: X-AMG-Session-ID must equal the session id", core.ErrForbidden))
			return
		}
		ts, err := s.Core.RecordSessionHeartbeat(r.Context(), id)
		if errors.Is(err, core.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		if err != nil {
			reply(w, r, nil, err)
			return
		}
		reply(w, r, map[string]any{"ok": true, "session_id": id, "last_heartbeat_at": ts}, nil)
	})
	s.mux.HandleFunc("PUT /api/v1/sessions/{id}/agent", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if caller := strings.TrimSpace(model.AccessContextFrom(r.Context()).SessionID); caller != "" && caller != id {
			reply(w, r, nil, fmt.Errorf("%w: a session may claim an agent only for itself", core.ErrForbidden))
			return
		}
		var p struct {
			Name                 string `json:"name"`
			AgentID              string `json:"agent_id"`
			MigrateSubscriptions *bool  `json:"migrate_subscriptions,omitempty"`
		}
		if err := decode(w, r, &p); err != nil {
			reply(w, r, nil, err)
			return
		}
		name := strings.TrimSpace(p.Name)
		agentID := strings.TrimSpace(p.AgentID)
		if name != "" && agentID != "" && name != agentID {
			reply(w, r, nil, fmt.Errorf("%w: name and agent_id disagree", core.ErrInvalid))
			return
		}
		if name == "" {
			name = agentID
		}
		att, err := s.Core.AttachSessionAgent(r.Context(), id, name, core.AttachSessionAgentOptions{
			MigrateSubscriptions: p.MigrateSubscriptions,
		})
		reply(w, r, att, err)
	})
	s.mux.HandleFunc("GET /api/v1/owners/{owner_id}/mail-holds", func(w http.ResponseWriter, r *http.Request) {
		includeResolved := r.URL.Query().Get("all") == "1" || r.URL.Query().Get("all") == "true"
		holds, err := s.Core.ListOwnerMailHolds(r.Context(), r.PathValue("owner_id"), includeResolved)
		reply(w, r, map[string]any{"holds": holds}, err)
	})
	s.mux.HandleFunc("POST /api/v1/sessions/{id}/mail-holds/drain", func(w http.ResponseWriter, r *http.Request) {
		drained, err := s.Core.DrainOwnerMailHolds(r.Context(), r.PathValue("id"), false)
		reply(w, r, map[string]any{"drained": drained}, err)
	})
	s.mux.HandleFunc("GET /api/v1/groups", func(w http.ResponseWriter, r *http.Request) {
		groups, err := s.Core.ListGroups(r.Context(), model.GroupListFilter{
			Kind:   r.URL.Query().Get("kind"),
			Status: r.URL.Query().Get("status"),
		})
		reply(w, r, map[string]any{"groups": groups}, err)
	})
	s.mux.HandleFunc("POST /api/v1/groups", func(w http.ResponseWriter, r *http.Request) {
		var req model.GroupCreateRequest
		if err := decode(w, r, &req); err != nil {
			reply(w, r, nil, err)
			return
		}
		group, err := s.Core.CreateGroup(r.Context(), req)
		reply(w, r, group, err)
	})
	s.mux.HandleFunc("GET /api/v1/groups/{id}", func(w http.ResponseWriter, r *http.Request) {
		group, err := s.Core.GetGroup(r.Context(), r.PathValue("id"))
		reply(w, r, group, err)
	})
	s.mux.HandleFunc("DELETE /api/v1/groups/{id}", func(w http.ResponseWriter, r *http.Request) {
		err := s.Core.DeleteGroup(r.Context(), r.PathValue("id"))
		reply(w, r, map[string]any{"deleted": true}, err)
	})
	s.mux.HandleFunc("PUT /api/v1/groups/{id}/members", func(w http.ResponseWriter, r *http.Request) {
		var req model.GroupMembersUpdateRequest
		if err := decode(w, r, &req); err != nil {
			reply(w, r, nil, err)
			return
		}
		req.GroupID = r.PathValue("id")
		group, err := s.Core.UpdateGroupMembers(r.Context(), req)
		reply(w, r, group, err)
	})
	s.mux.HandleFunc("POST /api/v1/groups/{id}/messages", func(w http.ResponseWriter, r *http.Request) {
		var req model.GroupPostRequest
		if err := decode(w, r, &req); err != nil {
			reply(w, r, nil, err)
			return
		}
		req.GroupID = r.PathValue("id")
		req.TrustedManagement = true
		res, err := s.Core.PostGroupMessage(r.Context(), req)
		reply(w, r, res, err)
	})
	s.mux.HandleFunc("GET /api/v1/groups/{id}/messages", func(w http.ResponseWriter, r *http.Request) {
		afterSeq := int64(0)
		if raw := r.URL.Query().Get("after_seq"); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n < 0 {
				reply(w, r, nil, errors.New("invalid after_seq"))
				return
			}
			afterSeq = n
		}
		limit := 50
		if raw := r.URL.Query().Get("limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > 200 {
				reply(w, r, nil, errors.New("invalid limit"))
				return
			}
			limit = n
		}
		res, err := s.Core.ListGroupMessages(r.Context(), r.PathValue("id"), r.URL.Query().Get("target"), afterSeq, limit)
		reply(w, r, res, err)
	})
	s.mux.HandleFunc("POST /api/v1/groups/{id}/stop", func(w http.ResponseWriter, r *http.Request) {
		var p struct {
			Stopped *bool  `json:"stopped"`
			By      string `json:"by"`
		}
		if err := decode(w, r, &p); err != nil {
			reply(w, r, nil, err)
			return
		}
		stopped := true
		if p.Stopped != nil {
			stopped = *p.Stopped
		}
		group, err := s.Core.SetGroupStopped(r.Context(), r.PathValue("id"), stopped, p.By)
		reply(w, r, group, err)
	})
	s.mux.HandleFunc("POST /api/v1/groups/{id}/close", func(w http.ResponseWriter, r *http.Request) {
		var p struct {
			By     string `json:"by"`
			Reason string `json:"reason"`
		}
		if err := decode(w, r, &p); err != nil {
			reply(w, r, nil, err)
			return
		}
		if strings.TrimSpace(p.By) == "" {
			p.By = "human"
		}
		group, err := s.Core.CloseGroup(r.Context(), r.PathValue("id"), p.By, p.Reason)
		reply(w, r, group, err)
	})
	s.registerDMRoutes()
	s.mux.HandleFunc("GET /api/v1/overview", s.handleOverview)
	s.mux.HandleFunc("GET /api/v1/trace/{id}", s.handleTrace)
	s.mux.HandleFunc("GET /api/v1/diagnostics/summary", s.handleDiagnosticsSummary)
	s.mux.HandleFunc("PUT /api/v1/agents/{id}", func(w http.ResponseWriter, r *http.Request) {
		var p struct {
			Title    string              `json:"title"`
			Settings model.AgentSettings `json:"settings"`
		}
		if err := decode(w, r, &p); err != nil {
			reply(w, r, nil, err)
			return
		}
		v := model.Subscriber{ID: r.PathValue("id"), Kind: "agent", Title: p.Title, Harness: p.Settings.Harness, Workspace: p.Settings.Workspace, Settings: &p.Settings}
		err := s.Core.PutAgent(r.Context(), v, p.Settings)
		reply(w, r, v, err)
	})
	// The unified subscription boundary replaces the old persistent-rule routes. It
	// hands Core the credential the request actually presented - never a stored or
	// inferred one - so a subscription to a protected App needs the same receiver
	// token here as the agent tools need, and management scope is not accepted as a
	// substitute for it.
	s.mux.HandleFunc("GET /api/v1/subscriptions", func(w http.ResponseWriter, r *http.Request) {
		v, err := s.Core.Subscriptions(r.Context(), r.URL.Query().Get("owner_id"))
		reply(w, r, v, err)
	})
	s.mux.HandleFunc("POST /api/v1/subscriptions", func(w http.ResponseWriter, r *http.Request) {
		var p model.SubscriptionRequest
		if err := decode(w, r, &p); err != nil {
			reply(w, r, nil, err)
			return
		}
		v, err := s.Core.CreateSubscription(r.Context(), p.Subscription())
		reply(w, r, v, err)
	})
	s.mux.HandleFunc("PUT /api/v1/subscriptions/{id}", func(w http.ResponseWriter, r *http.Request) {
		var p model.SubscriptionRequest
		if err := decode(w, r, &p); err != nil {
			reply(w, r, nil, err)
			return
		}
		record := p.Subscription()
		record.ID = r.PathValue("id")
		v, err := s.Core.CreateSubscription(r.Context(), record)
		reply(w, r, v, err)
	})
	s.mux.HandleFunc("DELETE /api/v1/subscriptions/{id}", func(w http.ResponseWriter, r *http.Request) {
		err := s.Core.CancelSubscription(r.Context(), r.PathValue("id"))
		reply(w, r, map[string]any{"ok": err == nil}, err)
	})
	// A session-scoped read is bound to the caller that presents its own session
	// header: one session can never enumerate another session's rows by naming it
	// in the path. The management surface carries no session header and keeps its
	// trusted-network read.
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/apps", s.subscriberRead(func(w http.ResponseWriter, r *http.Request, id string) {
		v, err := s.Core.Apps(r.Context(), id)
		reply(w, r, v, err)
	}))
	// The shared UI read route returns the unified records only.
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/rules", s.subscriberRead(func(w http.ResponseWriter, r *http.Request, id string) {
		v, err := s.Core.SubscriptionsForSubscriber(r.Context(), id)
		reply(w, r, map[string]any{"subscriptions": v}, err)
	}))
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/apps/{app}/events", s.subscriberRead(func(w http.ResponseWriter, r *http.Request, id string) {
		limit := 30
		if raw := r.URL.Query().Get("limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > 100 {
				reply(w, r, nil, errors.New("invalid limit"))
				return
			}
			limit = n
		}
		scope := r.URL.Query().Get("scope")
		var v any
		var err error
		switch scope {
		case "", "received":
			v, err = s.Core.Events(r.Context(), id, r.PathValue("app"), r.URL.Query().Get("cursor"), limit)
		case "retained":
			v, err = s.Core.EventsRetained(r.Context(), id, r.PathValue("app"), r.URL.Query().Get("cursor"), limit)
		default:
			reply(w, r, nil, fmt.Errorf("invalid scope %q", scope))
			return
		}
		reply(w, r, v, err)
	}))
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/events/{event}", s.subscriberRead(func(w http.ResponseWriter, r *http.Request, id string) {
		v, err := s.Core.Detail(r.Context(), id, r.PathValue("event"), false)
		reply(w, r, v, err)
	}))
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/notifications", s.subscriberRead(func(w http.ResponseWriter, r *http.Request, id string) {
		v, err := s.Core.Notifications(r.Context(), id)
		reply(w, r, v, err)
	}))
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/triggers", s.subscriberRead(func(w http.ResponseWriter, r *http.Request, id string) {
		v, err := s.Core.Triggers(r.Context(), id)
		reply(w, r, v, err)
	}))
	s.mux.HandleFunc("GET /api/v1/subscribers/{id}/behaviors", s.subscriberRead(func(w http.ResponseWriter, r *http.Request, id string) {
		v, err := s.Core.BehaviorResults(r.Context(), id)
		reply(w, r, v, err)
	}))
	s.mux.HandleFunc("GET /api/v1/apps", func(w http.ResponseWriter, r *http.Request) {
		apps, err := s.Core.CatalogApps(r.Context())
		reply(w, r, apps, err)
	})
	s.mux.HandleFunc("GET /api/v1/channels", func(w http.ResponseWriter, r *http.Request) {
		channels, err := s.Core.BotChannels(r.Context())
		reply(w, r, channels, err)
	})
	s.mux.HandleFunc("GET /api/v1/plugins", func(w http.ResponseWriter, r *http.Request) { reply(w, r, s.Plugins.Plugins(), nil) })
	s.mux.HandleFunc("POST /api/v1/plugins", func(w http.ResponseWriter, r *http.Request) {
		var p struct {
			Path string `json:"path"`
		}
		if err := decode(w, r, &p); err != nil {
			reply(w, r, nil, err)
			return
		}
		err := s.Plugins.Install(r.Context(), p.Path)
		if err == nil {
			err = s.publishMCP()
		}
		reply(w, r, map[string]any{"ok": err == nil}, err)
	})
	s.mux.HandleFunc("PUT /api/v1/plugins/{id}/enabled", func(w http.ResponseWriter, r *http.Request) {
		var p struct {
			Enabled bool `json:"enabled"`
		}
		if err := decode(w, r, &p); err != nil {
			reply(w, r, nil, err)
			return
		}
		err := s.Plugins.SetEnabled(r.Context(), r.PathValue("id"), p.Enabled)
		if err == nil {
			err = s.publishMCP()
		}
		reply(w, r, map[string]any{"ok": err == nil}, err)
	})
	s.mux.HandleFunc("DELETE /api/v1/plugins/{id}", func(w http.ResponseWriter, r *http.Request) {
		err := s.Plugins.Uninstall(r.Context(), r.PathValue("id"))
		if err == nil {
			err = s.publishMCP()
		}
		reply(w, r, map[string]any{"ok": err == nil}, err)
	})
	s.mux.HandleFunc("POST /api/v1/tools/{name}", func(w http.ResponseWriter, r *http.Request) {
		var p json.RawMessage
		if err := decode(w, r, &p); err != nil {
			reply(w, r, nil, err)
			return
		}
		v, err := s.Tools.Call(r.Context(), r.Header.Get("X-AMG-Session-ID"), r.PathValue("name"), p)
		reply(w, r, v, err)
	})
	s.mux.HandleFunc("GET /api/v1/stream", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			reply(w, r, nil, errors.New("streaming unavailable"))
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("X-Accel-Buffering", "no")
		// Flush headers immediately with an SSE comment so clients mark the
		// stream connected without triggering a spurious message/refresh event.
		if _, err := fmt.Fprint(w, ": connected\n\n"); err != nil {
			return
		}
		flusher.Flush()

		debounceDur := s.streamDebounce
		if debounceDur <= 0 {
			debounceDur = defaultStreamDebounce
		}
		keepaliveDur := s.streamKeepalive
		if keepaliveDur <= 0 {
			keepaliveDur = defaultStreamKeepalive
		}

		lastSeq, ch := s.changeSnapshot()
		keepalive := time.NewTimer(keepaliveDur)
		defer keepalive.Stop()
		resetKeepalive := func() {
			if !keepalive.Stop() {
				select {
				case <-keepalive.C:
				default:
				}
			}
			keepalive.Reset(keepaliveDur)
		}

		for {
			select {
			case <-r.Context().Done():
				return
			case <-keepalive.C:
				if _, err := fmt.Fprint(w, ": keepalive\n\n"); err != nil {
					return
				}
				flusher.Flush()
				keepalive.Reset(keepaliveDur)
			case <-ch:
				// Coalesce rapid mutations into a single event: change frame.
				timer := time.NewTimer(debounceDur)
				select {
				case <-r.Context().Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				seq, nextCh := s.changeSnapshot()
				ch = nextCh
				if seq == lastSeq {
					continue
				}
				lastSeq = seq
				if _, err := fmt.Fprintf(w, "event: change\ndata: {\"seq\":%d}\n\n", seq); err != nil {
					return
				}
				flusher.Flush()
				resetKeepalive()
			}
		}
	})
	// The MCP endpoint and GET /api/v1/tool-schemas both derive from the same
	// Definitions call, and every catalog change republishes this one server through
	// the SDK, so a host never reads a stale branch for an installed or removed app.
	// Resource management operates over the trusted network boundary without a global
	// management key. The app itself decides what the action means.
	manageResource := func(action string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			v, err := s.Plugins.ManageResource(r.Context(), r.PathValue("app"), r.PathValue("id"), action)
			reply(w, r, v, err)
		}
	}
	s.mux.HandleFunc("GET /api/v1/apps/{app}/resources/{id}/credential", manageResource("credential"))
	s.mux.HandleFunc("POST /api/v1/apps/{app}/resources/{id}/close", manageResource("close"))
	s.mux.HandleFunc("POST /api/v1/apps/{app}/resources/{id}/legacy-isolation", func(w http.ResponseWriter, r *http.Request) {
		v, err := s.Core.PreserveLegacyThreads(r.Context(), r.PathValue("app"), r.PathValue("id"))
		reply(w, r, v, err)
	})
	s.mux.HandleFunc("POST /api/v1/apps/{app}/manage", func(w http.ResponseWriter, r *http.Request) {
		if s.Plugins == nil {
			reply(w, r, nil, fmt.Errorf("app management unavailable"))
			return
		}
		var req struct {
			Action string          `json:"action"`
			Input  json.RawMessage `json:"input"`
		}
		if err := decode(w, r, &req); err != nil {
			reply(w, r, nil, err)
			return
		}
		v, err := s.Plugins.ManageApp(r.Context(), r.PathValue("app"), req.Action, req.Input)
		reply(w, r, v, err)
	})
	s.mux.HandleFunc("GET /api/v1/apps/{app}/resources/{id}/owner", func(w http.ResponseWriter, r *http.Request) {
		resource, err := s.Core.AppResourceOwner(r.Context(), r.PathValue("app"), r.PathValue("id"))
		reply(w, r, resource, err)
	})
	ownerChange := func(unbind bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			var input struct {
				OwnerID string `json:"owner_id"`
			}
			if err := decode(w, r, &input); err != nil {
				reply(w, r, nil, err)
				return
			}
			var resource model.AppResource
			var err error
			if unbind {
				resource, err = s.Core.UnbindAppResource(r.Context(), r.PathValue("app"), r.PathValue("id"), input.OwnerID)
			} else {
				resource, err = s.Core.BindAppResource(r.Context(), r.PathValue("app"), r.PathValue("id"), input.OwnerID)
			}
			reply(w, r, resource, err)
		}
	}
	s.mux.HandleFunc("PUT /api/v1/apps/{app}/resources/{id}/owner", ownerChange(false))
	s.mux.HandleFunc("DELETE /api/v1/apps/{app}/resources/{id}/owner", ownerChange(true))
	// Credentials and settings are stored through their own management surface: the
	// App is part of the path, listing is metadata only, and reveal is one explicit
	// action per value.
	s.registerVaultRoutes()
	// The MCP endpoint derives its authorization from the same headers as the HTTP
	// surface, so both transports reach the same tools by the same caller contract.
	// A transport that carries no request headers at all keeps the authorization the
	// middleware derived from the connection instead of discarding it.
	var mcpSessionMu sync.Mutex
	mcpSessions := make(map[*mcp.ServerSession]string)

	call := func(ctx context.Context, req *mcp.CallToolRequest, name string, args json.RawMessage) (any, error) {
		var headerOpID string
		var sessID string
		if req.Extra != nil && len(req.Extra.Header) > 0 {
			httpReq := (&http.Request{Header: req.Extra.Header}).WithContext(ctx)
			ctx = model.WithAccessContext(ctx, s.accessContext(httpReq))
			headerOpID = strings.TrimSpace(req.Extra.Header.Get("Idempotency-Key"))
			sessID = strings.TrimSpace(req.Extra.Header.Get("X-AMG-Session-ID"))
		}
		if req.Session != nil {
			mcpSessionMu.Lock()
			bound, isBound := mcpSessions[req.Session]
			mcpSessionMu.Unlock()
			if isBound {
				if sessID != "" && bound != sessID {
					return nil, errors.New("cannot change X-AMG-Session-ID on an existing MCP connection")
				}
				sessID = bound
				accessCtx := model.AccessContextFrom(ctx)
				accessCtx.SessionID = bound
				ctx = model.WithAccessContext(ctx, accessCtx)
			} else if sessID != "" {
				// Verify the presented session is a registered, active session kind before binding.
				// Verified without holding mcpSessionMu so store calls do not block peer sessions.
				sub, err := s.Core.Subscriber(ctx, sessID)
				if err != nil || sub.Kind != "session" || sub.Status != "active" {
					return nil, errors.New("unknown AMG Session ID")
				}
				mcpSessionMu.Lock()
				if existingBound, ok := mcpSessions[req.Session]; ok {
					if existingBound != sessID {
						mcpSessionMu.Unlock()
						return nil, errors.New("cannot change X-AMG-Session-ID on an existing MCP connection")
					}
				} else {
					mcpSessions[req.Session] = sessID
					sess := req.Session
					go func() {
						sess.Wait()
						mcpSessionMu.Lock()
						delete(mcpSessions, sess)
						mcpSessionMu.Unlock()
					}()
				}
				mcpSessionMu.Unlock()
				accessCtx := model.AccessContextFrom(ctx)
				accessCtx.SessionID = sessID
				ctx = model.WithAccessContext(ctx, accessCtx)
			}
		}
		var metaOpID string
		if req.Params != nil && req.Params.Meta != nil {
			if raw, exists := req.Params.Meta["amg/operation-id"]; exists {
				v, ok := raw.(string)
				if !ok {
					return nil, errors.New("invalid amg/operation-id in meta: must be a non-empty string")
				}
				trimmed := strings.TrimSpace(v)
				if trimmed == "" {
					return nil, errors.New("invalid amg/operation-id in meta: cannot be empty")
				}
				metaOpID = trimmed
			}
		}
		if metaOpID != "" && headerOpID != "" && metaOpID != headerOpID {
			return nil, errors.New("conflicting operation ID: meta amg/operation-id and Idempotency-Key header mismatch")
		}
		opID := metaOpID
		if opID == "" {
			opID = headerOpID
		}
		if opID != "" {
			ctx = model.WithOperationID(ctx, opID)
		}
		return s.Tools.Call(ctx, model.AccessContextFrom(ctx).SessionID, name, args)
	}
	publisher, err := NewMCPPublisher(call, s.Plugins)
	if err != nil {
		return fmt.Errorf("failed to build MCP tool list: %w", err)
	}
	s.publisher = publisher
	// Streamable HTTP MCP endpoint. SessionTimeout provides conservative idle
	// transport session reclamation (15 minutes, well beyond the 300s long-poll
	// expectation of amg_wait). When idle, the MCP transport session is closed,
	// allowing sess.Wait() to unblock and clean up mcpSessions.
	// This only recycles the transport connection; it does not terminate the Agent
	// or subscriber session in Core, and an Agent may reconnect at any time.
	s.mux.Handle("/mcp", mcp.NewStreamableHTTPHandler(
		func(*http.Request) *mcp.Server { return publisher.Server() },
		&mcp.StreamableHTTPOptions{
			JSONResponse:   true,
			SessionTimeout: 15 * time.Minute,
		},
	))
	return nil
}
