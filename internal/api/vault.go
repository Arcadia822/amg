package api

import (
	"fmt"
	"net/http"
)

// Vault management surface. It mirrors the Inbox credential reveal that already
// exists on the same trusted boundary: listing returns metadata only, reveal is a
// separate explicit action for one value, and every write carries its value in the
// request body. A value never appears in a URL, a query string, a tool argument, a
// startup command line or a log line — a secret in a URL ends up in proxies, browser
// history and process listings.
//
// Values are written through {app}/vault/{name}: the App is part of the path because a
// name belongs to exactly one App, and the registry refuses a name that App never
// declared in its plugin manifest.

type vaultPutRequest struct {
	// Value is the plaintext to store. It is encrypted before it reaches disk.
	Value string `json:"value"`
	// Rev is the revision the caller read and expects to replace; 0 means "no value is
	// stored yet". A mismatch is a conflict, never an overwrite.
	Rev uint64 `json:"rev"`
}

type vaultRemoveRequest struct {
	Rev uint64 `json:"rev"`
}

func (s *Server) registerVaultRoutes() {
	s.mux.HandleFunc("GET /api/v1/apps/{app}/vault", func(w http.ResponseWriter, r *http.Request) {
		declarations, err := s.Plugins.VaultDeclarations(r.Context(), r.PathValue("app"))
		reply(w, r, declarations, err)
	})

	s.mux.HandleFunc("PUT /api/v1/apps/{app}/vault/{name}", func(w http.ResponseWriter, r *http.Request) {
		var body vaultPutRequest
		if err := decode(w, r, &body); err != nil {
			reply(w, r, nil, err)
			return
		}
		declaration, err := s.Plugins.PutVaultValue(r.Context(), r.PathValue("app"), r.PathValue("name"), body.Value, body.Rev)
		if err != nil {
			reply(w, r, nil, err)
			return
		}
		// The metadata answer is deliberate: a write must not echo the value it stored
		// back through a response body that a caller may log.
		reply(w, r, declaration, nil)
	})

	s.mux.HandleFunc("DELETE /api/v1/apps/{app}/vault/{name}", func(w http.ResponseWriter, r *http.Request) {
		var body vaultRemoveRequest
		if err := decode(w, r, &body); err != nil {
			reply(w, r, nil, err)
			return
		}
		entry, err := s.Plugins.RemoveVaultValue(r.Context(), r.PathValue("app"), r.PathValue("name"), body.Rev)
		if err != nil {
			reply(w, r, nil, err)
			return
		}
		reply(w, r, map[string]any{
			"app":  entry.App,
			"name": entry.Name,
			"kind": entry.Kind,
			"rev":  entry.Rev,
			// An operator needs to know that stopping the process that held the old
			// value is part of the revoke, not an incidental restart.
			"restarted": fmt.Sprintf("plugin processes that declared %s were stopped; the next call re-resolves their environment", entry.App),
		}, nil)
	})

	s.mux.HandleFunc("GET /api/v1/apps/{app}/vault/{name}/reveal", func(w http.ResponseWriter, r *http.Request) {
		value, err := s.Plugins.RevealVaultValue(r.Context(), r.PathValue("app"), r.PathValue("name"))
		if err != nil {
			reply(w, r, nil, err)
			return
		}
		reply(w, r, map[string]any{
			"app":   r.PathValue("app"),
			"name":  r.PathValue("name"),
			"value": value,
		}, nil)
	})
}
