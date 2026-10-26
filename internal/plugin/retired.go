package plugin

import (
	"strings"

	"github.com/arcadia/amg/internal/model"
)

// retiredBuiltinApps are the App identities the FAC-23 cutover removed from
// the live catalog. agent_message lost the direct/channel messaging surface to
// the Inbox default addresses; webhook lost its unmatched-request fallback role
// to the Unrecognized staging App. The one-shot startup migration rewrites
// their stored events into the read-only archive identity "historical"; the
// two legacy ids keep a read grant only so a row caught mid-migration stays
// readable. Stored events remain readable historical facts through this
// read-only grant in AuthorizeApp; no other operation resolves them, so the
// ids are archive labels at the authorization boundary and never living App
// APIs.
var retiredBuiltinApps = map[string]bool{
	model.HistoricalAppID: true,
	"agent_message":       true,
	"webhook":             true,
}

func isRetiredBuiltinApp(appID string) bool {
	return retiredBuiltinApps[strings.TrimSpace(appID)]
}

// inboundDeliveryIdentity extracts the source delivery identity of one raw
// inbound request when the provider presented one. Staged Unrecognized events
// dedupe only on such a real identity: two identical bodies without one are
// independent requests and are stored as independent records.
func inboundDeliveryIdentity(headers map[string]string) string {
	for _, name := range []string{"x-github-delivery", "x-linear-delivery", "x-delivery-id", "x-hook-delivery"} {
		for header, value := range headers {
			if !strings.EqualFold(header, name) {
				continue
			}
			if trimmed := strings.TrimSpace(value); trimmed != "" {
				return "del:" + name + ":" + trimmed
			}
		}
	}
	return ""
}
