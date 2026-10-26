package version

import (
	"runtime/debug"
	"strings"
)

// Version can be set at build time via -ldflags "-X github.com/arcadia/amg/internal/version.Version=...".
var Version = ""

// Get returns the running version from Version, runtime build info (vcs.revision),
// or a development fallback. It never returns an empty string or a fake hardcoded version.
func Get() string {
	if v := strings.TrimSpace(Version); v != "" {
		return v
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		if info.Main.Version != "" && info.Main.Version != "(devel)" {
			return info.Main.Version
		}
		var rev, mod string
		for _, s := range info.Settings {
			switch s.Key {
			case "vcs.revision":
				rev = s.Value
			case "vcs.modified":
				if s.Value == "true" {
					mod = "-dirty"
				}
			}
		}
		if rev != "" {
			if len(rev) > 12 {
				rev = rev[:12]
			}
			return rev + mod
		}
	}
	return "dev"
}
