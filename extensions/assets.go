// Package extensions embeds the shipped extension sources so a binary release
// can install OMP/Pi/Codex material without a repository checkout.
package extensions

import "embed"

// Assets is the embedded extension source tree. Paths are the same as the
// repository's extensions/ directory: omp/index.ts, pi/index.ts, shared/*.ts,
// and the Codex bridge `amg setup` installs.
//
// The per-run Codex hook scripts are deliberately not embedded: `amg setup`
// generates the managed hook it installs, while the shipped scripts under
// extensions/codex stay the single source the runtime provider deploys.
//
//go:embed omp/index.ts pi/index.ts shared/*.ts codex/amg_mcp_bridge.py
var Assets embed.FS
