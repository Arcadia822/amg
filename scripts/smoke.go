// Command smoke is the AMG blackbox end-to-end verification program.
//
// It is run by `make smoke`:
//
//	go run ./scripts/smoke.go --gateway-bin ./bin/amg --repo .
//
// Everything it reports is observed from outside the gateway process: a real
// gateway binary started on a temporary data directory with a dynamic port,
// driven over HTTP, the CLI, stdio/remote MCP (official Go SDK), real external
// plugins installed from repository paths and a real OMP session launched by a
// persistent rule.
//
// It never invents success. A missing prerequisite is reported as an explicit
// failed check that names the prerequisite, and the process exits non-zero.
// It only removes temporary files and processes that it created itself.
package main

import (
	"os"

	"github.com/arcadia/amg/scripts/smokelib"
)

func main() {
	os.Exit(smokelib.Main(os.Args[1:]))
}
