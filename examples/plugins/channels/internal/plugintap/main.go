// Command plugintap runs one plugin command while copying its protocol stream to a
// log. It exists only for the channel acceptance tests: the gateway talks to a plugin
// over the child's stdout, so nothing in that process can prove afterwards that the
// stream stayed pure JSON-RPC. The gateway names a command, so the acceptance
// manifest names this program, which then passes stdin through untouched and copies
// every byte of stdout to a file before it reaches the gateway. Stderr is copied the
// same way, which is how a test proves a credential never appeared on either stream.
//
// The copy is byte-for-byte and write-ordered: the log is what the gateway saw, not a
// reconstruction.
package main

import (
	"fmt"
	"io"
	"os"
	"os/exec"
)

func main() {
	if len(os.Args) < 4 {
		fmt.Fprintln(os.Stderr, "usage: plugintap <stdout-log> <stderr-log> <command> [args...]")
		os.Exit(2)
	}
	stdoutLog, stderrLog, command, commandArgs := os.Args[1], os.Args[2], os.Args[3], os.Args[4:]

	out, err := os.OpenFile(stdoutLog, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		fmt.Fprintln(os.Stderr, "plugintap:", err)
		os.Exit(2)
	}
	defer func() { _ = out.Close() }()
	stderr, err := os.OpenFile(stderrLog, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		fmt.Fprintln(os.Stderr, "plugintap:", err)
		os.Exit(2)
	}
	defer func() { _ = stderr.Close() }()

	cmd := exec.Command(command, commandArgs...)
	cmd.Stdin = os.Stdin
	cmd.Stdout = io.MultiWriter(os.Stdout, out)
	cmd.Stderr = io.MultiWriter(os.Stderr, stderr)
	if err := cmd.Run(); err != nil {
		if exit, ok := err.(*exec.ExitError); ok {
			os.Exit(exit.ExitCode())
		}
		fmt.Fprintln(os.Stderr, "plugintap:", err)
		os.Exit(127)
	}
}
