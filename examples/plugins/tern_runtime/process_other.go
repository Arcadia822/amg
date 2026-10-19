//go:build !unix

package main

import "os/exec"

// ownProcessGroup has nothing to own where the platform has no process groups:
// this provider targets macOS and Linux only (see README), and the unix
// implementation is the one that ships. Cancellation still terminates the
// direct child through exec's own default Cancel, and the pipe bound set by
// newOwnedCommand still applies, so a stalled command cannot wait forever.
func ownProcessGroup(cmd *exec.Cmd) {}
