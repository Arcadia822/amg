package main

import (
	"errors"
	"fmt"
	"os"
	"strings"
)

// runConfig dispatches `amg config <area> <action>`.
func runConfig(args []string) error {
	if len(args) < 2 {
		return errors.New("usage: amg config mcp show --host <harness>")
	}
	if args[0] != "mcp" {
		return fmt.Errorf("unknown config area %q; only 'mcp' is supported", args[0])
	}
	if args[1] != "show" {
		return fmt.Errorf("unknown config mcp action %q; only 'show' is supported", args[1])
	}
	code, err := runConfigMCPShow(args[2:])
	if err != nil || code != 0 {
		return exitError{code: code, err: err}
	}
	return nil
}

// resolveSessionEnv reads the harness-exported session id when the installed
// configuration asked for it. An unset variable is not an error here: the
// harness may export it only to the child it launches.
func resolveSessionEnv(name string) string {
	if strings.TrimSpace(name) == "" {
		return ""
	}
	return strings.TrimSpace(os.Getenv(name))
}
