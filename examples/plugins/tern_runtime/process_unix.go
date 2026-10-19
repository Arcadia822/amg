//go:build unix

package main

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

// ownProcessGroup makes cmd the leader of a fresh process group and arranges
// that cancellation kills that whole group instead of only the direct child.
//
// A native invocation is not one process. On a remote target `ssh` runs the
// native CLI behind a ProxyCommand child of its own (for example
// `tailscale nc`), and that descendant inherits the stdout/stderr pipe this
// caller reads from. Signalling only the ssh process leaves the descendant
// alive and holding the pipe open, so the caller stays blocked on a target that
// has already stopped answering it — an unbounded wait that no SSH option such
// as ConnectTimeout covers, because the connection was established.
//
// The group holds exactly the processes started here for one ephemeral CLI
// invocation. Nothing outside it is ever signalled: the Tern daemon, its
// sessions and the Harness inside them live in their own session and process
// group, and stay untouched.
func ownProcessGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return os.ErrProcessDone
		}
		// A negative pid signals the process group led by the direct child.
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		switch {
		case err == nil:
			return nil
		case errors.Is(err, syscall.ESRCH):
			// The whole group is already gone, so the invocation finished on its
			// own. Reporting os.ErrProcessDone keeps its real exit status instead
			// of overwriting a completed command with a cancellation error.
			return os.ErrProcessDone
		default:
			// Never cancel more weakly than exec's own default.
			return cmd.Process.Kill()
		}
	}
}
