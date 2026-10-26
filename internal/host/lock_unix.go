//go:build unix

package host

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// LockDataDir takes the local exclusive lock of one host data dir. A second
// host process pointed at the same directory is refused instead of sharing the
// plugin processes and journals inside it. The lock is a local writer guard,
// never a lease: it is released by process exit and is never stolen.
func LockDataDir(dataDir string) (func() error, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dataDir, "host.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("host data dir %s is already in use by another host process", dataDir)
	}
	return func() error { return f.Close() }, nil
}
