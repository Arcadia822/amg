//go:build !unix

package host

import (
	"os"
	"path/filepath"
)

// LockDataDir is a no-op on platforms without flock. The data dir is still
// created with private permissions; only the concurrent-writer guard is
// unavailable.
func LockDataDir(dataDir string) (func() error, error) {
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, err
	}
	// Keep the same layout as the unix guard so a data dir moved between
	// platforms has one agreed marker path.
	_ = filepath.Join(dataDir, "host.lock")
	return func() error { return nil }, nil
}
