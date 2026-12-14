package persistence

import (
	"fmt"
	"os"
	"path/filepath"
)

// LockDataDir takes an exclusive lock on dir, so two running servers can't
// overwrite each other's AOF and RDB files. Hold the returned file open for as
// long as the directory is in use. The OS drops the lock when the process
// exits, even after a crash, so the leftover LOCK file never needs cleanup.
func LockDataDir(dir string) (*os.File, error) {
	f, err := lockFile(filepath.Join(dir, "LOCK"))
	if err != nil {
		return nil, fmt.Errorf("persistence: locking data dir %s (is another server using it?): %w", dir, err)
	}
	return f, nil
}
