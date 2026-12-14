//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd || windows)

package persistence

import "os"

// lockFile only creates the file: the standard library has no portable file
// lock for these platforms.
func lockFile(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
}
