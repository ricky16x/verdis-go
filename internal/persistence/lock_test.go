//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd || windows

package persistence

import "testing"

func TestLockDataDirIsExclusive(t *testing.T) {
	dir := t.TempDir()
	first, err := LockDataDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if second, err := LockDataDir(dir); err == nil {
		second.Close()
		t.Fatal("second lock on the same directory succeeded")
	}
	_ = first.Close()
	again, err := LockDataDir(dir)
	if err != nil {
		t.Fatalf("lock not released on close: %v", err)
	}
	_ = again.Close()
}
