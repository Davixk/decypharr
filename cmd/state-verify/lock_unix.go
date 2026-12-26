//go:build !windows

package main

import (
	"errors"
	"os"
	"syscall"
)

// lockHeld reports whether a process has a store open. The lock file proves nothing by
// itself, as a store leaves it behind. The file is opened for reading only.
func lockHeld(path string) (bool, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer func() { _ = file.Close() }()
	err = syscall.Flock(int(file.Fd()), syscall.LOCK_SH|syscall.LOCK_NB)
	if errors.Is(err, syscall.EWOULDBLOCK) {
		return true, nil
	}
	return false, err
}
