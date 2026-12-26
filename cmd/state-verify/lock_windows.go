package main

import (
	"errors"
	"os"
)

func lockHeld(path string) (bool, error) {
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, errors.New("not supported on Windows")
}
