// Package persistence handles the directories used by AOF and RDB files.
package persistence

import (
	"os"
	"path/filepath"
	"runtime"
)

// ParentDir keeps the directory spelling for the filesystem to resolve.
// filepath.Dir cleans away link/.. even when link leads to another volume.
// A bare name belongs in the working directory, not CreateTemp's default.
func ParentDir(path string) string {
	dir, _ := filepath.Split(path)
	if dir == "" {
		return "."
	}
	return dir
}

// SyncParent makes a preceding rename durable by syncing the directory
// that received the entry. Windows cannot sync directory handles this way.
func SyncParent(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	dir, err := os.Open(ParentDir(path))
	if err != nil {
		return err
	}
	syncErr := dir.Sync()
	closeErr := dir.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
