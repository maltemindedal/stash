package server

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// Check before replay can repair a torn file or shutdown can replace the
// log with a snapshot. Loading and saving the same RDB is intentional.
func (s *Server) checkPersistencePaths() error {
	for _, snapshot := range []struct{ flag, path string }{
		{"--dump", s.cfg.DumpPath},
		{"--rdb", s.cfg.RDBPath},
	} {
		if snapshot.path == "" {
			continue
		}
		same, err := samePersistenceFile(s.cfg.AOFPath, snapshot.path)
		if err != nil {
			return fmt.Errorf("server: compare --aof and %s paths: %w", snapshot.flag, err)
		}
		if same {
			return fmt.Errorf("server: --aof %q and %s %q must name different files", s.cfg.AOFPath, snapshot.flag, snapshot.path)
		}
	}
	return nil
}

func samePersistenceFile(a, b string) (bool, error) {
	left, err := os.Stat(a)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	right, err := os.Stat(b)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	if left != nil && right != nil {
		return os.SameFile(left, right), nil
	}
	a, err = persistenceTarget(a)
	if err != nil {
		return false, err
	}
	b, err = persistenceTarget(b)
	if err != nil {
		return false, err
	}
	// Missing names have no file identity yet. Be conservative on systems
	// where case-insensitive volumes are common.
	if runtime.GOOS == "darwin" || runtime.GOOS == "windows" {
		return strings.EqualFold(a, b), nil
	}
	return a == b, nil
}

// Resolve the existing prefix and keep any missing suffix. An AOF can
// itself be a symbolic link to a file that startup has yet to create.
func persistenceTarget(path string) (string, error) {
	var suffix string
	for links := 0; links < 255; {
		info, err := os.Lstat(path)
		switch {
		case errors.Is(err, os.ErrNotExist):
			if filepath.Dir(path) == path {
				return "", err
			}
			suffix = filepath.Join(filepath.Base(path), suffix)
			path = filepath.Dir(path)
		case err != nil:
			return "", err
		case info.Mode()&os.ModeSymlink != 0:
			links++
			target, err := os.Readlink(path)
			if err != nil {
				return "", err
			}
			if !filepath.IsAbs(target) {
				target = filepath.Join(filepath.Dir(path), target)
			}
			path = target
		default:
			root, err := filepath.EvalSymlinks(path)
			if err != nil {
				return "", err
			}
			return filepath.Abs(filepath.Join(root, suffix))
		}
	}
	return "", fmt.Errorf("server: too many symbolic links resolving %q", path)
}
