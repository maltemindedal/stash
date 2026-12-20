package persistence

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSyncParentFollowsTheLinkBeforeGoingUp(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"nested", "logs"} {
		if err := os.MkdirAll(filepath.Join(dir, "volume", name), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	link := filepath.Join(dir, "link")
	if err := os.Symlink(filepath.Join("volume", "nested"), link); err != nil {
		t.Fatal(err)
	}
	// Only the target volume has a logs directory.
	if err := SyncParent(link + "/../logs/store"); err != nil {
		t.Fatal(err)
	}
}

func TestABareFileNameUsesTheWorkingDirectory(t *testing.T) {
	if dir := ParentDir("dump.rdb"); dir != "." {
		t.Fatalf("parent = %q, want current directory", dir)
	}
}
