package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/maltemindedal/stash/internal/config"
	"github.com/maltemindedal/stash/internal/storage"
)

func TestTheDefaultDumpMustBeSeparateFromTheAOF(t *testing.T) {
	cfg := config.Default()
	cfg.AOFPath = "./dump.rdb"
	srv := &Server{cfg: cfg}
	if err := srv.checkPersistencePaths(); err == nil {
		t.Fatal("accepted the default dump as the AOF")
	}
	srv.cfg.AOFPath = filepath.Join(t.TempDir(), "log")
	srv.cfg.RDBPath = cfg.DumpPath
	if err := srv.checkPersistencePaths(); err != nil {
		t.Fatalf("loading and saving the same snapshot: %v", err)
	}
}

func TestStartupRejectsOverlappingPersistencePathsBeforeOpeningTheLog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "log")
	link := filepath.Join(dir, "link")
	if err := os.Symlink("log", link); err != nil {
		t.Fatal(err)
	}
	parent := filepath.Join(dir, "alias")
	if err := os.Symlink(dir, parent); err != nil {
		t.Fatal(err)
	}
	// In the filesystem, .. follows the link into volume/nested first.
	// Cleaning the spelling of this path first would instead reach dir.
	volume := filepath.Join(dir, "volume")
	if err := os.MkdirAll(filepath.Join(volume, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	hop := filepath.Join(dir, "hop")
	if err := os.Symlink(filepath.Join("volume", "nested"), hop); err != nil {
		t.Fatal(err)
	}
	indirect := filepath.Join(dir, "indirect")
	if err := os.Symlink("hop/../indirect-log", indirect); err != nil {
		t.Fatal(err)
	}
	for _, tt := range []struct {
		name, aof, dump, rdb string
	}{
		{"relative component", dir + "/./log", path, ""},
		{"same path", path, path, ""},
		{"input snapshot", path, "", path},
		{"missing target", link, path, ""},
		{"parent after directory link", hop + "/../direct-log", filepath.Join(volume, "direct-log"), ""},
		{"relative link through another link", indirect, filepath.Join(volume, "indirect-log"), ""},
		{"linked directory", filepath.Join(parent, "log"), path, ""},
		{"missing directory", filepath.Join(parent, "new", "log"), filepath.Join(dir, "new", "log"), ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := config.Default()
			cfg.AOFPath, cfg.DumpPath, cfg.RDBPath = tt.aof, tt.dump, tt.rdb
			srv := newTestServer(t, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), storage.NewStore(), nil)
			err := srv.initializePersistence(context.Background())
			if err == nil {
				_ = srv.closeAOFWriter()
			}
			if err == nil || !strings.Contains(err.Error(), "--aof") {
				t.Fatalf("startup error = %v, want a persistence path conflict", err)
			}
			if _, err := os.Stat(tt.aof); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("startup touched %q: %v", tt.aof, err)
			}
		})
	}
}

func TestStartupRejectsAHardLinkToTheLogBeforeRepairingIt(t *testing.T) {
	dir := t.TempDir()
	cfg := config.Default()
	cfg.AOFPath = filepath.Join(dir, "log")
	cfg.DumpPath = filepath.Join(dir, "dump")
	const torn = "*2\r\n"
	if err := os.WriteFile(cfg.AOFPath, []byte(torn), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(cfg.AOFPath, cfg.DumpPath); err != nil {
		t.Fatal(err)
	}
	srv := newTestServer(t, cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), storage.NewStore(), nil)
	if err := srv.initializePersistence(context.Background()); err == nil {
		_ = srv.closeAOFWriter()
		t.Fatal("startup accepted a hard link to the log")
	}
	if got, err := os.ReadFile(cfg.AOFPath); err != nil || string(got) != torn {
		t.Fatalf("log = %q, %v, want untouched %q", got, err, torn)
	}
}
