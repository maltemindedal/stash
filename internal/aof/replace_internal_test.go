package aof

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/maltemindedal/stash/internal/protocol"
	"github.com/maltemindedal/stash/internal/storage"
)

// TestReplaceFileDirectorySync covers the durability step of an AOF rewrite
// swap: a rename is not on disk until the containing directory is fsynced, so
// replaceFile must call syncDir for the target and must not report success when
// that sync fails.
func TestReplaceFileDirectorySync(t *testing.T) {
	newTempAndTarget := func(t *testing.T) (string, string) {
		t.Helper()

		dir := t.TempDir()
		target := filepath.Join(dir, "appendonly.aof")
		temp := filepath.Join(dir, "appendonly.aof.tmp")
		if err := os.WriteFile(temp, []byte("payload"), 0o600); err != nil {
			t.Fatalf("write temp: %v", err)
		}
		return temp, target
	}

	t.Run("syncs the target directory", func(t *testing.T) {
		temp, target := newTempAndTarget(t)

		var syncedDir string
		original := syncDir
		syncDir = func(path string) error {
			syncedDir = path
			return original(path)
		}
		defer func() { syncDir = original }()

		if err := replaceFile(temp, target); err != nil {
			t.Fatalf("replaceFile() error = %v", err)
		}
		if syncedDir != target {
			t.Fatalf("syncDir path = %q, want %q", syncedDir, target)
		}
		if _, err := os.Stat(target); err != nil {
			t.Fatalf("target missing after replace: %v", err)
		}
	})

	t.Run("propagates a sync failure", func(t *testing.T) {
		temp, target := newTempAndTarget(t)

		sentinel := errors.New("sync failed")
		original := syncDir
		syncDir = func(string) error { return sentinel }
		defer func() { syncDir = original }()

		if err := replaceFile(temp, target); !errors.Is(err, sentinel) {
			t.Fatalf("replaceFile() error = %v, want wrapped %v", err, sentinel)
		}
	})
}

// TestReplaceFileNeverRemovesTheTarget pins that a failed rename leaves the
// existing append-only file in place. replaceFile used to answer an "already
// exists" failure by removing the target and renaming again, which loses the
// only copy of the log if the second rename fails too.
func TestReplaceFileNeverRemovesTheTarget(t *testing.T) {
	tests := []struct {
		name     string
		conflict error
	}{
		{name: "bare fs.ErrExist", conflict: fs.ErrExist},
		{name: "LinkError wrapping EEXIST", conflict: &os.LinkError{Op: "rename", Err: syscall.EEXIST}},
		{name: "other failure", conflict: errors.New("rename boom")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			target := filepath.Join(dir, "appendonly.aof")
			temp := filepath.Join(dir, "appendonly.aof.tmp")
			if err := os.WriteFile(temp, []byte("new"), 0o600); err != nil {
				t.Fatalf("write temp: %v", err)
			}
			if err := os.WriteFile(target, []byte("old"), 0o600); err != nil {
				t.Fatalf("write target: %v", err)
			}

			renameCalls := 0
			originalRename := renameFile
			renameFile = func(_, _ string) error {
				renameCalls++
				return tt.conflict
			}
			defer func() { renameFile = originalRename }()

			if err := replaceFile(temp, target); !errors.Is(err, tt.conflict) {
				t.Fatalf("replaceFile() error = %v, want it to wrap %v", err, tt.conflict)
			}
			if renameCalls != 1 {
				t.Fatalf("rename calls = %d, want 1", renameCalls)
			}
			got, err := os.ReadFile(target)
			if err != nil || string(got) != "old" {
				t.Fatalf("target = (%q, %v), want the untouched original", got, err)
			}
		})
	}
}

// TestRewriteSwapFailureKeepsBufferedWrites covers a rewrite whose file swap
// fails. Under everysec, commands appended while the rewrite runs sit in the
// writer's buffer until the next sync; the swap closed the old file without
// flushing it and then reopened the original with a fresh buffer, so those
// acknowledged commands were dropped, and the rewrite's own copy of them
// (rewriteBuffer) was discarded on failure.
func TestRewriteSwapFailureKeepsBufferedWrites(t *testing.T) {
	path := filepath.Join(t.TempDir(), "appendonly.aof")
	writer, err := OpenWriter(context.Background(), path, PolicyEverysec, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("OpenWriter() error = %v", err)
	}

	// The state the snapshot barrier leaves behind: a rewrite is active, so
	// appended commands are also copied into the rewrite buffer.
	writer.mu.Lock()
	writer.rewriteActive = true
	writer.mu.Unlock()

	payload := []byte("*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n")
	if _, err := writer.Append(payload); err != nil {
		t.Fatalf("Append() error = %v", err)
	}

	tempFile, err := os.CreateTemp(filepath.Dir(path), "appendonly.aof.rewrite-*")
	if err != nil {
		t.Fatalf("CreateTemp() error = %v", err)
	}
	sentinel := errors.New("rename failed")
	originalRename := renameFile
	renameFile = func(string, string) error { return sentinel }
	defer func() { renameFile = originalRename }()

	completed, err := writer.finalizeRewrite(tempFile, tempFile.Name())
	if completed || !errors.Is(err, sentinel) {
		t.Fatalf("finalizeRewrite() = (%v, %v), want (false, an error wrapping the rename failure)", completed, err)
	}

	if err := writer.Close(); err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile() error = %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("append-only file after the failed swap = %q, want the acknowledged command %q", got, payload)
	}
}

func TestRewritesRefuseToReplaceNonRegularFiles(t *testing.T) {
	link := filepath.Join(t.TempDir(), "device")
	if err := os.Symlink(os.DevNull, link); err != nil {
		t.Fatal(err)
	}
	w, err := OpenWriter(context.Background(), link, PolicyNo, nil)
	if err != nil {
		t.Fatal(err)
	}
	// A device may reject fsync. This writer has no worker or pending data.
	defer func() { _ = w.file.Close() }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Even a broken implementation must not try to replace a device.
	for _, start := range []func(context.Context, *storage.Store) error{w.BeginRewrite, w.RequestRewrite} {
		if err := start(ctx, storage.NewStore()); err == nil || err.Error() != "aof: cannot rewrite a non-regular file" {
			t.Fatalf("rewrite over a device returned %v", err)
		}
	}
}

// TestBeginRewriteConcurrentWithClose starts rewrites while the writer is being
// closed. BeginRewrite added to the writer's WaitGroup after releasing the lock
// that Close's Wait is ordered against, which the race detector reports as a
// WaitGroup Add racing with Wait, so this test is meaningful under -race.
func TestBeginRewriteConcurrentWithClose(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := storage.NewStore()

	for i := 0; i < 500; i++ {
		writer, err := OpenWriter(context.Background(), filepath.Join(t.TempDir(), "appendonly.aof"), PolicyNo, logger)
		if err != nil {
			t.Fatalf("OpenWriter() error = %v", err)
		}

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if err := writer.BeginRewrite(context.Background(), store); err != nil && !errors.Is(err, ErrClosed) && !errors.Is(err, ErrRewriteInProgress) {
				t.Errorf("BeginRewrite() error = %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			if err := writer.Close(); err != nil {
				t.Errorf("Close() error = %v", err)
			}
		}()
		wg.Wait()

		// After Close, a further rewrite must be refused.
		if err := writer.BeginRewrite(context.Background(), store); !errors.Is(err, ErrClosed) {
			t.Fatalf("BeginRewrite() after Close error = %v, want ErrClosed", err)
		}
	}
}

// TestLastWriteOKTracksFailuresAndRecovery covers INFO aof_last_write_status.
// Under everysec and no a failed write is acknowledged to the client anyway, so
// the writer must remember that its last write or fsync failed until one
// succeeds again.
func TestLastWriteOKTracksFailuresAndRecovery(t *testing.T) {
	payload := []byte("*1\r\n$4\r\nPING\r\n")

	for _, policy := range []Policy{PolicyNo, PolicyEverysec, PolicyAlways} {
		t.Run(policy.String(), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "appendonly.aof")
			writer, err := OpenWriter(context.Background(), path, policy, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				t.Fatalf("OpenWriter() error = %v", err)
			}
			defer func() { _ = writer.Close() }()

			if _, err := writer.Append(payload); err != nil {
				t.Fatalf("Append() error = %v", err)
			}
			if !writer.LastWriteOK() {
				t.Fatal("LastWriteOK() = false after a successful write")
			}

			// Break the file underneath the writer: every flush and fsync now fails.
			writer.mu.Lock()
			broken := writer.file
			writer.mu.Unlock()
			if err := broken.Close(); err != nil {
				t.Fatalf("closing the file underneath the writer: %v", err)
			}

			// everysec defers the failure to the next flush or fsync, so force one
			// there; the other policies fail inside the append itself.
			if _, err := writer.Append(payload); err != nil && policy == PolicyEverysec {
				t.Fatalf("everysec Append() error = %v, want the write buffered", err)
			}
			if policy == PolicyEverysec {
				if err := writer.Sync(); err == nil {
					t.Fatal("Sync() on a closed file error = nil")
				}
			}
			if writer.LastWriteOK() {
				t.Fatal("LastWriteOK() = true after a failed write or fsync")
			}

			// A working file again: the next successful write or fsync clears it.
			// Only the file is replaced, so the writer has to recover by itself
			// from the failure it saw.
			fresh, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			writer.mu.Lock()
			writer.file = fresh
			writer.mu.Unlock()
			t.Cleanup(func() { _ = fresh.Close() })

			if _, err := writer.Append(payload); err != nil {
				t.Fatalf("Append() after recovery error = %v", err)
			}
			if err := writer.Sync(); err != nil {
				t.Fatalf("Sync() after recovery error = %v", err)
			}
			if !writer.LastWriteOK() {
				t.Fatal("LastWriteOK() = false after the file worked again")
			}
		})
	}
}

func TestTornFirstCommandRepairSurvivesFailedReplacement(t *testing.T) {
	for _, step := range []string{"rename", "directory sync", "changed file"} {
		t.Run(step, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "log")
			const torn = "*2\r\n$4\r\nINCR\r\n"
			if err := os.WriteFile(path, []byte(torn), 0o600); err != nil {
				t.Fatal(err)
			}
			stats, err := LoadFile(context.Background(), path, func(context.Context, protocol.Value) error {
				return errors.New("unexpected complete command")
			})
			if err != nil || !stats.TornTail || stats.ValidBytes != 0 {
				t.Fatalf("load = %+v, %v", stats, err)
			}
			sentinel := errors.New("simulated failure")
			want := torn
			switch step {
			case "rename":
				original := renameFile
				renameFile = func(string, string) error { return sentinel }
				defer func() { renameFile = original }()
			case "directory sync":
				original := syncDir
				syncDir = func(string) error { return sentinel }
				defer func() { syncDir = original }()
				want = "*1\r\n$4\r\nPING\r\n"
			case "changed file":
				want += "$1\r\nk\r\n"
				if err := os.WriteFile(path, []byte(want), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if err := stats.RepairTail(path); err == nil || (step != "changed file" && !errors.Is(err, sentinel)) {
				t.Fatalf("repair error = %v", err)
			}
			if got, err := os.ReadFile(path); err != nil || string(got) != want {
				t.Fatalf("file = %q, %v, want %q", got, err, want)
			}
			if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
				t.Fatalf("leftover files = %v, %v", files, err)
			}
		})
	}
}

// TestSeedFileLeavesTheFileAsItWasWhenAStepBeforeTheRenameFails covers a seed
// that fails before its rename. The path must still be missing or empty, so the
// next start loads the RDB snapshot again, and the temp file must be gone.
func TestSeedFileLeavesTheFileAsItWasWhenAStepBeforeTheRenameFails(t *testing.T) {
	renameErr := errors.New("rename failed")

	tests := []struct {
		name     string
		existing bool
	}{
		{name: "the rename fails over a missing file"},
		{name: "the rename fails over an empty file", existing: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "appendonly.aof")
			if tt.existing {
				if err := os.WriteFile(path, nil, 0o600); err != nil {
					t.Fatalf("WriteFile() error = %v", err)
				}
			}
			original := renameFile
			renameFile = func(string, string) error { return renameErr }
			defer func() { renameFile = original }()

			_, err := SeedFile(path, stringImage(t, "k", "v"))
			if !errors.Is(err, renameErr) {
				t.Fatalf("SeedFile() error = %v, want the rename failure", err)
			}
			files, err := os.ReadDir(dir)
			if err != nil {
				t.Fatalf("ReadDir() error = %v", err)
			}
			switch {
			case !tt.existing && len(files) != 0:
				t.Fatalf("directory holds %v, want nothing: no file, as before", files)
			case tt.existing && (len(files) != 1 || files[0].Name() != "appendonly.aof"):
				t.Fatalf("directory holds %v, want only the empty appendonly.aof", files)
			}
			if tt.existing {
				if info, err := os.Stat(path); err != nil || info.Size() != 0 {
					t.Fatalf("Stat() = (%v, %v), want the empty file untouched", info, err)
				}
			}
		})
	}
}

// TestSeedFileReportsARenameWhoseDirectoryCouldNotBeSynced covers the one step
// after the rename. The path already names the complete file and must keep it,
// and the error must still reach the caller, which refuses to start rather than
// append to a file whose name may not survive a crash.
func TestSeedFileReportsARenameWhoseDirectoryCouldNotBeSynced(t *testing.T) {
	img := stringImage(t, "a", "1", "b", "2")
	var want bytes.Buffer
	if _, err := GenerateRewrite(img, &want); err != nil {
		t.Fatalf("GenerateRewrite() error = %v", err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "appendonly.aof")

	sentinel := errors.New("directory sync failed")
	original := syncDir
	syncDir = func(string) error { return sentinel }
	defer func() { syncDir = original }()

	_, err := SeedFile(path, img)
	var unsynced *unsyncedReplaceError
	if !errors.As(err, &unsynced) || !errors.Is(err, sentinel) {
		t.Fatalf("SeedFile() error = %v, want the directory sync failure", err)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want.Bytes()) {
		t.Fatalf("file after the failed directory sync = (%q, %v), want the complete seed %q", got, err, want.Bytes())
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
		t.Fatalf("directory = (%v, %v), want only appendonly.aof", files, err)
	}
}

func TestLastWriteOKOnNilWriter(t *testing.T) {
	var writer *Writer
	if !writer.LastWriteOK() {
		t.Fatal("(*Writer)(nil).LastWriteOK() = false, want true: no AOF is not a failing AOF")
	}
}

// TestARewriteRequestedWhileOneIsInFlightRunsAgainOnTheNewKeyspace replaces the
// keyspace, as a Replica's full resync does, after a running rewrite has copied
// the old one, and then requests a rewrite. The running rewrite would leave the
// old keyspace in the file, and BeginRewrite would refuse to start another, so
// RequestRewrite has one start when it ends: the file ends up holding the new
// keyspace alone. A request with no rewrite in flight starts one at once.
func TestARewriteRequestedWhileOneIsInFlightRunsAgainOnTheNewKeyspace(t *testing.T) {
	tests := []struct {
		name     string
		inFlight bool
	}{
		{name: "a rewrite has already copied the old keyspace", inFlight: true},
		{name: "no rewrite is in flight"},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "appendonly.aof")
			writer, err := OpenWriter(context.Background(), path, PolicyAlways, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				t.Fatalf("OpenWriter() error = %v", err)
			}
			defer func() {
				if err := writer.Close(); err != nil {
					t.Errorf("Close() error = %v", err)
				}
			}()

			store := storage.NewStore()
			if err := store.Set(nil, "old", []byte("1"), 0); err != nil {
				t.Fatalf("Set() error = %v", err)
			}
			if _, err := writer.Append([]byte("*3\r\n$3\r\nSET\r\n$3\r\nold\r\n$1\r\n1\r\n")); err != nil {
				t.Fatalf("Append() error = %v", err)
			}

			// The guard's release runs right after a rewrite's snapshot. The first
			// one waits there until the test lets it go.
			copied := make(chan struct{})
			proceed := make(chan struct{})
			var first sync.Once
			writer.SetRewriteGuard(func() (release func()) {
				return func() {
					first.Do(func() {
						close(copied)
						<-proceed
					})
				}
			})

			if tt.inFlight {
				if err := writer.BeginRewrite(context.Background(), store); err != nil {
					t.Fatalf("BeginRewrite() error = %v", err)
				}
				<-copied
			}

			replacement := storage.NewStore()
			if err := replacement.Set(nil, "fresh", []byte("2"), 0); err != nil {
				t.Fatalf("Set() error = %v", err)
			}
			if err := store.ReplaceWith(nil, replacement); err != nil {
				close(proceed)
				t.Fatal(err)
			}
			if err := writer.RequestRewrite(context.Background(), store); err != nil {
				t.Fatalf("RequestRewrite() error = %v", err)
			}
			close(proceed)

			want := "*3\r\n$3\r\nSET\r\n$5\r\nfresh\r\n$1\r\n2\r\n"
			deadline := time.Now().Add(10 * time.Second)
			for {
				got, err := os.ReadFile(path)
				if err != nil {
					t.Fatalf("ReadFile() error = %v", err)
				}
				if string(got) == want {
					return
				}
				if time.Now().After(deadline) {
					t.Fatalf("append-only file after the requested rewrite = %q, want the new keyspace alone, %q", got, want)
				}
				time.Sleep(5 * time.Millisecond)
			}
		})
	}
}

// stringImage returns the keyspace image of a store holding the given string
// keys and values.
func stringImage(t *testing.T, keysAndValues ...string) *storage.Image {
	t.Helper()

	store := storage.NewStore()
	for i := 0; i < len(keysAndValues); i += 2 {
		if err := store.Set(nil, keysAndValues[i], []byte(keysAndValues[i+1]), 0); err != nil {
			t.Fatalf("Set() error = %v", err)
		}
	}
	return store.Image(nil)
}
