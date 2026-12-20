package aof

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maltemindedal/stash/internal/persistence"
	"github.com/maltemindedal/stash/internal/storage"
)

var (
	renameFile = os.Rename
	removeFile = os.Remove
	syncDir    = persistence.SyncParent
)

const (
	// pendingFlushSize is how many bytes of commands Append collects under
	// everysec before it writes them to the file, so that between the
	// once-a-second fsyncs commands reach the OS a few kilobytes at a time.
	pendingFlushSize = 4096
	// maxIdlePendingCap limits each idle buffer the writer keeps for reuse
	// after flushing or withdrawing commands, or finishing a rewrite.
	maxIdlePendingCap = 1 << 20
)

// errEarlierSyncFailed is the error of Append under always from a failed fsync
// until a rewrite replaces the file.
var errEarlierSyncFailed = errors.New("an earlier fsync failed, so no later one shows the file whole; BGREWRITEAOF replaces it")

// appendFile is what the writer needs of its append-only file: an *os.File, or
// in tests a stand-in that fails.
type appendFile interface {
	Write(p []byte) (int, error)
	Sync() error
	Close() error
}

// Writer appends RESP payloads to an append-only file and can rewrite it in the background.
type Writer struct {
	path string
	// A special file can accept appends but must never be replaced by a
	// regular file, even when the configured path is a symbolic link.
	nonRegular bool
	policy     Policy
	logger     *slog.Logger

	mu sync.Mutex
	// file is nil after a rewrite swap could not reopen the file at path. The
	// next flush tries again.
	file appendFile
	// pending holds the commands Append has accepted that the file has not yet
	// taken in full, oldest first. They stay here until a write takes them, so a
	// failed write is retried by the next flush, ahead of later commands,
	// instead of being dropped.
	pending []byte
	// Publish lengths, not capacities. INFO must not wait on a file write
	// or a rewrite swap holding mu to see the backlog.
	pendingBytes atomic.Int64
	rewriteBytes atomic.Int64
	// ends holds where each payload in pending ends, ascending. A write that
	// fails part way still counts the payloads it wrote in full, so the next
	// attempt starts after them.
	ends []int
	// written is the size of the file up to the end of the last command written
	// to it in full. Writes count whole payloads only, so it is always a command
	// boundary.
	written int64
	// synced is written as of the last successful fsync.
	synced int64
	// tornTail is set when the file may hold bytes after written: part of a
	// command a failed write left there, or a reopened file whose size is not
	// written. The loader accepts an unfinished command only at the end of the
	// file, so the next flush cuts the file back to written before it writes
	// anything.
	tornTail bool
	// identity names the file that written counts, even when a rewrite
	// has closed it and reopening the path has to wait for a later flush.
	identity os.FileInfo
	// syncFailed is set by a failed fsync, or by a failed close of the old file
	// during a rewrite swap whose rename then fails, and cleared only when a
	// rewrite replaces the file. After such a failure the kernel may have dropped
	// data it could not write, and a later fsync can succeed without it, so no
	// later success proves the file whole. Append under always refuses payloads
	// while it is set.
	syncFailed bool
	// dirUnsynced is set when a rewrite was renamed into place but its directory
	// could not be synced. The next sync retries it before it reports success.
	dirUnsynced   bool
	rewriteBuffer bytes.Buffer
	rewriteActive bool
	// One worker owns all passes until it checks for a queued resync
	// under mu. Only the interval from snapshot to swap buffers writes.
	rewriteRunning bool
	rewriteAgain   *storage.Store
	closed         bool
	closeErr       error
	closeOnce      sync.Once
	closeCh        chan struct{}
	wg             sync.WaitGroup

	// closing is set, under mu, before Close waits for background work. Adds to wg
	// happen under mu and only while closing is false, so they cannot race with
	// that Wait.
	closing bool

	// writeFailed is true from a failed write until the next one that succeeds,
	// and from a failed fsync until a rewrite replaces the file. Under everysec
	// and no the server acknowledges a command before it is on disk, so this is
	// how an operator finds out the log has stopped growing; see LastWriteOK.
	writeFailed atomic.Bool

	// resyncPending stays set across failed rewrites and successful appends
	// to the old history. INFO reads it without waiting for disk I/O.
	resyncPending atomic.Bool

	// An append withheld under always leaves a mutation only in memory.
	// Publish the block before releasing the write stripes. A rewrite that
	// already took its image will miss the mutation too.
	repairPending      atomic.Bool
	rewriteMissedWrite bool

	// rewriteGuard, when set, is held across the snapshot a rewrite takes. See
	// SetRewriteGuard.
	rewriteGuard func() (release func())
}

// OpenWriter opens or creates an append-only file writer for the supplied path.
func OpenWriter(ctx context.Context, path string, policy Policy, logger *slog.Logger) (*Writer, error) {
	if path == "" {
		return nil, errors.New("aof: empty file path")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	dir := persistence.ParentDir(path)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("aof: create directory %q: %w", dir, err)
	}

	file, info, err := openAppendOnlyFile(path, os.O_CREATE)
	if err != nil {
		return nil, fmt.Errorf("aof: open %q: %w", path, err)
	}

	// Open followed any links, including one whose target it just
	// created. A rewrite must put its temp file and its rename on the
	// same volume, leaving the configured link in place.
	regular := info.Mode().IsRegular()
	if regular {
		target, err := filepath.EvalSymlinks(path)
		if err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("aof: resolve %q: %w", path, err)
		}
		path = target
		// A file fsync alone does not persist its directory entry. Retry on
		// every open, since an earlier attempt may have left the file behind.
		if err := syncDir(path); err != nil {
			_ = file.Close()
			return nil, fmt.Errorf("aof: sync directory on opening %q: %w", path, err)
		}
	}
	writer := &Writer{
		path:       path,
		nonRegular: !regular,
		policy:     policy,
		logger:     logger,
		file:       file,
		identity:   info,
		written:    info.Size(),
		synced:     info.Size(),
		closeCh:    make(chan struct{}),
	}
	if policy == PolicyEverysec {
		writer.wg.Add(1)
		go writer.runEverysec(ctx)
	}

	return writer, nil
}

// Policy returns the configured appendfsync policy.
func (w *Writer) Policy() Policy {
	if w == nil {
		return PolicyEverysec
	}

	return w.policy
}

// SetRewriteGuard registers a function a rewrite calls before it snapshots the
// store, and whose result it calls when the snapshot is done. The snapshot and
// the switch to buffering new commands are atomic with respect to the store, but
// a command that had updated the store and not yet appended its frame would then
// be in the snapshot and in the rewrite buffer both, and replay twice. The owner
// of the append path passes a guard that waits for such commands to finish.
func (w *Writer) SetRewriteGuard(guard func() (release func())) {
	if w == nil {
		return
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	w.rewriteGuard = guard
}

func (w *Writer) acquireRewriteGuard() func() {
	w.mu.Lock()
	guard := w.rewriteGuard
	w.mu.Unlock()
	if guard == nil {
		return func() {}
	}
	return guard()
}

// LastWriteOK reports whether the file holds every command appended so far, as
// far as the writer can tell (INFO aof_last_write_status). It is false from a
// failed write until a later write succeeds, and from a failed fsync until a
// rewrite replaces the file. Under everysec and no, Append acknowledges a
// command before it is on disk, so a failure is otherwise visible only in the
// log.
func (w *Writer) LastWriteOK() bool {
	return w == nil || !w.writeFailed.Load()
}

// ResyncPending reports whether a full resync still needs to replace the
// old log. The last append can succeed while the log has the wrong base.
func (w *Writer) ResyncPending() bool {
	return w != nil && w.resyncPending.Load()
}

// BufferLengths returns bytes awaiting a complete file write and bytes
// retained for a rewrite, sampled independently. A frame can be in both.
func (w *Writer) BufferLengths() (pending, rewrite int64) {
	if w == nil {
		return 0, 0
	}
	return w.pendingBytes.Load(), w.rewriteBytes.Load()
}

// RepairPending reports whether client writes must wait for a rewrite
// that captures a mutation withheld under always.
func (w *Writer) RepairPending() bool {
	return w != nil && w.repairPending.Load()
}

// Append writes a payload under the file's fsync policy. Under always it
// fsyncs the payload before returning, or returns an error with withhold set
// and leaves the payload out of the file: it is not retried, and any part of it
// already written is cut back. The caller then neither acknowledges nor
// propagates the command, so the file and the replicas agree. After a failed
// fsync, Append under always refuses every payload until a rewrite replaces the
// file; see LastWriteOK. Under everysec and no, withhold is false: a payload
// whose write fails is kept, and the next append, everysec fsync, Sync or Close
// writes it ahead of anything appended after it. Append keeps no reference to
// payload after it returns.
func (w *Writer) Append(payload []byte) (withhold bool, err error) {
	always := w != nil && w.policy == PolicyAlways
	if err := w.append(payload, always); err != nil {
		return always, err
	}
	return false, nil
}

// Close flushes, fsyncs, and closes the underlying AOF file. All callers
// see the same result, including a previous fsync failure that only a
// rewrite could have cleared.
func (w *Writer) Close() error {
	if w == nil {
		return nil
	}

	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.closing = true
		w.mu.Unlock()
		close(w.closeCh)
	})
	w.wg.Wait()

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return w.closeErr
	}
	w.closed = true

	if w.syncFailed {
		w.closeErr = fmt.Errorf("aof: close %q: %w", w.path, errEarlierSyncFailed)
	}
	if w.ResyncPending() {
		w.closeErr = errors.Join(w.closeErr, fmt.Errorf("aof: close %q: full resync did not replace the previous keyspace on disk", w.path))
	}
	if err := w.syncLocked(); err != nil {
		w.closeErr = errors.Join(w.closeErr, err)
	}
	if w.file != nil {
		if err := w.file.Close(); err != nil {
			w.closeErr = errors.Join(w.closeErr, fmt.Errorf("aof: close %q: %w", w.path, err))
		}
	}
	return w.closeErr
}

// BeginRewrite starts a background rewrite of the current AOF file. It
// reports ErrRewriteInProgress when one is already pending or running.
func (w *Writer) BeginRewrite(ctx context.Context, store *storage.Store) error {
	return w.startRewrite(ctx, store, false)
}

// RequestRewrite follows a replica's full resync. The old file describes
// a different keyspace, so Close waits for the latest request even after
// cancellation. A rewrite in progress may already have copied the old keys.
func (w *Writer) RequestRewrite(ctx context.Context, store *storage.Store) error {
	return w.startRewrite(ctx, store, true)
}

func (w *Writer) startRewrite(ctx context.Context, store *storage.Store, required bool) error {
	if w == nil {
		return ErrClosed
	}
	if store == nil {
		return errors.New("aof: store unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	w.mu.Lock()
	if w.closing || w.closed {
		w.mu.Unlock()
		return ErrClosed
	}
	if required {
		w.resyncPending.Store(true)
	}
	if w.nonRegular {
		w.mu.Unlock()
		return errors.New("aof: cannot rewrite a non-regular file")
	}
	if w.rewriteRunning {
		if required {
			w.rewriteAgain = store
			w.mu.Unlock()
			return nil
		}
		w.mu.Unlock()
		return ErrRewriteInProgress
	}
	w.rewriteRunning = true
	w.wg.Add(1)
	w.mu.Unlock()

	go w.runRewrites(ctx, store, required)
	return nil
}

// runRewrites runs one rewrite, and then another for as long as RequestRewrite
// asked for one while the last was in flight.
func (w *Writer) runRewrites(ctx context.Context, store *storage.Store, required bool) {
	defer w.wg.Done()

	for store != nil {
		w.runRewrite(ctx, store, required)

		w.mu.Lock()
		store = w.rewriteAgain
		w.rewriteAgain = nil
		w.rewriteRunning = store != nil
		w.mu.Unlock()
		required = true
	}
}

func (w *Writer) append(payload []byte, syncNow bool) (err error) {
	if w == nil || len(payload) == 0 {
		return nil
	}

	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if syncNow {
		defer func() {
			if err != nil {
				w.repairPending.Store(true)
				w.rewriteMissedWrite = w.rewriteActive
			}
		}()
	}
	if syncNow && w.syncFailed {
		// A command taken back after the failed fsync may still be in the file
		// if cutting it failed; nothing else retries the cut while every
		// Append under always is refused.
		w.cutTornTailLocked()
		return fmt.Errorf("aof: append to %q: %w", w.path, errEarlierSyncFailed)
	}
	// Append keeps the command whether or not the file takes it now: in pending
	// until a write of it succeeds, and in the rewrite buffer for a rewrite that
	// has taken its snapshot. Under always it is taken back from both if it
	// fails.
	rewriteLen := w.rewriteBuffer.Len()
	w.pending = append(w.pending, payload...)
	w.pendingBytes.Store(int64(len(w.pending)))
	w.ends = append(w.ends, len(w.pending))
	if w.rewriteActive {
		if _, err := w.rewriteBuffer.Write(payload); err != nil {
			return fmt.Errorf("aof: buffer rewrite payload for %q: %w", w.path, err)
		}
		w.rewriteBytes.Store(int64(w.rewriteBuffer.Len()))
	}
	switch {
	case syncNow:
		if err := w.syncLocked(); err != nil {
			w.withdrawLocked(len(payload), rewriteLen)
			return err
		}
		return nil
	case w.policy == PolicyNo:
		// Handing the bytes to the OS is the whole durability step for this policy.
		if err := w.flushLocked(); err != nil {
			return err
		}
		return w.settleLocked()
	case len(w.pending) >= pendingFlushSize:
		return w.flushLocked()
	}

	return nil
}

// withdrawLocked takes back the payload of size bytes that Append under always
// added last, after it could not be written and synced, and cuts back any part
// of it already in the file. Nothing was appended after it, so it is the tail
// of pending if pending holds anything, and otherwise the last bytes written.
func (w *Writer) withdrawLocked(size int, rewriteLen int) {
	if len(w.pending) > 0 {
		w.pending = w.pending[:len(w.pending)-size]
		w.pendingBytes.Store(int64(len(w.pending)))
		w.ends = w.ends[:len(w.ends)-1]
		if len(w.pending) == 0 {
			w.resetPendingLocked()
		}
	} else {
		w.written -= int64(size)
		w.synced = min(w.synced, w.written)
		w.tornTail = true
	}
	w.rewriteBuffer.Truncate(rewriteLen)
	w.rewriteBytes.Store(int64(rewriteLen))
	// If the cut fails here, the next Append under always or flush tries again
	// first.
	w.cutTornTailLocked()
}

// cutTornTailLocked cuts the file back to written if it may hold bytes after
// it. A failure leaves tornTail set for the next attempt.
func (w *Writer) cutTornTailLocked() {
	if w.tornTail && w.file != nil && cutFile(w.path, w.written) == nil {
		w.tornTail = false
	}
}

func (w *Writer) runEverysec(ctx context.Context) {
	defer w.wg.Done()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-w.closeCh:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.Sync(); err != nil && !errors.Is(err, ErrClosed) {
				w.logWarn("failed to sync append-only file", "path", w.path, "error", err)
			}
		}
	}
}

// Sync writes every payload appended so far to the file and fsyncs it, under
// every policy: the server calls it for the evictions it appends at startup,
// which must be durable before it accepts a client.
func (w *Writer) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}

	return w.syncLocked()
}

func (w *Writer) syncLocked() error {
	if err := w.flushLocked(); err != nil {
		// Commands an earlier write, or this one, got into the file in full
		// still need their fsync, or they would wait for it for as long as the
		// failure lasts.
		if w.file != nil && w.written > w.synced {
			if syncErr := w.file.Sync(); syncErr != nil {
				w.syncFailed = true
				return errors.Join(err, fmt.Errorf("aof: sync %q: %w", w.path, syncErr))
			}
			w.synced = w.written
		}
		return err
	}
	if err := w.file.Sync(); err != nil {
		w.syncFailed = true
		w.writeFailed.Store(true)
		return fmt.Errorf("aof: sync %q: %w", w.path, err)
	}
	w.synced = w.written

	return w.settleLocked()
}

// settleLocked runs once a flush, and the fsync the policy asks for, have
// succeeded. It retries the directory sync a rewrite swap could not finish, and
// then clears the failed status unless an fsync has failed since the file was
// last replaced.
func (w *Writer) settleLocked() error {
	if w.dirUnsynced {
		if err := syncDir(w.path); err != nil {
			w.writeFailed.Store(true)
			return fmt.Errorf("aof: sync the directory of %q after a rewrite: %w", w.path, err)
		}
		w.dirUnsynced = false
	}
	w.writeFailed.Store(w.syncFailed)

	return nil
}

// flushLocked writes every pending command to the file, reopening it first if a
// rewrite swap could not. If the file may hold part of a command after the last
// complete one, it first cuts the file back to that command, and fails without
// writing if it cannot: appending after the torn command would leave it in the
// middle of the file, which the loader refuses.
func (w *Writer) flushLocked() error {
	if w.file == nil {
		if err := w.reopenLocked(); err != nil {
			return err
		}
	}
	if w.tornTail {
		if err := cutFile(w.path, w.written); err != nil {
			w.writeFailed.Store(true)
			return fmt.Errorf("aof: cut %q back to its last complete command at byte %d: %w", w.path, w.written, err)
		}
		w.tornTail = false
	}
	if len(w.pending) == 0 {
		return nil
	}
	n, err := w.file.Write(w.pending)
	if err != nil {
		// Write reports every byte it wrote. The payloads it wrote in full stay
		// written; only a part of the next one is cut back, so a backlog larger
		// than one write can take still gets through over several.
		done := w.dropWrittenLocked(n)
		w.tornTail = n > done
		w.writeFailed.Store(true)
		return fmt.Errorf("aof: write %q: %w", w.path, err)
	}
	w.written += int64(n)
	w.resetPendingLocked()
	return nil
}

func (w *Writer) resetPendingLocked() {
	w.pendingBytes.Store(0)
	if cap(w.pending) > maxIdlePendingCap {
		w.pending, w.ends = nil, nil
	} else {
		w.pending, w.ends = w.pending[:0], w.ends[:0]
	}
}

// dropWrittenLocked counts as written the payloads at the front of pending that
// end within its first n bytes, removes them from pending, and returns their
// size.
func (w *Writer) dropWrittenLocked(n int) int {
	whole := sort.SearchInts(w.ends, n+1)
	if whole == 0 {
		return 0
	}
	done := w.ends[whole-1]
	w.written += int64(done)
	w.pending = w.pending[:copy(w.pending, w.pending[done:])]
	w.pendingBytes.Store(int64(len(w.pending)))
	w.ends = w.ends[:copy(w.ends, w.ends[whole:])]
	for i := range w.ends {
		w.ends[i] -= done
	}

	return done
}

func (w *Writer) runRewrite(ctx context.Context, store *storage.Store, required bool) {
	// Optional compaction can stop at shutdown. A replica's new keyspace
	// has no other record on disk, even when the last append succeeded.
	cancelled := func() bool {
		if required {
			return false
		}
		select {
		case <-w.closeCh:
			return true
		default:
			return ctx.Err() != nil
		}
	}
	if cancelled() {
		return
	}

	startedAt := time.Now()
	dir := persistence.ParentDir(w.path)
	tempFile, err := os.CreateTemp(dir, filepath.Base(w.path)+".rewrite-*")
	if err != nil {
		w.logError("failed to create rewrite temp file", "path", w.path, "error", err)
		return
	}
	tempPath := tempFile.Name()
	cleanupTemp := true
	defer func() {
		if cleanupTemp {
			if removeErr := removeFile(tempPath); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
				w.logWarn("failed to remove rewrite temp file", "path", tempPath, "error", removeErr)
			}
		}
	}()

	releaseGuard := w.acquireRewriteGuard()
	image := store.Image(func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		w.rewriteActive = true
		w.rewriteBuffer.Reset()
	})
	releaseGuard()
	if cancelled() {
		w.clearRewriteState()
		_ = tempFile.Close()
		return
	}

	rewriteStats, err := GenerateRewrite(image, tempFile)
	if err != nil {
		w.clearRewriteState()
		_ = tempFile.Close()
		w.logError("failed to generate rewritten append-only file", "path", w.path, "error", err)
		return
	}

	completed, err := w.finalizeRewrite(tempFile, tempPath)
	if err != nil {
		w.logError("failed to finalize append-only file rewrite", "path", w.path, "error", err)
		return
	}
	if !completed {
		return
	}

	cleanupTemp = false

	w.logInfo(
		"completed append-only file rewrite",
		"path", w.path,
		"snapshot_keys", image.Stats().ExportedKeys,
		"rewrite_keys", rewriteStats.Keys,
		"rewrite_commands", rewriteStats.Commands,
		"duration", time.Since(startedAt),
	)
}

func (w *Writer) clearRewriteState() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.clearRewriteStateLocked()
}

func (w *Writer) clearRewriteStateLocked() {
	w.rewriteActive = false
	w.rewriteMissedWrite = false
	w.rewriteBytes.Store(0)
	if w.rewriteBuffer.Cap() > maxIdlePendingCap {
		w.rewriteBuffer = bytes.Buffer{}
	} else {
		w.rewriteBuffer.Reset()
	}
}

func (w *Writer) finalizeRewrite(tempFile *os.File, tempPath string) (bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	defer w.clearRewriteStateLocked()

	if w.closed {
		_ = tempFile.Close()
		return false, nil
	}
	if err := w.appendBufferedRewriteLocked(tempFile); err != nil {
		_ = tempFile.Close()
		return false, fmt.Errorf("write buffered rewrite payload to %q: %w", tempPath, err)
	}
	if err := tempFile.Sync(); err != nil {
		_ = tempFile.Close()
		return false, fmt.Errorf("sync rewritten append-only file %q: %w", tempPath, err)
	}
	rewritten, err := tempFile.Stat()
	if err != nil {
		_ = tempFile.Close()
		return false, fmt.Errorf("stat rewritten append-only file %q: %w", tempPath, err)
	}
	if err := tempFile.Close(); err != nil {
		return false, fmt.Errorf("close rewritten append-only temp file %q: %w", tempPath, err)
	}
	if err := w.swapRewriteFileLocked(tempPath, rewritten); err != nil {
		return false, err
	}

	return true, nil
}

func (w *Writer) appendBufferedRewriteLocked(tempFile *os.File) error {
	_, err := tempFile.Write(w.rewriteBuffer.Bytes())
	return err
}

func (w *Writer) swapRewriteFileLocked(tempPath string, rewritten os.FileInfo) error {
	// The rewrite already holds every command still pending for the old file:
	// those appended before its snapshot are in the snapshot, and those appended
	// since are in the rewrite buffer, written to tempPath. So the old file is
	// not flushed first, and its failing cannot stop the swap. If the rename
	// fails, the old file is reopened and the next flush writes the pending
	// commands to it.
	var closeErr error
	if w.file != nil {
		closeErr = w.file.Close()
		w.file = nil
	}
	if closeErr != nil {
		w.logWarn("failed to close append-only file before rewrite swap", "path", w.path, "error", closeErr)
	}
	replaceErr := replaceFile(tempPath, w.path)
	// replaceFile renames before it syncs the directory, so unless the rename
	// itself failed, w.path now names the rewritten file.
	var unsynced *unsyncedReplaceError
	replaced := replaceErr == nil || errors.As(replaceErr, &unsynced)
	if replaced {
		// The rewrite was written and fsynced in full. Writing the pending
		// commands to it would repeat them.
		w.pending, w.ends = nil, nil
		w.pendingBytes.Store(0)
		w.tornTail = false
		w.identity = rewritten
		w.written, w.synced = rewritten.Size(), rewritten.Size()
		w.syncFailed = false
		w.repairPending.Store(w.rewriteMissedWrite)
		w.dirUnsynced = replaceErr != nil
	} else if closeErr != nil {
		// A failed close reports a write the kernel could not finish, as a failed
		// fsync does: the old file may hold less than written says. Reopening
		// compares its size before anything is appended.
		w.syncFailed = true
	}

	// A failed reopen marks the write failed, and the next flush tries again.
	reopenErr := w.reopenLocked()
	if reopenErr == nil {
		if replaced {
			w.writeFailed.Store(w.dirUnsynced)
		} else if w.syncFailed {
			w.writeFailed.Store(true)
		}
	}
	// A queued resync may have arrived after this pass took its image.
	// Directory sync and reopen failures have their own write status.
	if replaced && w.rewriteAgain == nil {
		w.resyncPending.Store(false)
	}
	switch {
	case replaceErr != nil && reopenErr != nil:
		return fmt.Errorf("replace append-only file with rewrite: %w; %w", replaceErr, reopenErr)
	case replaceErr != nil:
		return fmt.Errorf("replace append-only file with rewrite: %w", replaceErr)
	case reopenErr != nil:
		return fmt.Errorf("reopen append-only file after rewrite: %w", reopenErr)
	}

	return nil
}

// reopenLocked must find the file the swap left in place. Never create an
// empty log on retry or apply the old byte count to an unrelated file.
func (w *Writer) reopenLocked() error {
	file, info, err := openAppendOnlyFile(w.path, 0)
	if err != nil {
		w.writeFailed.Store(true)
		return fmt.Errorf("aof: reopen %q: %w", w.path, err)
	}
	if !os.SameFile(w.identity, info) {
		_ = file.Close()
		w.writeFailed.Store(true)
		return fmt.Errorf("aof: reopen %q: file identity changed", w.path)
	}
	w.file = file
	if info.Size() != w.written {
		w.tornTail = true
	}

	return nil
}

// cutFile cuts the file at path back to size bytes; tests replace it.
var cutFile = cutAppendOnlyFile

// cutAppendOnlyFile cuts the append-only file at path back to size bytes, the
// end of its last complete command, and syncs it, so a command Append under
// always took back does not return after a crash. It opens a handle of its own, as
// TruncateTail does: Go opens an O_APPEND file on Windows without the
// write-data access truncating needs. It never extends the file. A file shorter
// than size has lost commands the writer counted as written, and padding it
// would put zeros where they were.
func cutAppendOnlyFile(path string, size int64) (err error) {
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()

	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() < size {
		return fmt.Errorf("the file is %d bytes, shorter than the %d its complete commands took", info.Size(), size)
	}
	if err := file.Truncate(size); err != nil {
		return err
	}
	return file.Sync()
}

// Only startup passes os.O_CREATE. A rewrite must reopen an existing file.
func openAppendOnlyFile(path string, flags int) (*os.File, os.FileInfo, error) {
	file, err := os.OpenFile(path, flags|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, nil, err
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, err
	}

	return file, info, nil
}

func (w *Writer) logInfo(msg string, args ...any) {
	if w != nil && w.logger != nil {
		w.logger.Info(msg, args...)
	}
}

func (w *Writer) logWarn(msg string, args ...any) {
	if w != nil && w.logger != nil {
		w.logger.Warn(msg, args...)
	}
}

func (w *Writer) logError(msg string, args ...any) {
	if w != nil && w.logger != nil {
		w.logger.Error(msg, args...)
	}
}

// replaceFile moves tempPath over targetPath with a single rename. os.Rename
// replaces an existing file atomically on every supported platform, so there is
// no remove-then-rename fallback: it opened a window in which a failed second
// rename left no append-only file at all.
func replaceFile(tempPath string, targetPath string) error {
	if err := renameFile(tempPath, targetPath); err != nil {
		return fmt.Errorf("aof: replace %q: %w", targetPath, err)
	}

	// Persist the rename itself: the new directory entry is not crash-durable
	// until the containing directory is fsynced.
	if err := syncDir(targetPath); err != nil {
		return &unsyncedReplaceError{path: targetPath, err: err}
	}

	return nil
}

// unsyncedReplaceError is replaceFile's error when the rename succeeded and only
// the directory sync after it failed: targetPath already names the new file,
// though the rename may not survive a crash.
type unsyncedReplaceError struct {
	path string
	err  error
}

func (e *unsyncedReplaceError) Error() string {
	return fmt.Sprintf("aof: sync directory after replacing %q: %v", e.path, e.err)
}

func (e *unsyncedReplaceError) Unwrap() error { return e.err }
