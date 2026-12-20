package aof

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/maltemindedal/stash/internal/protocol"
	"github.com/maltemindedal/stash/internal/storage"
)

// LoadFile replays RESP-encoded commands from an append-only file.
func LoadFile(ctx context.Context, path string, replay func(context.Context, protocol.Value) error) (stats LoadStats, err error) {
	if replay == nil {
		return LoadStats{}, errors.New("aof: nil replay function")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	file, err := os.Open(path)
	if err != nil {
		return LoadStats{}, fmt.Errorf("aof: read %q: %w", path, err)
	}
	defer func() {
		closeErr := file.Close()
		if closeErr != nil && err == nil {
			err = fmt.Errorf("aof: close %q: %w", path, closeErr)
		}
	}()

	counter := &countingReader{reader: file}
	reader := bufio.NewReader(counter)
	parser := protocol.NewParser(reader)
	for {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return stats, fmt.Errorf("aof: load %q canceled: %w", path, ctxErr)
		}

		value, parseErr := parser.Parse()
		if parseErr != nil {
			if errors.Is(parseErr, io.EOF) || errors.Is(parseErr, io.ErrUnexpectedEOF) {
				// The parser ran into the end of the file. If it had consumed
				// anything after the last complete command, that is one unfinished
				// command, and it runs to the end of the file.
				if counter.n > stats.ValidBytes {
					info, err := file.Stat()
					if err != nil {
						return stats, fmt.Errorf("aof: inspect torn file %q: %w", path, err)
					}
					if info.Size() != counter.n {
						return stats, fmt.Errorf("aof: size of %q changed during replay", path)
					}
					stats.tornFile = info
					stats.TornTail = true
					stats.TruncatedTail = true
				}
				return stats, nil
			}

			// Anything else is damage with the rest of the file behind it, not a
			// torn write. Skipping it would silently drop every later command, so
			// stop and say where it starts.
			return stats, &CorruptError{Path: path, Offset: stats.ValidBytes, Commands: stats.ReplayedCommands, Err: parseErr}
		}
		stats.ValidBytes = counter.n - int64(reader.Buffered())
		if replayErr := replay(ctx, value); replayErr != nil {
			return stats, fmt.Errorf("aof: replay command %d from %q: %w", stats.ReplayedCommands+1, path, replayErr)
		}
		stats.ReplayedCommands++
	}
}

// countingReader counts the bytes read through it, so the loader can tell where
// in the file the last complete command ends.
type countingReader struct {
	reader io.Reader
	n      int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.reader.Read(p)
	c.n += int64(n)
	return n, err
}

// RepairTail discards the unfinished command LoadFile found. Startup owns
// the file exclusively until the writer opens. If no complete command is
// left, truncating first would make the next start import an old RDB. Swap
// in the same no-op as an empty rewrite without ever publishing zero bytes.
func (stats LoadStats) RepairTail(path string) error {
	if !stats.TornTail {
		return nil
	}
	target, err := filepath.EvalSymlinks(path)
	if err != nil {
		return fmt.Errorf("aof: resolve torn file %q: %w", path, err)
	}
	info, err := os.Stat(target)
	if err != nil {
		return fmt.Errorf("aof: inspect torn file %q: %w", path, err)
	}
	if stats.tornFile == nil || !info.Mode().IsRegular() || !os.SameFile(info, stats.tornFile) || info.Size() != stats.tornFile.Size() {
		return fmt.Errorf("aof: refusing to repair %q: expected the regular file loaded at startup with the same size", path)
	}
	if stats.ValidBytes > 0 {
		return TruncateTail(target, stats.ValidBytes)
	}
	_, err = installImage(target, &storage.Image{})
	return err
}

// TruncateTail cuts the append-only file to size bytes and syncs it.
func TruncateTail(path string, size int64) (err error) {
	file, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("aof: open %q to truncate: %w", path, err)
	}
	defer func() {
		if closeErr := file.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("aof: close %q after truncate: %w", path, closeErr)
		}
	}()

	if err := file.Truncate(size); err != nil {
		return fmt.Errorf("aof: truncate %q to %d bytes: %w", path, size, err)
	}
	if err := file.Sync(); err != nil {
		return fmt.Errorf("aof: sync %q after truncate: %w", path, err)
	}
	return nil
}
