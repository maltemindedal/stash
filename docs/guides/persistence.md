# Persistence

Stash offers two persistence mechanisms with different coverage. Choose based on which data types you need to survive a restart.

| | Append-only file (AOF) | RDB snapshot |
| --- | --- | --- |
| Data types covered | All supported types | **String keys only** |
| Written | On every durable command | At graceful shutdown |
| Read | At startup | At startup, DB `0` only |
| Flags | `--aof`, `--appendfsync` | `--dump`, `--rdb` |

The AOF can represent all supported data types. See the [expiry and version notes](#what-ttls-do-across-a-restart) before using it with bitmaps or HyperLogLog. RDB provides a fast string-only snapshot for startup and the replication handshake. It omits lists, hashes, sets, sorted sets, and streams, and logs the number of skipped keys.

Give the AOF a dedicated path. Startup rejects an AOF that shares a file with `--rdb` or `--dump`, including the default `dump.rdb`. Otherwise shutdown could replace the command log with a string-only snapshot. You can still load and save the same RDB file. Use a private directory and stable paths throughout the run. The startup check cannot prevent another process changing links later. On Unix, `link/../new/store` creates `new` under the parent of the directory the link points to. Stash uses that same directory for temporary files and syncs it after a rename.

On Unix, opening a regular AOF also syncs its resolved parent directory, including on retry after a failed start. Startup fails if that directory cannot be opened and synced. Provision the directory tree in advance for crash recovery. This step covers the immediate parent only. Windows skips directory sync.

## Enable the append-only file

```bash
go run ./cmd/stash --port 6379 --aof appendonly.aof --appendfsync everysec
```

Stash records durable operations as RESP commands. A `BLPOP` that pops an element is appended as `LPOP`, so a push that serves several blocked clients is followed by one `LPOP` for each. On the next startup, Stash replays the file before opening the listener, so no client can observe a partially restored keyspace. If the file ends in a command that was only partly written, as after a crash in the middle of an append, Stash logs a warning, keeps the complete commands (or writes an [empty marker](#understand-the-aofrdb-precedence) if there are none) and carries on, so commands appended afterwards are never mistaken for the rest of the torn one. Invalid data anywhere before the end of the file is different: see [Repairing a corrupt append-only file](#repairing-a-corrupt-append-only-file).

With `--maxmemory` set, startup then evicts keys until the keyspace fits the limit (see [Memory limits and eviction](memory-and-eviction.md#memory-pressure-eviction)), including keys an RDB snapshot has just written into the file. Before it accepts a connection, Stash appends a `DEL` of the evicted keys to the file, naming at most 1,024 keys in each, and fsyncs it under every `--appendfsync` policy, so a later start, with or without the limit, does not bring them back. If the append fails, Stash refuses to start with an error naming the file, rather than serve a keyspace the file does not match:

```
server: append a DEL of the 42 keys expired or evicted at startup to aof "appendonly.aof": aof: write "appendonly.aof": write appendonly.aof: no space left on device
```

## Choose a fsync policy

| `--appendfsync` | Behavior | Trade-off |
| --- | --- | --- |
| `always` | Fsync after every write | Strongest durability, slowest |
| `everysec` | Fsync once per second (default) | Targets a one-second interval. Delays and I/O failures can extend the loss window. |
| `no` | Leave flushing to the OS | Fastest, weakest guarantee |

## Compact the file

The AOF grows without bound as commands accumulate. `BGREWRITEAOF` compacts it:

```
127.0.0.1:6379> BGREWRITEAOF
Background append only file rewriting started
```

The rewrite runs in the background. It snapshots live durable state, writes the smallest equivalent command stream, and atomically swaps the new file into place. Writes continue during the rewrite. A list, set, hash, or sorted set with more than 1,024 values is written as several commands, so the rewritten file stays loadable however large the collection grows.

After a rewrite, Stash reopens the file the swap left in place. If that path is missing or names a different file, the writer reports an error and retries on a later flush. It never creates a fresh log during that retry. Before restarting, restore the exact file the swap left in place. If it is lost, first move any unrelated file out of the way, then run `BGREWRITEAOF` from trusted live state and verify completion. Keep the directory private and stable. The identity check cannot detect edits to the same file or protect against changes after opening it.

A replica rewrites its file on its own after every full resync, because the resync replaces the dataset the file describes. The rewrite takes its snapshot after the replica has enforced its local memory limit. Graceful shutdown waits for the latest resync rewrite, even when it was queued behind ordinary compaction. If the replacement never reached the AOF path, shutdown returns an error. Monitor `aof_pending_resync` in `INFO persistence` alongside the last write status. See [A replica with an append-only file](replication.md#a-replica-with-an-append-only-file).

## Understand the AOF/RDB precedence

When both `--aof` and `--rdb` are set and the AOF file exists and is non-empty, the AOF wins and RDB loading is skipped. The server logs this decision:

```
level=INFO msg="AOF detected, skipping RDB startup load" aof_path=appendonly.aof rdb_path=dump.rdb
```

This avoids replaying a stale snapshot over a newer command log.

A completed rewrite of an empty keyspace writes a single `PING` command. It changes no keys on replay and keeps the file non-empty so a restart cannot restore a stale RDB seed. This also applies when all keys expired before the rewrite.

If the first command in a non-empty AOF was cut short, startup has no complete commands to replay. It installs the same `PING` marker with a synced temporary file and an atomic rename. Truncating to zero would let a later restart import an old RDB. If the repair fails, startup stops. A failure before the rename leaves the unfinished command in place. A failure syncing the directory leaves the marker visible, but its name may not survive a crash.

When the AOF file is missing or zero bytes long, Stash loads the RDB snapshot instead. If the snapshot loads any keys, Stash writes them into the AOF before it accepts clients, so they survive later restarts even though every later start skips the RDB snapshot. Each string key with a TTL is written as `SET key value PXAT <deadline>`, keeping the deadline the snapshot gave it. The server logs the step:

```
level=INFO msg="seeded append-only file from RDB snapshot" path=appendonly.aof written_keys=1204 duration=3.1ms
```

After a successful import, remove `--rdb` from the startup flags if you do not want that fallback. Older releases could rewrite an empty keyspace to zero bytes. Such a file is indistinguishable from an unused AOF or a truncated log. Verify the intended state against a backup before restarting with a seed.

The keys are written the way `BGREWRITEAOF` writes its file: to a temporary file `appendonly.aof.seed-*` beside the AOF, which is fsynced and then renamed over the AOF, after which the directory is fsynced. A crash at any point leaves the AOF either as it was, so the next start loads the RDB snapshot again, or complete. A crash before the rename can leave the temporary file behind, which is safe to delete.

If any of these steps fails, Stash refuses to start with an error naming the AOF path, rather than serve keys that only memory holds. None of them modifies the RDB snapshot. If only the final directory fsync fails, the AOF path already names the complete file, but the rename may not survive a crash: the next start loads that file if it is there, and the RDB snapshot if it is not.

The rename replaces whatever it is renamed over, so Stash writes the keys only into a missing file or an empty regular file:

- If the AOF path is a symbolic link, the keys go to the file the link leads to, which is the file Stash appends to afterwards, and the link stays in place. A link to a file that does not exist yet first gets that file created empty, as opening the AOF would create it. `BGREWRITEAOF` also keeps the link in place. It creates its temporary file beside the resolved target and replaces that target, so later appends stay on the same volume.
- A path that is not a regular file, such as `/dev/null` or `/dev/full`, looks empty, but the rename would put a regular file in its place. With an RDB snapshot that loads keys, Stash refuses to start before it opens the AOF. Without a seed, Stash can still open such a path for appending. It refuses to rewrite a non-regular file, including through a symbolic link.

```
server: write the keys loaded from rdb "dump.rdb" into aof "/dev/null": aof: "/dev/null" is not a regular file, and seeding it would put one in its place
```

## Configure RDB snapshots

A shutdown snapshot is written by default to `dump.rdb`:

```bash
# Write the snapshot elsewhere
go run ./cmd/stash --dump /var/lib/stash/dump.rdb

# Load a snapshot at startup
go run ./cmd/stash --rdb /var/lib/stash/dump.rdb

# Disable shutdown snapshots
go run ./cmd/stash --dump ""
```

Stash writes a snapshot only during a **graceful** shutdown triggered by `SIGINT` or `SIGTERM`. A second signal during shutdown ends the process at once, so it writes no snapshot either. A `SIGKILL` or crash produces no snapshot. Use `--aof` to recover commands from the log after a crash. The sync policy and disk health determine which commands reach stable storage.

An explicit expiry of zero seconds or milliseconds means the key expired at the Unix epoch. Stash skips it during loading and leaves it out of any AOF seeded from the snapshot. Only an entry without an expiry marker is persistent.

The header must be `REDIS` followed by four digits from `0001` through `0011`. Stash reads both 32-bit and 64-bit length fields, with the same 512 MiB object limit. It rejects reserved length prefixes and string encodings in numeric fields.

Stash sizes the output buffer from the live string entries before encoding a snapshot. Expired values take no space in that buffer. The entries and encoded bytes still coexist in memory during encoding.

New snapshots include a little-endian Redis CRC64 covering the header through the end marker. Versions 5 through 11 require all eight footer bytes. Earlier versions may omit the footer. An all-zero footer disables verification, including on snapshots from older Stash releases. A missing required footer or checksum mismatch stops startup before Stash listens or seeds an AOF. Restore a known good copy if verification fails.

Loading is stricter than writing. A snapshot write skips the keys it cannot encode and logs how many, because it can still enumerate them. A load cannot skip a value it cannot parse, so startup fails, rather than loading part of the file, when the file selects a database other than `0`, holds a non-string value, or uses an unsupported opcode.

## Repairing a corrupt append-only file

An unfinished command at the very end of the file is normal after a crash and is cut off automatically. Invalid data with more file behind it is not: replaying only what precedes it would silently drop every later command, and new commands would be appended after the damage. Stash therefore refuses to start and leaves the file untouched:

```
server: load aof "appendonly.aof": aof: "appendonly.aof" is corrupt: the command after 1204 complete commands, starting at byte 88213, is not valid RESP: protocol: line missing CRLF terminator; the file was not modified, see "Repairing a corrupt append-only file" in docs/guides/persistence.md
```

The first `N` bytes (88213 here) are 1204 intact commands. To start again from them:

```bash
cp appendonly.aof appendonly.aof.damaged   # keep the original
truncate -s 88213 appendonly.aof           # drop the damaged command and everything after it
```

That loses every write from the damaged command onward. If they matter, repair the copy by hand instead, or restore from a backup.

A command that replay refuses stops startup the same way, with the error the command returned. Stash writes only commands that replay, but a file edited by hand can hold one that does not, such as `REPLCONF GETACK`, which a master sends its replicas and a replica answers on its link without running it as a command:

```
server: load aof "appendonly.aof": aof: replay command 2 from "appendonly.aof": syntax error
```

Remove that command from the file, or from a copy of it, and start again. Do not delete the file to get past the error: an empty or missing append-only file starts an empty server, or one holding only the keys `--rdb` loads, which then become the whole append-only file (see [Understand the AOF/RDB precedence](#understand-the-aofrdb-precedence)).

## Watching for write failures

Under `everysec` and `no` a command is acknowledged before it reaches the disk, so a full or failing disk does not make the command fail. A command whose write fails is kept in memory and tried again, ahead of every later command, the next time Stash writes to the file: with the next command under `no`, and within a second under `everysec`. A write that gets only some of the waiting commands onto the disk keeps the ones it wrote in full, so the file catches up with memory as space frees up. If a failed write left part of a command at the end of the file, Stash first cuts the file back to the last complete command. While it cannot, it appends nothing after it, so the file still loads. While the disk stays full, the commands waiting to be written grow with write traffic, because writes are still accepted. They are lost if the process stops before a write succeeds: a graceful shutdown makes one last attempt, and a crash makes none.

Watch `aof_buffer_length` and `aof_rewrite_buffer_length` in [INFO persistence](observability.md#reading-the-persistence-section). Sustained growth can exhaust process memory even with a keyspace limit. Reduce incoming writes and check disk space and I/O errors if the backlog keeps growing.

After the queue drains or a write is withdrawn, Stash releases an empty command buffer larger than 1 MiB. It applies the same rule to the rewrite buffer when a rewrite ends. This limits idle storage only. Pending commands and an active rewrite can still exceed that size.

Under `always` Stash waits for the write and sync before reporting success. A command whose write or fsync fails gets `ERR persistence failure`, and Stash cuts back any part of it already in the file. The command stays applied in memory, but it is in neither the append-only file nor the replicas, so the two still agree. If the cut fails too, for example because no file handle is free, the command stays in the file until a later cut succeeds. Stash retries the cut before every later write under `always`, and a crash before then replays the command. The exception is a `BGREWRITEAOF` whose old file failed to close, whose rename failed and whose reopen of the old file failed: no file handle is left, so the cut waits until the file is reopened or `BGREWRITEAOF` replaces it. Because the command is in memory, two things can still copy it later: `BGREWRITEAOF` builds the file from memory, and a replica's full resync loads a snapshot of memory.

When `always` withholds an append, `INFO persistence` sets `aof_pending_repair:1`. Stash refuses later durable client writes with `ERR persistence failure` before applying them. A transaction containing such a write fails as a whole at `EXEC`. Reads and `BGREWRITEAOF` remain available. A concurrent write that already passed the check can finish. For example, if a failed `SET n 10` left 10 in memory alone, accepting `INCR n` could return 11 but recover as 1.

Inspect the in-memory state before deciding to keep it. To keep it, restore disk health and run `BGREWRITEAOF`. Wait for both `aof_pending_repair:0` and `aof_last_write_status:ok`. A rewrite that took its snapshot before the failure cannot clear the block. The flag lasts only for this process. Restarting from the old log can lose the withheld change. A rewrite repairs the local log only. Check replicas separately, since they missed the withheld write.

After a persistence error or a lost reply, check the current state before retrying. Repeating an `INCR` or a list push can apply it twice. Even when `EXEC` isolates commands from other clients, it logs them individually. A crash can leave just the first few commands on disk.

The same rules cover the writes Stash makes on its own. An eviction of the empty-string key is recorded just like any other eviction, including during startup. Under `always`, the `DEL` of a key that expired or was evicted to make room is sent to the replicas only once it is in the file; if it cannot be appended, the key is gone from memory, but the file and the replicas still hold it. Under `everysec` and `no` the `DEL` is sent whatever the disk does. When a client's write removed the key, by making room for itself or by the sweep it ran first, the `DEL` is appended with the write's own command, after it: under `always`, if either cannot be made durable, the client gets `ERR persistence failure` and neither reaches the replicas. On a replica with an append-only file, a command from the master that cannot be appended, under any policy, ends the link to the master; the replica reconnects and synchronises again from the start.

A failed fsync cannot be retried the way a failed write is. The kernel may already have dropped the data it could not write, and a later fsync can succeed without it, so no later success shows that the file is whole. Once the disk is healthy again, run `BGREWRITEAOF` to rebuild from memory. If the file still has an unresolved sync failure at shutdown, Stash attempts the final flush and close and exits with an error even if those last operations succeed. The failure status is held in memory. A restart cannot certify the old log.

`INFO persistence` reports `aof_last_write_status:err` in these cases; see also [Observability](observability.md):

| Condition | Status is `err` until |
| --- | --- |
| A write fails, or the file cannot be cut back to its last complete command or reopened after a rewrite | A later write succeeds |
| An fsync fails | `BGREWRITEAOF` replaces the file |
| During `BGREWRITEAOF`, the old file fails to close and the rename of the rewritten file then fails, so the old file stays | `BGREWRITEAOF` replaces the file |
| The rewritten file was renamed into place but its directory could not be synced | A later sync of the directory succeeds |

Under `always`, the two conditions that only `BGREWRITEAOF` clears make every write fail with `ERR persistence failure` until then, and an unsynced directory can make a write fail too. Once a write has been withheld, even a successful directory sync leaves the repair block in place. After a failed close, an old file that turns out shorter than what was written to it takes no further writes under any policy until `BGREWRITEAOF` replaces it.

## What TTLs do across a restart

Relative expirations (`SET key value EX 60`) are rewritten to an absolute `PXAT` frame before being written to the AOF. Replay therefore anchors the TTL to the original clock rather than restarting the countdown, and keys that expired while the server was down are dropped instead of being resurrected with a fresh lease. This also holds after `BGREWRITEAOF`, which writes each string key with a TTL as `SET key value PXAT <deadline>`, and for the keys an RDB snapshot loads into a missing or empty AOF, which are written the same way (see [Understand the AOF/RDB precedence](#understand-the-aofrdb-precedence)).

An `INCR` that inherits a TTL records the resulting number and that same deadline as `SET key number PXAT deadline`. An increment after expiry starts a persistent counter at 1. Older files that contain only a bare `INCR` after an expiring `SET` cannot distinguish these two histories. Replaying them after the deadline can bring back an expired counter. If the running state is still correct, back up the original and complete a `BGREWRITEAOF` before restarting. Verify the replacement on a copy. An upgrade cannot recover missing history.

When `SETBIT` or `PFADD` updates a live string with a TTL, the log records `SETBIT.IFTTL` or `PFADD.IFTTL` with the original arguments. The earlier `SET` or snapshot supplies the deadline. Replay applies the change only while a live expiring string exists at the key. After expiry the change does nothing. A client writing after expiry can still create a fresh persistent value. The log records that operation with its ordinary name.

**Upgrade and rollback.** Older Stash binaries refuse logs containing these internal names. Upgrade replicas first. For a downgrade, pause writes, back up the log, run `BGREWRITEAOF` on the newer server and wait for successful completion. The rewrite stores live strings as `SET` with any deadline as `PXAT`. Keep writes paused and test the old binary on a copy before switching. New writes during or after the rewrite can reintroduce conditional frames.

Older logs with bare bitmap or HyperLogLog updates have the same ambiguity as older counters. If memory still holds the intended data, rewrite from that state before restarting. A new reader cannot reconstruct a deadline that the writer omitted.

## Related

- [Configuration reference](../reference/configuration.md) lists flag defaults and validation rules.
- [Replication](replication.md) explains how replicas use the RDB snapshot during the handshake.
