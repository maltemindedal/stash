# Observability

Stash provides `INFO` for current statistics, `SLOWLOG` for slow command history, and `MONITOR` for a live command stream.

## Inspect server state with INFO

`INFO` accepts at most one section name. `default` and `all` return every section.

```bash
redis-cli -p 6379 INFO memory
```

| Section | Contents |
| --- | --- |
| `memory` | `used_memory`, `maxmemory`, Go heap stats, key counts per value kind |
| `replication` | `role`, replication IDs and offsets, connected replicas |
| `clients` | `connected_clients`, `monitoring_clients`, `total_commands_processed` |
| `persistence` | `aof_enabled`, `aof_last_write_status`, `aof_pending_resync`, `aof_pending_repair`, `aof_buffer_length`, `aof_rewrite_buffer_length` |
| `default` / `all` | All of the above |

An unrecognized section name returns an error rather than an empty response.

### Reading the persistence section

```
# Persistence
aof_enabled:1
aof_last_write_status:ok
aof_pending_resync:0
aof_pending_repair:0
aof_buffer_length:0
aof_rewrite_buffer_length:0
```

`aof_buffer_length` counts bytes awaiting a complete file write, including the full frame that must be retried after a partial write. It falls as the file takes complete frames. A zero value does not imply a successful fsync. `aof_rewrite_buffer_length` counts bytes retained since the active rewrite took its snapshot. The same bytes can appear in both buffers. These are independent samples of payload sizes, excluding spare capacity and the snapshot itself. Both are zero when the AOF is disabled.

Under `always`, `aof_pending_repair:1` means an applied change was withheld from the log. New durable client writes are blocked even if the latest I/O succeeded. Check the [repair procedure](persistence.md#watching-for-write-failures) before rebuilding the file from memory.

On a replica, `aof_pending_resync` is `1` from the request to rewrite after a full resync until a rewrite installs the latest keyspace. A rewrite that fails before replacing the file leaves it set. Check the logs if it stays set and run `BGREWRITEAOF` once the disk is healthy. An append can succeed against the old history while the field is `1`. A value of `0` says nothing about a previous process or a directory sync failure. Check `aof_last_write_status` too.

`aof_enabled` is `1` when `--aof` is set. `aof_last_write_status` is `err` from a failed write of the append-only file until a later write succeeds, and from a failed fsync until `BGREWRITEAOF` replaces the file. A `BGREWRITEAOF` whose old file fails to close and whose rename then fails also leaves it `err` until a later rewrite replaces the file, and a rewritten file whose directory cannot be synced leaves it `err` until a sync of the directory succeeds. It is `ok` otherwise (always `ok` without an AOF). [Watching for write failures](persistence.md#watching-for-write-failures) lists every case. Under `--appendfsync everysec` and `no` a command is acknowledged before it is on disk, so a full or failing disk does not fail the command; the failure appears only here and as a `WARN` in the log. Commands a failed write did not get into the file are kept in memory and written with a later write, and are lost if the process stops first. Alert on `err`. Under `--appendfsync always` a failed write or fsync is returned to the client as an error instead. The command stays applied in memory and is never sent to the replicas. It is also cut back out of the file, unless that cut fails too, in which case it stays in the file until a later cut succeeds. A later `BGREWRITEAOF` or a replica's full resync can still copy it from memory. A later successful sync does not clear a pending repair.

### Reading the memory section

```
# Memory
used_memory:1048576
used_memory_human:1.00M
maxmemory:104857600
maxmemory_human:100.00M
mem_fragmentation_ratio:1.00
go_heap_alloc:4194304
go_heap_sys:8388608
go_heap_idle:2097152
key_count:1024
key_count_string:900
key_count_list:50
key_count_hash:40
key_count_set:20
key_count_zset:10
key_count_stream:4
```

Two caveats:

- `used_memory` is **approximate keyspace accounting**, not process RSS. It tracks the store's own estimate of key and value sizes, so it will not match what the OS reports for the process.
- `mem_fragmentation_ratio` is a hardcoded placeholder of `1.00`. It is not measured.

Use `go_heap_alloc` and `go_heap_sys` for actual Go runtime memory.

### Reading the replication section

A master with one replica, which attached after three writes and has since acknowledged a fourth:

```
# Replication
role:master
master_replid:462892e6adeee77ec04f2de048fdd4cff2cfffe9
master_repl_offset:156
slave_repl_offset:0
connected_slaves:1
slave0:id=4,port=6380,offset=156
```

`master_repl_offset` counts the bytes of the replication stream the master has produced since it started, including writes made before any replica attached. `connected_slaves` and the `slaveN` lines include a replica from the moment the master copies its full-resync snapshot, while the snapshot is still being sent, as Redis lists a replica in every state. On each `slaveN` line, `offset` is how far that replica has acknowledged the stream, in the same count, as in Redis: a replica that has acknowledged everything sent to it shows `master_repl_offset`, even if it attached after earlier writes. It is `0` until the replica first acknowledges. A replica acknowledges only when the master asks, which it does when a client runs `WAIT`, so between `WAIT`s the offset can trail `master_repl_offset`; Redis replicas also acknowledge once a second, and Stash replicas do not. `slave_repl_offset` is, on a replica, how many bytes of its master's stream it has processed since its last full resynchronisation, and `0` on a master.

## Find slow commands with SLOWLOG

Commands slower than `--slowlog-log-slower-than` are recorded in an in-memory ring buffer that holds 128 entries, matching Redis' default length.

The threshold is in **microseconds** and defaults to `10000` (10ms):

```bash
# Record commands slower than 1ms
go run ./cmd/stash --slowlog-log-slower-than 1000

# Record every command
go run ./cmd/stash --slowlog-log-slower-than 0

# Disable the slowlog
go run ./cmd/stash --slowlog-log-slower-than -1
```

Query it:

```
127.0.0.1:6379> SLOWLOG LEN
(integer) 3
127.0.0.1:6379> SLOWLOG GET 2
127.0.0.1:6379> SLOWLOG RESET
OK
```

`SLOWLOG GET` takes an optional non-negative count; without one it returns all buffered entries. Each entry is a six-element array, matching the Redis reply shape: an ID, a Unix timestamp, a duration in microseconds, the command arguments, the client address, and a client name. Stash does not implement `CLIENT SETNAME`, so the client-name field is always an empty string.

`AUTH` arguments are redacted before storage. Each entry keeps at most 32 tokens, the command name included, and at most 128 bytes of each token, as Redis does. A longer token is stored as its first 128 bytes followed by `... (N more bytes)`. A command with more than 32 tokens is stored as its first 31 followed by `... (N more arguments)`.

## Stream live commands with MONITOR

```bash
redis-cli -p 6379 MONITOR
```

The connection switches into monitoring mode and receives every request that clients send to the server, before it runs. A monitoring client may issue only `PING`. It must reconnect before running other commands.

Two operational notes:

- Delivering an event never waits for a monitor: events are queued for it and written as its socket takes them, so a slow monitor does not slow the clients it watches.
- A monitor that stops draining its socket is disconnected once 32 MiB of output is waiting for it, or earlier if it has the most waiting when monitors and pub/sub subscribers together hold more than 128 MiB. The server logs `closing a connection that is not keeping up with what is pushed to it`. This is the same in both networking modes.
- The `+OK` reply to `MONITOR` always precedes the first event.

`MONITOR` shows every command argument except `AUTH` passwords, which it redacts, so treat its output as sensitive.

## Server logs

Logging uses Go's `log/slog` text handler writing to stdout. Set the level with `--log-level` (`debug`, `info`, `warn`, `error`):

```bash
go run ./cmd/stash --log-level debug
```

At `info`, Stash logs listener startup, AOF and RDB load decisions, replica handshakes and disconnects, the replicas being sent what is queued for them at shutdown, shutdown snapshots, and startup eviction.

## Related

- [Configuration reference](../reference/configuration.md)
- [Memory limits and eviction](memory-and-eviction.md)
- [Command reference](../reference/commands.md)
