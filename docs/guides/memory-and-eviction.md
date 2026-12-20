# Memory limits and eviction

Stash has two independent eviction mechanisms: **TTL eviction**, which removes keys whose expiry has passed, and **memory-pressure eviction**, which removes live keys when the keyspace exceeds `--maxmemory`.

## TTL eviction

TTLs are stored internally as absolute Unix millisecond timestamps. Expired keys are removed two ways:

- **Passively**, when a command touches an expired key. The command behaves as though the key is gone.
- **Actively**, by a background loop that samples keys on a fixed interval.

Both are always on; there is no flag to disable them. With `--maxmemory` set there is a third: the first accounted write after a key's TTL deadline has passed re-measures the whole keyspace and drops the expired keys it passes, which reclaims them faster than sampling alone would. Until a deadline passes, accounted writes rely on the running total and do not scan.

```bash
# Sample 50 keys every 250ms instead of the default 20 every 100ms
go run ./cmd/stash --eviction-interval 250ms --eviction-sample-size 50
```

| Flag | Default | Effect |
| --- | --- | --- |
| `--eviction-interval` | `100ms` | Time between active eviction passes; a pass may run for up to a quarter of it |
| `--eviction-sample-size` | `20` | Keys per sample; a pass takes more than one sample while over a quarter of the keys sampled have expired |

The active loop samples rather than scanning the full keyspace, so expired keys that are never read are removed probabilistically rather than immediately. When more than a quarter of a sample turns out to have expired, the keyspace is probably full of expired keys, and the pass samples again, as Redis does, until a sample is mostly live keys or the pass has used a quarter of `--eviction-interval` (25 ms at the default). A keyspace with many expired keys is therefore cleared in a few passes rather than `--eviction-sample-size` keys per interval. A larger sample size reclaims memory sooner at the cost of more work per sample. A non-positive sample size falls back to the built-in default.

The server publishes removals from the background loop and the accounted-write recalculation like other writes. See [Evictions are replicated and made durable](#evictions-are-replicated-and-made-durable). It does not publish a passive removal because each server holding the key can read the same expiry timestamp.

## Memory-pressure eviction

Set `--maxmemory` to a byte count to enable approximate keyspace accounting and memory-pressure eviction:

```bash
# 100 MB limit
go run ./cmd/stash --maxmemory 104857600
```

`0`, the default, disables the feature entirely and skips the accounting overhead. Negative values are rejected at startup.

Empty key names are eligible for eviction, including during startup. Stash records their removal as a `DEL` with a zero-length key argument and invalidates any client watching that key.

When a write pushes the keyspace over the limit, the store evicts sampled least-recently-used candidates until usage is back at or below the limit. The server also enforces the limit once at startup, after loading an AOF or RDB file and before it accepts connections. With `--aof`, it then appends a `DEL` of the keys this pass evicts to the AOF and fsyncs it under every `--appendfsync` policy, so a later start does not bring them back. If that append fails, the server refuses to start (see [Persistence](persistence.md#enable-the-append-only-file)). When the startup pass evicts keys, it logs how many, the memory in use afterwards, and the limit:

```
level=INFO msg="applied startup maxmemory eviction" evicted_keys=42 used_memory=104857000 maxmemory=104857600
```

### Accounting is approximate

`used_memory` is the store's own estimate, built from per-entry overhead constants plus key and value byte lengths. It is **not** process RSS and will not match what the OS reports. Go runtime overhead, the RESP buffers, connection state, and the AOF write buffer are all outside this number.

Set `--maxmemory` below the process memory limit to leave room for Go runtime overhead, RESP buffers, connection state, and the AOF write buffer. Use `go_heap_sys` from `INFO memory` to monitor the Go heap.

### Watching it work

```bash
redis-cli -p 6379 INFO memory
```

```
used_memory:104857000
used_memory_human:100.00M
maxmemory:104857600
maxmemory_human:100.00M
```

`mem_fragmentation_ratio` in that output is a hardcoded placeholder, not a measurement. See [Observability](observability.md).

## Evictions are replicated and made durable

An eviction is a keyspace change, so it is not confined to the server that performed it. Whenever memory pressure or a TTL sweep removes keys, the server synthesises a `DEL` frame naming them, at most 1,024 keys in each, and treats it like any other write:

- it is **propagated** to attached replicas, so a replica does not keep serving a key the master has dropped;
- it is **appended to the AOF**, so replaying the log does not resurrect the key;
- it **invalidates `WATCH`** on the evicted keys, so a transaction guarding one aborts.

When a write causes the eviction, by making room or by the sweep that re-measures the keyspace for it, the `DEL` is part of that write. It follows the write's own command in the AOF and in the replication stream, and inside a transaction it stays between the queued command that caused it and the next one. `WAIT` after the write waits for the `DEL` too. Under `--appendfsync always`, a write whose `DEL` cannot be made durable is answered `ERR persistence failure`, like a write whose own command cannot be. A write that is refused with an out-of-memory error can still have swept expired keys; their `DEL` is recorded all the same.

Each eviction's `DEL` reaches the AOF and the replicas after every earlier write of the keys it names, and before every later one, so replaying the log never deletes a key that was written again after it was evicted. To keep that order, while `--maxmemory` is set and an AOF or a replica records writes, every write except `DEL`, `LPOP`, `RPOP`, `BLPOP`, `HDEL` and `SREM` waits for every other write to reach the log, because making room for it can evict a key any other write might be writing. Under `--maxmemory` those writes already lock the whole keyspace, so they gain little parallelism from the stripes they give up.

The startup pass runs before any client or replica connects, so its `DEL` reaches only the AOF. It still counts toward `master_repl_offset`, as the `DEL` of every eviction a master makes does. A replica that attaches later receives the keyspace without the evicted keys in its full resync.

A replica runs its own `--maxmemory` enforcement and active TTL loop, so it can drop keys without an instruction from the master. On a full resync it evicts from the incoming keyspace before serving it. If an eviction occurs while the replica applies a replicated command, the replica records the eviction in its own AOF but does not send it upstream or to other replicas. An eviction triggered by the replica itself is a local write. Set `--maxmemory` no lower on a replica than on its master, or the replica may drop keys that the master still holds.

## Compact encodings

Small collections use compact internal encodings that store entries in a flat structure rather than a map, reducing per-key overhead for the common case:

| Type | Compact encoding | Promotes to a map when |
| --- | --- | --- |
| Hash | Flat entry slice | It outgrows the small-hash threshold |
| Sorted set | Flat entry slice | It outgrows the small-zset threshold |
| Set | Sorted `int64` slice (`IntSet`) | A non-integer member is added, or it passes 512 entries |

The 512-entry `IntSet` limit matches Redis' default for `set-max-intset-entries`. Beyond that size, O(n) inserts into a sorted slice cost more than map inserts. Promotion is automatic, one-way, and not configurable.

## Related

- [Configuration reference](../reference/configuration.md)
- [Observability](observability.md) explains how to read `INFO memory`.
- [Architecture overview](../architecture/overview.md) describes the sharding and lock strategy.
