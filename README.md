# Stash

A Redis-compatible key-value store written from scratch in Go, for people who want to read a database implementation rather than depend on one.

Stash speaks a [subset of Redis commands](docs/reference/commands.md) over RESP2 and TCP. Use `redis-cli` in RESP2 mode or a client that can skip unsupported setup commands such as `HELLO`. It implements strings, bitmaps, HyperLogLog, hashes, lists, sets, sorted sets, geospatial queries, and streams on a sharded in-memory store. It also supports append-only-file durability, RDB snapshots, master/replica replication, transactions, and pub/sub. The entire server builds from the Go standard library, with no external dependencies.

## Quick start

You need Go 1.21 or newer.

```bash
git clone https://github.com/maltemindedal/stash.git
cd stash
go run ./cmd/stash --port 6379
```

```
time=2026-07-23T12:00:00.000+02:00 level=INFO msg="Stash listening" address=127.0.0.1:6379
```

The server binds `127.0.0.1` by default and requires no password, so it is not reachable from the network until you set `--host`. Read [Securing a server](docs/guides/securing-a-server.md) before you do.

## Usage

Connect with `redis-cli` in RESP2 mode:

```
$ redis-cli -p 6379
127.0.0.1:6379> SET name Stash
OK
127.0.0.1:6379> GET name
"Stash"
127.0.0.1:6379> SET session token EX 60
OK
127.0.0.1:6379> ZADD scores 10 alice 20 bob
(integer) 2
127.0.0.1:6379> ZRANGE scores 0 -1 WITHSCORES
1) "alice"
2) "10"
3) "bob"
4) "20"
```

Run with durability and a password:

```bash
go run ./cmd/stash --port 6379 \
  --aof appendonly.aof --appendfsync everysec \
  --requirepass "$STASH_PASSWORD"
```

## Documentation

| | |
| --- | --- |
| [Getting started](docs/getting-started.md) | Zero to a running server with data in it |
| [Guides](docs/README.md#how-to-guides) | Persistence, replication, security, memory, observability |
| [Configuration](docs/reference/configuration.md) | Every flag, default, and validation rule |
| [Commands](docs/reference/commands.md) | Every implemented command |
| [Architecture](docs/architecture/overview.md) | How the packages fit together, and why |

The full index is at [`docs/README.md`](docs/README.md).

## Project structure

```
cmd/stash/         application entrypoint
internal/
  config/           runtime configuration and flag parsing
  logger/           shared log/slog setup
  protocol/         RESP parsing and encoding
  storage/          sharded key/value store, TTL and memory-pressure eviction
  command/          command decoding, validation, and dispatch
  record/           where an applied write's command frames go
  replication/      the Master's replicas and stream, and the Replica's link
  server/           TCP listener, connection lifecycle, and request loop
  aof/              append-only-file replay, writing, and rewrite
  rdb/              RDB loading and snapshot writing
test/               end-to-end integration tests over real TCP
docs/               project documentation
```

## Current boundaries

Stash is an implementation exercise, not a production datastore. The notable gaps:

- **No TLS and no ACLs.** A single `--requirepass` password, sent in plaintext.
- **RESP2-centric.** RESP3 support exists in the protocol layer (booleans, nulls) but command behavior is RESP2.
- **RDB covers string keys only**, in both directions. A file holding anything else fails to load rather than loading in part. The [append-only file](docs/guides/persistence.md) covers more types. Review the expiry and crash limitations before relying on recovery.
- **Replication is partial.** A full resync omits collections and the stream omits `XADD`. [Replica acknowledgements](docs/guides/replication.md#wait-for-acknowledgements) measure stream progress. Stash supports `REPLCONF`, `PSYNC`, and `WAIT`, but not partial resync, chaining, or failover. A full resync sends the snapshot as one bulk string, so a master refuses `PSYNC` when its snapshot would be larger than 512 MiB.
- **`--maxmemory` uses approximate keyspace accounting.** Transaction queues have separate [limits](docs/reference/configuration.md#transaction-queues) that default to off. These settings do not bound process RSS.
- **The `--event-loop` mode is opt-in** and supported on Linux (`epoll`) and macOS (`kqueue`); other platforms fall back to goroutine-per-connection with a startup warning. In that mode, a `BLPOP` or `WAIT` that would block returns an error instead.

Per-command deviations from Redis are noted in the [command reference](docs/reference/commands.md). A command it does not list is unsupported, and an unrecognized modifier returns a syntax error rather than being ignored.

## Contributing

See [`CONTRIBUTING.md`](CONTRIBUTING.md) for dev setup and the checks CI runs.

## License

[MIT](LICENSE).
