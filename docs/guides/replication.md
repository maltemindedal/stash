# Setting up replication

Stash uses a subset of the Redis replication handshake (`REPLCONF`, `PSYNC`). Its replica expects a `FULLRESYNC` reply with offset zero. Use another Stash server as the master. A replica connects to a master, receives an RDB snapshot of current state, then applies a live stream of propagated commands. As in Redis, a full resync *replaces* the replica's dataset: whatever the replica loaded from its own AOF or RDB is discarded in favour of the master's snapshot.

> Replication supports `REPLCONF`, `PSYNC`, and `WAIT`. It does not support partial resynchronization, replica chaining, or automatic failover.

> The full-resync snapshot uses the same RDB encoder as shutdown snapshots, so it carries only string keys from DB `0`. The handshake does not transfer existing hashes, lists, sets, sorted sets, or streams. The master logs how many keys it skipped. The live stream carries later collection changes except `XADD`. It cannot reconstruct missing entries.

Before replacing its keyspace, a replica checks the [snapshot footer](persistence.md#configure-rdb-snapshots). A checksum failure leaves the existing keyspace intact and the replica retries the handshake.

For example, run `RPUSH list one` before a replica attaches, then `RPUSH list two` and `WAIT 1 1000` on the same connection after it attaches. Even when the reply is 1, the master holds both elements and the replica has only `two`.

Replicas also accept local writes and can evict keys independently under memory pressure. A replica applies its own `--maxmemory` limit before serving the new snapshot, so even a successful sync can leave it with fewer keys than the master. Reads may be stale while the link is down. On full resync, a replica invalidates local watches on all keys installed by the snapshot and live keys it removes. A key missing both before and after the swap does not abort a transaction. Keep the master authoritative and use a separate backup for recovery.

## Start a master and a replica

Run the master on the default port:

```bash
go run ./cmd/stash --port 6379 --dump ""
```

In a second terminal, start a replica pointed at it:

```bash
go run ./cmd/stash --port 6380 --replicaof 127.0.0.1:6379 --dump ""
```

The replica logs a completed handshake:

```
level=INFO msg="replica handshake completed" master_addr=127.0.0.1:6379 listening_port=6380
```

## Verify it works

Write to the master:

```bash
redis-cli -p 6379 SET greeting hello
```

Read from the replica once it has applied the command. Replication is asynchronous, so an immediate read can miss it.

```bash
redis-cli -p 6380 GET greeting
```

Check roles and connected replicas with `INFO replication`:

```bash
redis-cli -p 6379 INFO replication
```

```
# Replication
role:master
master_replid:98f59721739c64f83e00fcdde4f4e2c5cf13d0b2
master_repl_offset:109
slave_repl_offset:0
connected_slaves:1
slave0:id=2,port=62409,offset=109
```

This output came from two local servers using temporary ports after a successful `WAIT`. The IDs, offsets and port vary.

## How the stream reaches a replica, and when a replica is dropped

Writes on the master are queued for each replica, in the order of their replication offsets, which `WAIT` relies on, and written to its socket several at a time without the writer waiting for it. A slow or stalled replica therefore never holds up clients writing to the master, and one healthy replica costs the master little (with one replica attached, a benchmark of pipelined `SET` went from about 127,000 to about 220,000 operations per second on the same machine).

The master starts queuing stream commands when it copies the snapshot. It sends the snapshot first, then the queued commands in order while the link stays up. The snapshot and stream have different coverage. Writes on the master wait while it copies the snapshot; reads keep running then, but pause briefly before the copy starts, while the master waits for the writes already in progress, as they do for `EXEC`. Encoding and sending the snapshot come after. With `--event-loop`, commands run one at a time on the loop, so every client also waits for the encoding. The replica counts in `INFO replication`'s `connected_slaves` from that moment, as in Redis. A replica that sends `PSYNC` again on the same connection gets no reply and stays attached as it was, with the same stream, as in Redis; only a new connection starts a new full resync.

The queue for a replica is limited to 256 MiB, including the writes queued while its snapshot is sent, as Redis counts a replica's output buffer, and a replica whose socket takes nothing for 30 seconds of the output it has been offered is considered stalled, in both networking modes. In the default mode a write to the replica's socket ends 30 seconds after the socket last took a byte: a replica that took any byte by then is kept and has another 30 seconds for the rest, and one that took none is stalled. With `--event-loop` the loop offers the socket what fits and goes on to other work, so it may not have tried the socket again for those 30 seconds: one request it runs can take longer, such as a long pipeline or the encoding of another replica's snapshot. There the loop offers the socket the output once more when the 30 seconds have passed, and the replica is stalled if the socket still takes no byte. A replica that reads everything it is sent is therefore kept however long the loop is busy. If that try finds room for a few more bytes, as the socket of a replica that stopped reading can still have, the 30 seconds start again: a replica that stops reading while the master sends it nothing else can take up to a minute to be closed with `--event-loop`. Under writes the master tries the socket at every one, and the replica is closed after 30 seconds. Output that the master has not offered to the socket yet does not count. The time the master takes to produce the snapshot therefore does not count, however long, even when the reply to an earlier request of the replica, such as `REPLCONF`, waits to be sent with it. In either case the master closes the connection at once and logs `closing a connection that is not keeping up with what is pushed to it`, and also `dropping a replica` when it finds out while queueing a write. A replica that passes the limit while its snapshot is still being sent is closed then too, without the rest of the snapshot. A replica that disconnects, or whose connection fails, is logged as `replica disconnected` instead, whether the master first notices it reading from the connection or writing the stream to it, and before the master finishes shutting down. The limit counts the stream alone, in both networking modes: the part of the snapshot reply that has not reached the socket yet is not counted, so a snapshot larger than 256 MiB can be sent while writes go on. A snapshot larger than 512 MiB cannot be transferred, in either networking mode, because a replica reads the snapshot as one bulk string and 512 MiB is the Redis bulk string limit. The master sizes the snapshot from the lengths of its keys and values before it copies any of them, and it sizes and copies under the same locks, so the keys it serves are the ones it sized. If the snapshot is too large, the master answers `PSYNC` with `ERR full resync snapshot of <size> bytes exceeds the 536870912 byte limit of a bulk string` and logs `refusing full resync: snapshot exceeds the bulk string limit` with `snapshot_size_bytes` and `limit_bytes`. It does not register the replica, so the connection stays an ordinary client and `connected_slaves` does not count it. The replica logs `master refused PSYNC: ERR full resync snapshot of ...` and retries the full resync, waiting from one second up to 30 seconds between attempts. Each attempt makes the master walk the keyspace to size the snapshot again, which writes wait for, but not copy, encode or send it. With `--event-loop`, a reply that leaves more than 514 MiB to write closes the connection, because the loop cannot wait on a socket. That limit is 2 MiB above the snapshot limit: it holds the full resync reply of the largest snapshot the master serves, which is the snapshot plus about 70 bytes of framing, behind the 1 MiB of earlier replies that may still wait for the replica. Both networking modes therefore serve the same snapshots, up to exactly 512 MiB. The stream queued behind the snapshot does not count toward that limit. On a graceful shutdown, or when it stops because it can no longer accept connections, the master gives the replicas up to a second to take what is queued for them before it closes their sockets, in both networking modes, and logs `sending the replicas what is queued for them before shutting down`. Once a replica's stream has been handed to its socket, the master shuts only the sending side, and closes the connection when the replica closes its own or the second is up, so an acknowledgement the replica sends meanwhile cannot reset the connection and discard the end of the stream. If the second is up first, it logs `some replicas had not closed their connection when the shutdown grace ended`. A replica that drains the queue within that grace period receives the pending stream and then the end of the stream. A write made after that reaches no replica: each has to synchronise again from the start once its master is back.

Once a replica is attached, its connection carries the replication stream and nothing else, in both networking modes. The master still runs what the replica sends on it, so `REPLCONF ACK` counts for `WAIT` and `INFO`, but it answers nothing: a request that would get a reply on a client's connection gets none, and a frame that cannot be parsed closes the connection without the error reply a client gets. Redis never answers a replica's `REPLCONF ACK` either, but it closes the link of a replica whose command produces a reply; Stash keeps the replica. Redis 7 replicas acknowledge with `REPLCONF ACK <offset> FACK <aof-offset>`, which Stash refuses for its arity, so their acknowledgements do not count. Nor is a pub/sub message or a `MONITOR` event ever pushed on a replica's connection: as in Redis, `MONITOR` from a replica is ignored, and a replica that sends `SUBSCRIBE` is disconnected (Redis subscribes it and then disconnects it for the reply; Stash disconnects it first). It has to synchronise again from the start.

## When the link to the master drops

A replica that loses its master, or cannot reach it at startup, waits one second and tries again, doubling the wait up to 30 seconds after each failure and starting over once a link has completed its handshake. Every attempt begins with a full resynchronisation, which replaces the replica's dataset with the master's snapshot, so a reconnected replica never keeps data from before the drop. Only an invalid `--replicaof` address or the server stopping stops the retries, including when the server stops because it can no longer accept connections.

## A replica with an append-only file

A replica started with `--aof` appends the commands of the stream to its file, so it can restart without its master. A full resync replaces the replica's dataset, and the file still holds the history of the dataset it replaced, so after every full resync the replica rewrites the file in the background from the dataset it now has, as `BGREWRITEAOF` does. If a rewrite is already running when the resync arrives, another runs when it ends, because the first one may have copied the old dataset.

Until that rewrite has replaced the file, the file is the old history followed by the stream's commands. A graceful shutdown waits for the latest requested full resync rewrite, including one queued behind an older snapshot. Allow time for the copy and disk writes. A crash or second shutdown signal before replacement can still leave stale keys on restart until the replica attaches again. If a rewrite fails before replacing the log, Stash logs the failure and `INFO persistence` keeps `aof_pending_resync` at `1`. A successful append cannot clear it. A later full resync or `BGREWRITEAOF` can repair the log. Shutdown reports an error if the replacement is still outstanding. The indicator lasts only for this process.

## Replicate against a protected master

A password-protected master requires the replica to authenticate before `REPLCONF` or `PSYNC`. Supply the password with `--masterauth` (or keep it out of the process list with `--masterauth-file`, see [Securing a server](securing-a-server.md)):

```bash
# Master
go run ./cmd/stash --port 6379 --requirepass secret

# Replica
go run ./cmd/stash --port 6380 --replicaof 127.0.0.1:6379 --masterauth secret
```

An unauthenticated replica handshake against a protected master is rejected.

## Wait for acknowledgements

`WAIT` blocks until a given number of replicas have acknowledged the connection's last write, or until a timeout in milliseconds elapses:

```
127.0.0.1:6379> SET k v
OK
127.0.0.1:6379> WAIT 1 1000
(integer) 1
```

An acknowledgement reports progress through the stream. It provides no guarantee of identical data, a successful disk sync or safe failover.

The reply is the number of replicas that acknowledged, which may be lower than requested if the timeout fires first. A timeout of `0` returns the current count immediately. Redis waits indefinitely in this case. A replica that attached after earlier writes counts once it has acknowledged everything the master sent it since.

In `--event-loop` mode, `WAIT` returns an error if it would have to block. Commands execute inline on the loop goroutine, so waiting would stall every connection. The command still succeeds when enough replicas have already acknowledged the write or when the timeout is `0`.

## What gets replicated

The stream carries changes to state. When an increment keeps a live counter’s TTL, the master sends `SET key result PXAT deadline`. This preserves the deadline even if the replica processes the frame after expiry. When `SETBIT` or `PFADD` keeps a TTL, the master sends an internal `SETBIT.IFTTL` or `PFADD.IFTTL` frame. The replica applies it only to a live expiring value and keeps the condition in its own AOF even if it skipped the update. A replica with a missing or divergent base cannot reconstruct it from this change.

Upgrade replicas before their master. Older replicas cannot process conditional frames. See the [version and rollback notes](persistence.md#what-ttls-do-across-a-restart).

Two commands have different replication and persistence rules.

- **`PUBLISH` is replicated but not persisted.** It mutates no durable state, but subscribers connected to a replica should still receive the message.
- **`XADD` is persisted but not replicated.** Stream writes reach the AOF but are not currently forwarded.

The full per-command breakdown is in the [command reference](../reference/commands.md).

## Related

- [Configuration reference](../reference/configuration.md) documents `--replicaof`, `--masterauth`, and `--requirepass`.
- [Securing a server](securing-a-server.md)
- [Architecture overview](../architecture/overview.md) explains why persistence and replication use separate paths.
