# Command reference

Every command Stash implements. Anything not listed here is unsupported and returns an unknown-command error.

The `commandSpecs` table in [`internal/command/types.go`](../../internal/command/types.go) is the source of truth.

## Conventions

- Command names are case-insensitive on the wire.
- Type-specific commands return a Redis-style `WRONGTYPE` error when the key holds a different value kind.
- **Replicated** marks commands forwarded to connected replicas.
- **Durable** marks commands written to the append-only file when `--aof` is set.
- After a withheld append under `--appendfsync always`, new durable client commands, including each `BLPOP` attempt, return `ERR persistence failure` before changing data. A valid `EXEC` that would run any such command returns the same error and discards the whole queue. See [repair after a write failure](../guides/persistence.md#watching-for-write-failures).
- With `--maxmemory` set, a write other than `DEL`, `LPOP`, `RPOP`, `BLPOP`, `HDEL` and `SREM` can remove other keys: keys whose TTL has passed, which it sweeps before it measures the keyspace, and keys it evicts to make room. Their `DEL` is replicated and durable as part of the write, after the write's own command. So `WAIT` after the write also waits for the `DEL`, and under `--appendfsync always` a write whose `DEL` cannot be made durable returns `ERR persistence failure`. See [Memory limits and eviction](../guides/memory-and-eviction.md#evictions-are-replicated-and-made-durable).

## Protocol errors

A request that cannot be parsed is answered with one error, and the connection is closed, in both networking modes. The error text is Stash's own and differs from Redis's. Redis replies `ERR Protocol error: ` and its wording (`invalid bulk length`, `invalid multibulk length`, `too big mbulk count string`); Stash replies `ERR protocol: ` and a description of its own, such as `bulk string length 536870913 exceeds 536870912 byte limit`. Inside a command, the reply also names the element that failed, so an oversized third argument reads `ERR protocol: parse array element 2: protocol: bulk string length 536870913 exceeds 536870912 byte limit`. Do not match on the text; treat any `ERR protocol:` reply as the end of the connection.

What Stash refuses, as soon as the part of the request that shows it has arrived:

- A bulk string header that declares more than 512 MiB, or an array header of more than 1,048,576 elements.
- A line (a header, simple string or integer) of more than 65,536 bytes after its type byte, CRLF included, or one that has gone 65,536 bytes without an LF.
- Arrays nested more than 128 levels deep.
- On a server with `--requirepass`, before the client authenticates: an array of more than 10 elements or a bulk string of more than 16 KiB. The text ends `for a client that has not authenticated`; see [Securing a server](../guides/securing-a-server.md).
- An inline command, which Redis accepts and Stash does not: a request that does not start with a RESP type byte gets `ERR protocol: unsupported frame prefix "G"` (here for `GET key`).

`--event-loop` mode also bounds one request at 512 MiB of buffered input, headers and line endings included, and answers a larger one with `ERR protocol: frame exceeds 536870912 byte read-buffer limit`. A request can be within the 512 MiB bulk limit and still over this one: a lone bulk string header declaring 536,870,899 to 536,870,912 bytes is refused in that mode, and waits for its payload in the default mode, which bounds each bulk string and array but not the request as a whole.

## Connection and authentication

| Command | Replicated | Durable |
| --- | --- | --- |
| `PING [message]` | – | – |
| `AUTH <password>` | – | – |
| `ECHO <message>` | – | – |

`PING` accepts at most one payload and returns it as a bulk string. Unauthenticated clients on a password-protected server may still use `PING`.

`SLOWLOG` redacts `AUTH` arguments and truncates long commands (32 tokens of 128 bytes each) before storing command metadata.

## Strings

| Command | Replicated | Durable |
| --- | --- | --- |
| `SET <key> <value> [EX seconds \| PX milliseconds \| PXAT unix-ms]` | yes | yes |
| `GET <key>` | – | – |
| `DEL <key> [key ...]` | yes | yes |
| `INCR <key>` | yes | yes |

- Expiration takes exactly one option/value pair or none. The value must be a positive integer; `0` and negatives return an invalid-expire-time error, as does an `EX` or `PX` whose deadline does not fit in a 64-bit Unix-millisecond timestamp, and an unrecognized option returns a syntax error.
- Relative `EX`/`PX` expirations are rewritten to an absolute `PXAT` frame before replication and AOF logging, so replicas and AOF replay anchor the TTL to the master's clock instead of restarting it.
- `GET` on a missing key returns a null bulk string.
- `DEL` ignores missing keys and returns the number of keys removed.
- `INCR` initializes a missing key to `1` and operates on base-10 signed 64-bit integer strings. It keeps a live key’s TTL. In that case the AOF and replicas receive `SET key result PXAT deadline` so a delayed increment cannot recreate the key after expiry. Otherwise they receive `INCR`.

## Bitmaps

| Command | Replicated | Durable |
| --- | --- | --- |
| `SETBIT <key> <offset> <0\|1>` | yes | yes |
| `GETBIT <key> <offset>` | – | – |
| `BITCOUNT <key> [start end]` | – | – |

`SETBIT` keeps the deadline of a live string. See [expiry and replay](../guides/persistence.md#what-ttls-do-across-a-restart).

Bitmap commands operate on string values and enforce Redis-compatible offsets up to `2^32 - 1`. `BITCOUNT` takes either no range or both range bounds.

## HyperLogLog

| Command | Replicated | Durable |
| --- | --- | --- |
| `PFADD <key> [element ...]` | yes | yes |
| `PFCOUNT <key> [key ...]` | – | – |

Registers are a fixed-size approximate cardinality structure stored as a string value. `PFADD` keeps its [deadline on replay](../guides/persistence.md#what-ttls-do-across-a-restart) when updating a live expiring value.

## Hashes

| Command | Replicated | Durable |
| --- | --- | --- |
| `HSET <key> <field> <value> [field value ...]` | yes | yes |
| `HGET <key> <field>` | – | – |
| `HDEL <key> <field> [field ...]` | yes | yes |
| `HGETALL <key>` | – | – |

`HSET` requires an odd total argument count (key plus field/value pairs). Small hashes use a compact internal encoding.

## Lists

| Command | Replicated | Durable |
| --- | --- | --- |
| `LPUSH <key> <element> [element ...]` | yes | yes |
| `RPUSH <key> <element> [element ...]` | yes | yes |
| `LPOP <key> [count]` | yes | yes |
| `RPOP <key> [count]` | yes | yes |
| `LRANGE <key> <start> <stop>` | – | – |
| `BLPOP <key>` | yes (as `LPOP`) | yes (as `LPOP`) |

- `LPOP`/`RPOP` accept an optional count, which must be non-negative; a negative count returns `ERR value is out of range, must be positive`.
- `BLPOP` takes a key and **no timeout argument**. Redis requires the timeout. A push of n elements serves up to n clients blocked on the key, longest-waiting first, as in Redis: each served client's pop wakes the next while elements remain. Unlike Redis, which serves them before it runs the next command, another client's command can run between two of those pops: an `LPOP` there takes an element ahead of the next blocked client. In `--event-loop` mode, a `BLPOP` that must block returns an error rather than waiting. While a `BLPOP` waits, the server checks every 100 ms that the client is still connected (on Linux, macOS and FreeBSD), and drops it if the client has closed or half-closed its side. It checks again just before the pop when the client is woken, whether by a push or by the pop of the client served before it: a client that has gone pops nothing, and the element goes to the next waiting client or stays in the list, so no element is consumed on behalf of a client that is gone. A client that half-closes its sending side right after sending `BLPOP` and still expects the reply no longer gets it; keep the connection open until the reply arrives, as Redis requires.

## Sets

| Command | Replicated | Durable |
| --- | --- | --- |
| `SADD <key> <member> [member ...]` | yes | yes |
| `SISMEMBER <key> <member>` | – | – |
| `SREM <key> <member> [member ...]` | yes | yes |
| `SMEMBERS <key>` | – | – |

Integer-only sets use a compact sorted-slice encoding until they reach 512 members or gain a non-integer member.

## Sorted sets

| Command | Replicated | Durable |
| --- | --- | --- |
| `ZADD <key> <score> <member> [score member ...]` | yes | yes |
| `ZRANGE <key> <start> <stop> [WITHSCORES]` | – | – |

`WITHSCORES` is the only accepted modifier; anything else returns a syntax error. Small sorted sets use a compact internal encoding.

## Geospatial

| Command | Replicated | Durable |
| --- | --- | --- |
| `GEOADD <key> <longitude> <latitude> <member> [longitude latitude member ...]` | yes | yes |
| `GEODIST <key> <member1> <member2> [m\|km\|ft\|mi]` | – | – |
| `GEORADIUS <key> <longitude> <latitude> <radius> <m\|km\|ft\|mi>` | – | – |

Positions are stored as 52-bit interleaved geohash scores in a regular sorted set, so geospatial keys are readable with `ZRANGE`. `GEODIST` defaults to metres when no unit is given. `GEORADIUS` takes exactly five arguments. Optional Redis modifiers such as `WITHCOORD`, `COUNT`, and `ASC` are not supported and return a syntax error.

## Streams

| Command | Replicated | Durable |
| --- | --- | --- |
| `XADD <key> <id\|*> <field> <value> [field value ...]` | – | yes |
| `XREAD STREAMS <key> <id>` | – | – |

`XADD` is written to the AOF but not forwarded to replicas. An auto-generated ID (`*`) is written to the AOF as the ID that was generated, so entries keep the IDs clients were given across a restart. `XREAD` supports exactly one key and one ID, and requires the literal `STREAMS` keyword first; `BLOCK` and `COUNT` are not supported.

## Transactions

| Command | Replicated | Durable |
| --- | --- | --- |
| `MULTI` | – | – |
| `EXEC` | – | – |
| `DISCARD` | – | – |
| `WATCH <key> [key ...]` | – | – |

A validation error while queuing a command discards the queued arguments immediately. This includes an empty command array or a null argument in a complete RESP frame. Later valid commands still receive `QUEUED`, but Stash does not retain them. `EXEC` replies with `EXECABORT` and runs none of the commands.

The optional [transaction queue limits](configuration.md#transaction-queues) apply when queuing commands. Exceeding either limit returns `ERR transaction queue limit exceeded` and aborts the transaction in the same way.

Queued commands propagate and persist individually when `EXEC` runs them. Errors during execution do not roll back earlier commands. A crash can leave only a prefix of those commands in the AOF.

`WATCH` provides optimistic invalidation. If a watched key changes before `EXEC`, the transaction aborts. This includes an empty key name and a live key whose deadline passes before `EXEC`, even if no expiry sweep ran. Repeated `WATCH` calls extend the set of watched keys. A replica's full resync counts as a write to every key it replaces, adds or removes.

`EXEC` runs alone: no other client's command executes while it does, so a watched key cannot change between `EXEC`'s check and its queued commands, and no other client can observe the transaction half way through. Because of that, a blocking command queued in a transaction does not wait: `BLPOP` on an empty list returns a null array, and `WAIT` returns the number of replicas that have acknowledged so far, as in Redis.

## Pub/sub

| Command | Replicated | Durable |
| --- | --- | --- |
| `SUBSCRIBE <channel> [channel ...]` | – | – |
| `UNSUBSCRIBE [channel ...]` | – | – |
| `PUBLISH <channel> <message>` | yes | – |

Subscriptions match exact channel names; there is no pattern subscription (`PSUBSCRIBE`). Empty channel names return a syntax error. A subscribed client may only issue `PING`, `SUBSCRIBE`, and `UNSUBSCRIBE`. `SUBSCRIBE` from an attached replica closes the replica's connection, which carries only the replication stream, as Redis closes a replica whose command produces a reply.

`PUBLISH` is forwarded to replicas but never written to the AOF, since it mutates no durable state.

`PUBLISH` returns the number of subscribers the message was queued for, whether or not they are reading, as in Redis. It never waits for a subscriber. A subscriber's acknowledgements and messages arrive in the order the server processed them: no message precedes the `SUBSCRIBE` acknowledgement, and a message `PUBLISH` counted the subscriber for precedes the reply to that subscriber's next request.

A subscriber that does not read is closed once 32 MiB of output is waiting for it. Subscribers and `MONITOR` clients together may have 128 MiB waiting; past that, the one with the most waiting is closed, even if it is under its own limit. This is the same in both networking modes; the default mode no longer closes a subscriber for one write that took longer than 100 ms.

## Replication

| Command | Replicated | Durable |
| --- | --- | --- |
| `REPLCONF <subcommand> <arg>` | – | – |
| `PSYNC ? -1` | – | – |
| `WAIT <numreplicas> <timeout>` | – | – |

`REPLCONF` supports the `LISTENING-PORT` and `ACK` subcommands. `GETACK` is what a master sends its replicas, which answer it on their link; sent as a command it is refused with `ERR syntax error`. `WAIT` takes a replica count and a timeout in milliseconds, both non-negative; a timeout of `0` returns the current acknowledgement count immediately (Redis waits indefinitely), and a timeout longer than about 292 years (the most a duration can hold) waits as long as that. On a password-protected master, replicas must authenticate before `REPLCONF` or `PSYNC`. `PSYNC` inside `MULTI` is refused when it is queued, with `ERR Command not allowed inside a transaction`, and `EXEC` then aborts the transaction, as in Redis. A `PSYNC` from a connection that is already a replica gets no reply and changes nothing, whatever its arguments, as in Redis. A `PSYNC` whose full resync snapshot would be larger than 512 MiB, the bulk string limit, is refused with `ERR full resync snapshot of <size> bytes exceeds the 536870912 byte limit of a bulk string`, and the connection stays a client. Redis has no such limit on its snapshot transfer.

See [Setting up replication](../guides/replication.md).

## Persistence and observability

| Command | Replicated | Durable |
| --- | --- | --- |
| `BGREWRITEAOF` | – | – |
| `INFO [default\|all\|memory\|replication\|clients\|persistence]` | – | – |
| `SLOWLOG GET [count]` | – | – |
| `SLOWLOG LEN` | – | – |
| `SLOWLOG RESET` | – | – |
| `MONITOR` | – | – |

`INFO` accepts at most one section name; an unrecognized section returns an error. A monitoring client may only issue `PING`. `MONITOR` from an attached replica is ignored, without a reply, as in Redis.

See [Observability](../guides/observability.md) and [Persistence](../guides/persistence.md).
