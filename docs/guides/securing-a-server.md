# Securing a server

By default, Stash binds to loopback and has no password. Configure authentication before making the server reachable from another machine.

## The default binding

`--host` defaults to `127.0.0.1`, so a server started with no flags accepts connections only from the local machine. Stash has no authentication until you set `--requirepass`. Binding a public interface without a password would expose the datastore without authentication, so Stash refuses to start in that configuration unless you pass `--allow-open-bind`. With the flag it starts and logs a warning.

## Require a password

Set `--requirepass` and clients must authenticate before issuing commands:

```bash
go run ./cmd/stash --port 6379 --requirepass "$STASH_PASSWORD"
```

```
127.0.0.1:6379> GET key
(error) NOAUTH Authentication required.
127.0.0.1:6379> AUTH secret
OK
127.0.0.1:6379> GET key
(nil)
```

`AUTH` takes exactly one argument, the password. Stash has no usernames or ACLs.

A password on the command line is visible to every local user in the process list (`ps`). Keep it out of there by reading it from a file, mode `0600` and owned by the user that runs Stash:

```bash
go run ./cmd/stash --requirepass-file /etc/stash/password
```

For a replica, use `--masterauth-file` the same way. Startup fails if the file is empty or unreadable, and if you give both `--requirepass` and `--requirepass-file`.

Unauthenticated clients may still issue `PING`. Every other command, including the replication handshake, requires authentication first. It is refused before the server orders it against other clients' requests, so a client without the password cannot make them wait, not even by sending `EXEC`, which runs with every other request held back.

Authentication fails closed. Whether a client may run a command is decided by its own connection's Client state alone: on a server started with `--requirepass` every connection starts unauthenticated, and only a successful `AUTH` on that connection changes that. Should the password not reach the code that checks `AUTH`, clients are locked out (`AUTH` answers that no password is configured) rather than let in, and a client request that arrives without its Client state is refused. Besides a client's `AUTH` and `PING`, only two kinds of request run without authenticating: the writes a replica receives from its master and the commands replayed from the append-only file at startup, because they come from no client. One of those that carries a client's state is refused rather than let it borrow their rights.

Until a client authenticates it is also held to small frames, the same limits Redis applies: an array of at most 10 elements and a bulk string of at most 16 KiB. Anything larger is answered with one protocol error and the connection is closed, before the server has read the rest of the frame, so someone who can reach the port cannot make it buffer large requests. `AUTH` and `PING` fit easily. The limits end once the client authenticates, and apply only when `--requirepass` is set; the frame that follows an `AUTH` in the same pipeline is judged after the `AUTH` has run.

A client also has a limited time to authenticate. With `--requirepass` set, a connection that has not sent a successful `AUTH` within `--auth-timeout` (30 seconds by default) is closed, including one that is half way through sending its `AUTH`; `--auth-timeout 0` turns this off. Once a client has authenticated, an idle connection is left alone.

## Bind another interface

Only after setting a password:

```bash
go run ./cmd/stash --host 0.0.0.0 --port 6379 --requirepass "$STASH_PASSWORD"
```

An empty `--host` also binds all interfaces. Without `--requirepass` these addresses are refused (see [`--allow-open-bind`](../reference/configuration.md#--allow-open-bind)); a hostname counts as loopback only if it resolves to a loopback address.

## Authenticate replicas

The snapshot CRC64 detects accidental corruption. It cannot authenticate the master, and a sender can disable checking with a zero footer. Keep replication on a trusted network.

A replica of a protected master needs `--masterauth` (or `--masterauth-file`) to complete its handshake:

```bash
go run ./cmd/stash --port 6380 --replicaof 127.0.0.1:6379 --masterauth "$STASH_PASSWORD"
```

See [Setting up replication](replication.md).

## Cap concurrent connections

`--maxclients` bounds concurrent client connections and defaults to `10000`. Setting it to `0` removes the limit.

```bash
go run ./cmd/stash --maxclients 1000
```

## Memory held for slow subscribers

A client that subscribes to a channel or runs `MONITOR` and then stops reading makes the server queue what is pushed to it. In both networking modes the server holds at most 32 MiB for one such client and 128 MiB for all of them together, and closes the client with the most waiting when either is passed. A replica is held to 256 MiB of its own, outside the 128 MiB. Budget for up to 128 MiB of memory beyond the data set when untrusted clients can subscribe. The limits are not configurable.

Replies to a client's own requests are not counted unless that client also receives pushed messages. A client that does not read its replies stops having its requests read once 1 MiB of them is waiting.

A client that has sent its last request, because it shut its sending side or sent a frame that cannot be parsed, is sent the replies that are still queued and then closed. In the default mode the server waits for such a client only while it takes them: one whose socket takes nothing for 30 seconds is closed, so a client that stops reading cannot hold a connection and its goroutine until the server shuts down. In `--event-loop` mode a connection that is closing is kept until its peer has taken everything queued for it, or a limit on pushed output or shutdown closes it.

## File permissions

The append-only file and snapshots are created with mode `0600`. Parent directories that Stash has to create for them get `0750`, subject to the process umask; directories that already exist are left as they are.

## What the slowlog stores

`SLOWLOG` and `MONITOR` redact `AUTH` arguments, so passwords do not appear in the slow query log or in a monitor stream, including for failed attempts. `MONITOR` shows other command arguments verbatim; `SLOWLOG` shows the first 128 bytes of each of the first 31 tokens (the command name counts as one). Any other secret passed as an argument can appear in `SLOWLOG GET` output and `MONITOR` streams.

## Keep data in one trust domain

Use separate processes, private directories and network access controls for clients that cannot trust each other. Key prefixes provide no isolation. A client with the shared password can read all keys, monitor other clients and request a replication snapshot. Protect both ends of a replication link.

Treat AOFs, snapshots, backups and diagnostic output as sensitive data. Limit directory access to the service account and use encrypted storage if needed. Only load trusted files. AOF replay executes commands without a client login. Deleting a key does not erase its earlier values from log history or backups. Decide how long to keep copies and test recovery in isolation before storing real data.

Set connection and process limits outside Stash as well as configuring `--maxclients`. The `--maxmemory` setting accounts for keys. Set [transaction queue limits](../reference/configuration.md#transaction-queues) separately. Multiply the byte budget by the number of clients that can queue commands concurrently. Leave room for request buffers, replies, pending writes on a failing disk and snapshots. A replica decodes the full incoming snapshot alongside the old keyspace before applying its memory limit.

## Known limitations

These are properties of the current implementation, not configuration mistakes:

- **No TLS.** All traffic, including `AUTH` passwords, crosses the network in plaintext. Run Stash on a trusted network or behind a TLS-terminating proxy.
- **No ACLs or users.** A single shared password grants full command access.
- **No rename-command or command-level restrictions.** Any authenticated client can issue any implemented command, including `MONITOR` and `BGREWRITEAOF`.

## Related

- [Configuration reference](../reference/configuration.md)
- [Observability](observability.md) explains what `MONITOR` and `SLOWLOG` expose.

## Reporting a vulnerability

See [`SECURITY.md`](../../SECURITY.md) for how to report a vulnerability privately.
