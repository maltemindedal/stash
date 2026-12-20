# Recovery contracts

Stash is a single-process teaching server. The [command reference](../reference/commands.md) defines the supported RESP2 subset. The [architecture overview](overview.md) describes the packages and locking rules. This page records the decisions that matter when a change crosses a restart, a replica link or a transaction boundary.

## Decisions in the implementation

| Requirement | Decision | What would break without it |
| --- | --- | --- |
| REC-01 | Capture the increment result and its inherited deadline under the same shard lock. Send both in one existing `SET` frame with `PXAT`. Keep ordinary increments compact. | A late replay of a bare increment can create a persistent counter where a live counter expired. |
| REC-02 | Write a single `PING` when a rewrite has no live keys. Keep the existing missing or zero-byte AOF fallback for first import. | A restart with an RDB seed could undo deletion of the last key. |
| REC-03 | Apply recorded `SETBIT` and `PFADD` updates that inherited a TTL only to live expiring values. Check under the mutation lock. | A delayed change could recreate a persistent key. Logging the entire value could copy 512 MiB for a single bit. |
| REC-04 | When the first AOF command is torn, atomically install an empty image before accepting clients. | Truncation to zero could let a stale RDB seed reappear on the next restart. |
| REC-05 | Distinguish an explicit zero expiry from a missing expiry marker during RDB loading. | Treating both as persistent could copy an expired key into the AOF. |
| REC-06 | Validate the snapshot footer before publishing loaded data or seeding an AOF. | A damaged value can retain valid framing and otherwise persist across restarts. |
| REC-07 | Pause durable client writes after a withheld append until a fresh rewrite installs the image. | A later increment could succeed against memory and replay against a different value. |
| FILE-01 | Compare file identities and resolve missing destinations before replay or repair. The two snapshot flags can share a file. | Repair or shutdown could overwrite another persistence file. |
| FILE-02 | Rewrite the regular file opened through an AOF symlink. Refuse rewrites of special files. | Replacing the link could move later writes off the intended volume. |
| TX-01 | Watch every key name, including the empty string. Preserve the earliest live deadline across repeated watches and check it at `EXEC` under the exclusive gate. | An expired value may have disappeared without an observed write. |
| TX-03 | Abort the whole queue if a complete RESP frame cannot be decoded into a command inside `MULTI`. | A rejected command could leave writes on both sides executable. |
| REP-02 | Report the keys installed or removed by a full resync to local watchers before `EXEC` may run. | A replica could commit a transaction based on data from the previous keyspace. |
| REP-03 | Enforce the replica's keyspace limit before releasing the shard locks on a full resync. | A replica could serve an oversized snapshot indefinitely without another write. |
| REP-04 | Finish the latest requested full resync rewrite on graceful shutdown, including a request queued after an older snapshot. | A restart could restore the keyspace the replica just replaced. |
| REP-05 | Keep the outstanding resync visible after a failed rewrite until the latest keyspace replaces the log. | A successful append to stale history could hide the need to repair it. |
| CAP-01 | Check configured per-client transaction limits before copying arguments and discard the whole queue on overflow. | Keyspace accounting excludes queued commands. A rejected command must never leave a prefix executable. |
| QA-01 | Exercise both startup sources with a memory limit, then restart without it. Check the source fixture before starting. | Two AOF cases can pass under different labels while the RDB seed path goes untested. |
| ORD-01 | Keep write stripes held through recording after releasing shard locks. | Conflicting writes can reach the log in the opposite order to the store. |

The [requirements index](../../test/testdata/requirements.json) maps these IDs to executable tests. The verifier checks for passing results in both normal and race runs, including each available networking mode for integration cases. It cannot tell whether an assertion was weakened. Review edits to the index, verifier, CI and tests together with the affected code. Retain the ID when renaming a test.

## Trace a change from the wire to disk

REC-01 is a reference example for a command that keeps a TTL.

```text
authenticated INCR n
  -> command handler -> storage mutation (9 becomes 10, deadline D)
  -> request effects -> SET n 10 PXAT D -> AOF and replica stream
  -> integer reply 10 on success
```

The storage test controls the clock at the deadline. The command test inspects both destinations. The TCP test checks authentication, writes before expiry, waits past the deadline and restarts twice. The original counter must be absent. Incrementing a second key after expiry must start at 1 and survive the next restart.

```bash
export GOTOOLCHAIN=go1.21.13
go test -count=1 ./internal/storage -run '^TestIncrementReportsTheDeadlineOnlyWhileTheKeyIsLive$'
go test -count=1 ./internal/command -run '^TestExecutorDetailedPropagation$/^INCR'
go test -count=1 ./test -run '^TestIncrementKeepsItsOriginalDeadlineAcrossRestarts$'
```

Use a separate worktree, temporary data directory and ephemeral loopback port per task. Coordinate changes to the command table, sequencer and integration fixtures. Add a failing case first and review it against the old behavior. Run [full verification](../../CONTRIBUTING.md#verification-commands) before opening a PR. These checks cover selected histories. They do not prove crash safety or every possible interleaving.

## Restore and rollback

1. Stop writes and keep an untouched copy of the original files, flags and binary version. Work on a second copy. Startup can truncate a torn final command.
2. Choose the [authoritative file](../guides/persistence.md#understand-the-aofrdb-precedence). A legacy empty AOF alone cannot distinguish a first import from an empty rewrite. Confirm the intended state before supplying an RDB seed. Remove the seed flag after a successful import.
3. Start on isolated loopback with dumping and upstream replication disabled. Check representative values, absent keys, deadlines, collection order and startup warnings. Stop cleanly and repeat. A successful `PING` only establishes that the server answers.
4. Follow the [conditional frame rollback procedure](../guides/persistence.md#what-ttls-do-across-a-restart) when moving to an older binary. Try the previous binary on a separate copy of the rewritten log. Compare results and retain the original backup. Restoring that backup loses later writes unless they can be reconciled. A rewrite preserves the running state, including any earlier mistakes.

## Open decisions before wider use

- **Acknowledgements.** Decide whether errors must roll back in-memory writes and whether a whole transaction must survive a crash together. Today an [append failure](../guides/persistence.md#watching-for-write-failures) can follow a mutation, and a transaction logs individual commands.
- **Capacity.** Measure peak process memory, queue depth, disk backlog and service latency during slow reads, stalled disk writes, large transactions, rewrite and resync. Beyond the optional [transaction queue limits](../reference/configuration.md#transaction-queues), set byte and time limits and choose when to refuse new work before promising bounded resource use. Verify that healthy clients make progress and recovery drains the backlog.
- **Replication.** Keep [partial replication](../guides/replication.md) explicit. A stricter mode would need complete snapshots and streams, a local write policy and consistent recovery after an interrupted resync. Check actual data after reconnect before considering promotion.
- **Distribution.** Keep the Go language floor separate from the supported toolchain used for a release. Require native tests on each advertised platform, a vulnerability review, tested restore and rollback, and named release and incident owners. Review [transport and access controls](../guides/securing-a-server.md), data retention and applicable law for the intended deployment.
