# Stash

## Commands

- Run `.agents/skills/verify-stash/scripts/verify.sh all` before a PR.
  Read the exit status directly. Piping to `tail` or `grep` hid gate failures
  for two commits in PR #36.
  Report failures and named skips. [The gate](scripts/gate.sh) selects the Go
  floor and checks the CI linter pin. Use [CONTRIBUTING.md](CONTRIBUTING.md)
  for focused Docker tests and benchmark evidence.
- If macOS rejects the Go 1.21 binary for a missing `LC_UUID` or invalid
  signature, use the [linker flags](.agents/skills/verify-stash/features/test-and-gate.md#gotchas).

## Gotchas

- For local runs use `go run ./cmd/stash --port 6379 --dump ""`.
  Otherwise shutdown writes `dump.rdb` here. Put AOF files in a temporary
  directory. The binary and persistence files are visible to Git.
- Use only the standard library, including tests. Keep Go 1.21 semantics
  (copy captured loop variables). A floor change needs an owner decision.
  Keep generic skills global and link repo skills into `.claude/skills/`.

## Storage and ordering

Read `internal/command/sequencer.go` and `internal/storage/shard.go` before
changing locks. Use the shard helpers for expiry, memory accounting and
locking. Declare whether writes can grow. Never retain a value or its
backing memory after a callback returns.

1. Acquire the sequencer gate, ascending write stripes, then ascending
   shards. Never wait for another request under the gate or a stripe.
2. Release shards before invoking `storage.Changes` or taking `waiters.mu`.
   Record frames before releasing stripes. Take the AOF lock and then
   the Master lock separately. Call dropped handlers after releasing the Master.
3. Route background mutations through `RunBackgroundUnit` and AOF rewrite
   snapshots through `BeginBackgroundWrite`. Otherwise deletions may miss
   propagation and WATCH invalidation.

## Connections

- All writes use `Output`. `Push` never waits for a socket. Only the executor
  calls `Reply` after releasing request locks. Pair `HoldPushes` with a
  `Reply` even when empty. Close through `Finish`.
- Lock registry or Master, then `Output.mu`, then Push budget. Never hold
  `Output.mu` across socket writes. Keep count and timing decisions in
  `Ledger` and effects in `unlock`. Update the model for new methods and run
  `go test ./internal/server/output/...`.
- Cover both networking modes with `forEachNetworkingMode`. Reject blocking
  commands in event-loop mode. Update streaming and incremental RESP decoders
  together and add `differentialSeeds`. Preserve the event-loop frame bound
  and pre-auth limits. Fail explicitly on unsupported modifiers.
- For a [new command](CONTRIBUTING.md#adding-a-command) update validation,
  propagation, handlers, storage and `docs/reference/commands.md` together.

## Review

Keep [recovery contracts](docs/architecture/recovery-contracts.md) and
`test/testdata/requirements.json` IDs stable. Coordinate sequencer, request
origin, output, persistence and CI changes with the maintainer. Give the
invariant, counterexample and compatibility impact. Review PR #36 for prior
durability, performance and security decisions.

Use behavior sentences, no `t.Parallel`, state waits and timing ratios.
Add wire tests for observable changes. Show a regression fails before
the fix. Report native macOS results for Darwin poller or Unix peer edits.

Use sentence-case imperative subjects without a type prefix or final period.
Keep pure moves separate. Explain why and how you verified it. Use the
PR template. See `docs/agents/` for triage and `CONTRIBUTING.md` for paired docs.
