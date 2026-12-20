# AGENTS.md

Stash is a Redis-compatible TCP key/value server built from the Go standard library alone, written to be read. A change has to keep Redis wire behavior where a command is supported and fail explicitly where it is not, keep the AOF and replicas in the order writes were applied, stay available under hostile clients, and leave the docs matching the code.

## Commands

Run `.agents/skills/verify-stash/scripts/verify.sh all` before every PR. This includes `scripts/gate.sh`. It runs the commands below on the floor toolchain, stops at the first failure and names the step, and fails on a stray `stash`, `dump.rdb` or `*.aof`. A pass is exit status 0: read `$?` or redirect the output to a file, because a pipe into `tail` or `grep` reports the pipe's last command (two PR #36 commits went in on a failed gate that way). It needs `golangci-lint` at the version `ci.yml` pins, on `PATH` or in `GOLANGCI_LINT`, and prints the install command for any other.

What it runs, from the repo root, mirroring `.github/workflows/ci.yml`:

```bash
gofmt -s -l .                        # must print nothing; fix with gofmt -s -w .
go build -o /dev/null ./cmd/stash    # CI's plain `go build ./cmd/stash` leaves a ./stash binary
go vet ./...
go test ./...
golangci-lint run                    # the version pinned in ci.yml
go test -race -shuffle=on ./...
for t in darwin/amd64 darwin/arm64 windows/amd64; do CGO_ENABLED=0 GOOS=${t%/*} GOARCH=${t#*/} go vet ./...; done
```

- CI builds, tests and races on the floor in `go.mod` (Go 1.21). `go build` on a newer toolchain accepts calls to post-1.21 standard-library APIs; `go vet` reports them and CI's floor build rejects them. The script sets `GOTOOLCHAIN=go1.21.13` (it downloads that toolchain); prefix the `go` commands you run by hand the same way.
- For focused Docker tests, use `scripts/docker-test.sh ./internal/storage -run '^TestStoreActiveEvictionReportsExpiredKeys$' -v`. It reuses compiled packages in the `stash-go-build` volume and runs tests afresh with `-count=1`. See [CONTRIBUTING.md](CONTRIBUTING.md#focused-tests-in-docker) for integration and race examples.
- No Go on the machine: run all the same checks in Docker. Use `scripts/docker-test.sh ./...` and `scripts/docker-test.sh -race -shuffle=on ./...` for the two test steps, `docker run --rm -v "$PWD":/src:ro -w /src -v stash-go-build:/go-build -e "GOCACHE=/go-build$(pwd -P)" golang:1.21.13 go vet ./...` for vet, and `docker run --rm -v "$PWD":/src:ro -w /src golangci/golangci-lint:v2.13.2 golangci-lint run` for lint. When a check could not run, say so in the commit body and the PR.
- Single test: `go test ./internal/storage -run '^TestStoreActiveEvictionReportsExpiredKeys$' -count=1 -v`. Integration tests are the `./test` package: `go test ./test -run '^TestMasterFullResyncTransfersExistingKeyspace$' -count=1 -v`.
- A failed race run prints its shuffle seed; replay it with `go test -race -shuffle=<seed> ./...`.
- Benchmarks: `scripts/bench.sh [-count N] [-threshold PCT] <base-ref> <bench-regex> <package>...` compares HEAD with the base ref (benchstat, `-count` 10 and never below 4, interleaved) and exits non-zero, naming the rows, when a benchmark is more than 5% slower at p<0.05, allocates more per op, or exists on one side only. Each `<package>` resolves from the repo root to exactly one package. Run it on a quiet machine, under a lock if the machine is shared, and paste its header into the commit body. Raise `-count` or `-threshold` only where the issue says so.
- Run the server with `go run ./cmd/stash --port 6379 --dump ""`. The default `--dump dump.rdb` writes `dump.rdb` into the working directory on graceful shutdown, and `--aof <path>` creates its file wherever it points, so keep AOF paths under a temp dir.

## Conventions

- Standard library only, in code and tests: lint (`depguard` in `.golangci.yml`) fails any import outside the standard library and this module. `go.mod` has no `require` block and there is no `go.sum`; `TestTheModuleHasNoDependencyOrToolchainOverrides` checks both. Reach for `syscall` and the standard library instead, as the epoll/kqueue pollers do (PR #36 rejected `golang.org/x/sys`).
- Write Go 1.21. Loop variables are shared across iterations even on new toolchains, so copy one before a closure or goroutine captures it, as `newSequencer` in `internal/command/sequencer.go` does. Raising the floor is its own change, decided by the owner, with no `toolchain` line.
- Generic skills are installed globally: never vendor them into `.agents/skills/` or add a `skills-lock.json` (removed twice, last in f6e2ace). `.agents/skills/` holds only skills written for this repo, today `verify-stash`, and is the canonical copy that Codex and other agents read. Claude Code loads project skills only from `.claude/skills/`, so each skill also has a relative symlink there, `.claude/skills/<name>` -> `../../.agents/skills/<name>`. A new skill needs both; `test/agent_skills_test.go` fails without the link. The per-repo settings skills read are `## Agent skills` below and `docs/agents/`.
- Unsupported input fails explicitly: an unrecognized modifier returns `ERR syntax error`. Wire errors use Redis's exact text through the `Err*` sentinels and `newRESPError` in `internal/command/executor.go`. Go errors start with their package (`"aof: ..."`, `"server: ..."`).
- Storage operations go through `readKey`, `mutateKey` (told whether the write shrinks or may grow its key), `mutateString` (INCR, SETBIT, PFADD), `replaceKey` (SET) or `deleteKeys` (DEL of several keys) in `internal/storage/shard.go`, which own locking, expiry and memory accounting. A callback keeps no reference to the value or its memory after it returns: returning internal slices and mutating shared buffers were repeat review findings.
- Before changing any lock, read the header of `internal/command/sequencer.go` and the docs of the storage primitives in `internal/storage/shard.go`. Locks are taken in the order sequencer gate, write stripes ascending, shards ascending; a write's command frames are recorded (`record.Recorder`) after the shard locks are released and before the stripes are, taking the AOF writer's lock and then the Master's (`replication.Master`), never together. Under its lock the Master pushes to each Replica's `Output`, and calls its dropped handler only after releasing it. Nothing waits for another request while holding the gate or a stripe, and no shard lock is held while calling a `storage.Changes` or taking `waiters.mu`.
- Everything a connection is sent goes through its `Output` (package `internal/server/output`, which `server` imports and which cannot import `server`): `Reply` for its own requests, `Push` for pub/sub messages, MONITOR events and a replica's stream. `Push` never waits on the socket, so it may run under the gate, the stripes, a registry's lock and the Master's. `Reply` is for the connection's own executor alone, once its request holds none of those: in the default mode it writes the Replies out once 4 KiB is waiting, and waits on the socket as `Flush` does. Locks are taken in the order registry or Master (`replication.Master`, which pushes a Replica's stream under its lock), `Output.mu`, the Push budget's; `Output.mu` is never held across a socket write, and nothing called under it takes a registry's lock or the Master's. A request that changes what is pushed to its own connection calls `HoldPushes` at that change (PSYNC inside its attach cut, through `replication.Output`), and its connection must then `Reply`, even with no values, or the held pushes never leave. The connection's own goroutine closes its connection only with `Finish`, which waits for its last Replies no longer than the peer keeps taking them. The limits on what may wait are unexported there, and so is every count: outside the package a threshold is asked for by name (`MayReadRequests`, `Status`), and a test that needs a smaller one passes `output.StallTimeout`, `output.ReplicaPushLimit` or `output.ReplyLimit` to `output.NewShared`.
- Every decision about a connection's output that depends on a count or a time is a method of the `Ledger` (`internal/server/output/internal/ledger`), which only package `output` can import: the read gate, whether the Replies are out, the Push limits and budget share, who may write and how much, the stall verdict, the Event loop's reply limit. To change a rule, change it there and run `go test ./internal/server/output/...`: `model_test.go` walks every reachable state in both networking modes and prints the shortest sequence of events that breaks a rule, and a new exported `Ledger` method fails a test until the model has a rule for it. `output.go` holds the lock and the bytes (`chain.go`) and carries out the `Ledger`'s `Effects` in one function (`unlock`). It compares no byte counts, reads its clock only to tell the `Ledger` the time, and starts no timer.
- Every feature works in both networking modes: goroutine-per-connection (default) and `--event-loop` (Linux and macOS). Event-loop commands run inline on the loop goroutine, so anything that would block returns an error there instead.
- A protocol change touches both RESP decoders: the streaming `Parser` (`internal/protocol/parser.go`, default mode) and the incremental `Decode`/`Decoder` (`decode.go`, event loop). They share `limits.go` and `grammar.go`. `internal/protocol/differential_test.go` runs both on the same bytes and fails when they disagree; its one named exception is the event loop's 512 MiB frame bound (`streamEndFrameBound`). Add a new input to `differentialSeeds`; CONTRIBUTING.md says how to fuzz it. A command allowed before AUTH must fit `UnauthenticatedLimits`.

### Adding a command

1. Register it in `commandSpecs` in `internal/command/types.go`. Set `validate` (a test requires it; handlers then skip their own arity checks). For a write, set `propagates`/`durable` and `keys`: left unset, the write is ordered against every other write. Set `shrinks` on a write that can only remove bytes (a pop, `DEL`): left unset, the write is ordered against every other write while maxmemory is set, because it may evict keys in any stripe. Set `rewriteFrame` when the logged frame must be deterministic (SET's relative EX becomes PXAT, XADD `*` becomes the generated ID).
2. Put the handler in its family file (`list.go`, `geo.go`, `hashset.go`, ..., otherwise `commands.go`) and the storage operation in `internal/storage/<kind>.go`. The handler passes `&request.effects` to every Store write as its `storage.Changes`: that invalidates `WATCH` and records the `DEL` of the keys the write evicted or swept, so a handler does neither. A mutation that can succeed without changing its key returns `errUnchanged` with its result, and the table in `internal/command/watch_test.go` gets a row for the command.
3. A blocking command is classified by name in `sequenceModeFor` (`sequencer.go`) and returns `blockingNotSupportedError` in event-loop mode, as BLPOP and WAIT do.
4. A new value kind is a type in `internal/storage/<kind>.go` that implements `kindValue`, and whose image recreates it with commands the AOF loader replays. Add its `kindID` and its name to `kindNames` in `storage/kind.go`, a fixture to the kind contract tests in `storage` (`kindFixtures` and the emptied-value table in `kind_contract_test.go`), and a key to `TestRewrittenAppendOnlyFileReplaysToTheSameKeyspace` in `aof`. The compiler enforces the rest, and INFO lists it from `storage.ValueKinds()`: add its `key_count_*` field to `docs/guides/observability.md`.
5. Add the row to `docs/reference/commands.md`; a new family also goes in README.md's feature sentence and the `internal/command` section of `docs/architecture/overview.md`.

### Tests

- Name tests as behavior sentences (`TestConnectionsThatNeverAuthenticateAreClosed`), table-driven with `t.Run`, without `t.Parallel`.
- Unit tests sit beside their package. Wire-visible behavior also gets a test in `test/`, which starts the server in process on `127.0.0.1:0` from `defaultTestConfig()` and checks hand-written Redis replies through the repo's own parser (`assertCommandResponse` in `test/integration_test.go`). Event-loop tests that need a poller carry `//go:build linux || darwin`.
- A bug fix comes with a test that fails on the old code; say so in the commit body.
- Assert timing with ratios, and wait for the state you expect before asserting on it: a wall-clock bound and an early assertion both flaked (33c9517, d762cbd).

### Commits and PRs

- Subject: imperative, sentence case, no `type:` prefix, no trailing period, stating the behavior change ("Refuse to start on an append-only file that is corrupt before its end"). Body: why, and how it was verified, citing other commits by short hash.
- One atomic commit per change, each green on its own. A pure `git mv` gets its own commit so `git log --follow` keeps history.
- Fill in `.github/pull_request_template.md`, and add what you verified and what you deliberately left out.

## Gotchas

- `stash`, `dump.rdb` and `*.aof` are not gitignored. Delete any you created before committing, so `git status --porcelain` shows only your changes.
- `server` cannot import `command`, so `server.New` builds the executor once, from `server.Services`, with the constructor it is given (`cmd/stash` adapts `command.New`), and calls it through the required `server.CommandExecutor` interface in `internal/server/executor.go`. A renamed method is a compile error, and `command.New` refuses a `Services` with a nil collaborator. Work the server does on its own initiative goes through the interface's `RunBackgroundUnit` (the expiry sweep's runner in `server.New`, the maxmemory enforcement at startup, a full resync's keyspace swap), and an AOF rewrite's snapshot through its `BeginBackgroundWrite`; a new piece of such work that removes keys outside a Background unit records no `DEL` and invalidates no `WATCH`.
- CodeQL (enabled in repo settings, not in `.github/workflows`) flags an `int64` to `int` conversion bounded by the `min` builtin as high severity. Write an explicit clamp (6db82b0).
- CI runs native macOS tests on stable Go and cross-vets Windows. After changing `internal/server/poller_darwin.go` or `internal/server/output/peer_unix.go`, report the native macOS result in the PR.

## Docs

The code is the source of truth: when docs and behavior disagree, fix the docs. Update the doc named below in the same commit as the code it describes.

- Adding or changing a command or modifier: `docs/reference/commands.md` (syntax, Replicated, Durable, deviations from Redis).
- Adding or changing a flag in `internal/config/config.go`: `docs/reference/configuration.md`.
- Changing INFO fields (`internal/command/info.go`), SLOWLOG or MONITOR output: `docs/guides/observability.md`.
- Touching `internal/aof`, `internal/rdb` or startup loading: `docs/guides/persistence.md`. The error in `internal/server/aof.go` cites its heading "Repairing a corrupt append-only file"; the test checks only the file name, so keep the two in step by hand.
- Touching replication, auth or bind behavior: `docs/guides/replication.md`, `docs/guides/securing-a-server.md`.
- Touching `internal/server`, `internal/replication`, the sequencer, or storage locking: `docs/architecture/overview.md`.
- Proposing a feature: README.md "Current boundaries" first; the gaps listed there are deliberate.
- Recovery, ordering and transaction changes: follow [Recovery contracts](docs/architecture/recovery-contracts.md) and keep the IDs in `test/testdata/requirements.json` stable.
- Durability, performance or security work: PR #36's body (`gh pr view 36`) records decisions D1 to D20, the deferred list, and "Measured and rejected (do not redo)".
- Adding a doc: give it a row in `docs/README.md`.

## Agent skills

Skills live in `.agents/skills/<name>/`, with a symlink per skill in `.claude/skills/` for Claude Code (see Conventions).

### Verification

Run `.agents/skills/verify-stash/scripts/verify.sh all` and read its exit status and named skips. It runs the mandatory `scripts/gate.sh` with fresh normal and race tests, then drives private loopback servers over RESP to check strings, event-loop blocking behavior, AOF replay and recovery. A missing linter fails the gate. Evidence goes to `/tmp/stash-verify/<run>/`.

The cross-package checks in `test/testdata/requirements.json` must pass in both fresh test runs. Keep each ID stable when renaming a test. Use `forEachNetworkingMode` for the integration entries. Coordinate changes to the sequencer, request origins, output limits, persistence format, CI or these checks with the maintainer. Explain the preserved invariant, a failing counterexample and any compatibility impact in the PR.

### Issue tracker

Issues are tracked in GitHub Issues for `maltemindedal/stash`. See `docs/agents/issue-tracker.md`.

### Triage labels

Triage uses the canonical label vocabulary: `needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`. See `docs/agents/triage-labels.md`.
