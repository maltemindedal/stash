---
name: verify-stash
description: Drive Stash (Redis-compatible TCP key/value server in Go) the way a Redis client does and capture proof. It builds the server, runs go test and scripts/gate.sh, launches its own instance on a free loopback port, sends real RESP commands, and checks AOF persistence across a restart. Use before claiming a Stash change works.
---

# Verify Stash

Users touch Stash over TCP with RESP (`redis-cli` or any client). Contributors touch `go test` and `scripts/gate.sh`. This skill drives both, through one helper:

```sh
.agents/skills/verify-stash/scripts/verify.sh <doctor|build|test|gate|launch|drive|persist|event-loop|recovery|stop|cleanup|all>
```

Each step prints `PASS`/`FAIL`/`SKIP` lines and ends with `RESULT: PASS`, `RESULT: PASS with SKIP` or `RESULT: FAIL`. The exit code is 0 unless something failed. A SKIP still means that step is unverified. The test summary requires a fresh pass for each entry in `test/testdata/requirements.json`, including both networking modes on Linux and macOS for integration tests. A missing required result or skipped required subtest fails the run.

## Launch

`verify.sh launch [flags...]` builds `./cmd/stash` into the run's work dir. It then starts the server with `--host 127.0.0.1 --port 0 --dump "" --aof <work>/appendonly.aof`, from inside the work dir, so no `stash`, `dump.rdb` or `*.aof` lands in the repo. Extra flags are passed through, for example `launch --event-loop` or `launch --requirepass secret`. The server is ready when its log shows `msg="Stash listening" address=127.0.0.1:<port>` and `PING` returns `PONG`. The PID goes in `server.pid` and the address in `server.addr`. Each run has its own port and work dir, so runs never share an instance. `verify.sh stop` is the teardown.

## Doctor

`verify.sh doctor` prints the commit, Go version and module floor. It checks for Python 3, warns about a missing linter and reports whether this run's server is up. Go commands use the toolchain pinned in `scripts/gate.sh` (currently Go 1.21.13). Go may download it on first use.

## Drive

- `test` runs `go test -count=1 -json ./...`. It reports skipped tests by name and fails on cached results, test failures or no passing tests.
- `gate` runs `scripts/gate.sh` with fresh test and shuffled race results. Both `gate` and `all` fail if the gate fails, either test pass is missing, or the pinned linter (v2.13.2) is unavailable. Set `GOLANGCI_LINT` to its path if needed.
- `drive` sends `PING`, `SET verify:greeting hello`, `GET verify:greeting`, `DEL verify:counter` then `INCR verify:counter`, and an unknown command over real TCP through `scripts/resp.py <host:port> <args...>`. It asserts the replies `PONG`, `OK`, `"hello"`, `(integer) 1` (the DEL makes this hold on a rerun against the same AOF) and `(error) ERR unknown command...`.
- `persist` writes a key, stops the server, checks that the AOF file on disk contains the key, restarts on the same AOF, and requires `GET` to return the value.
- `event-loop` checks the blocking error, a successful list pop and continued service on one connection on Linux and macOS. Other systems report a skip.
- `recovery` tests torn-tail repair across two restarts and refusal of a file with corruption between complete commands. Both probes launch their own loopback servers with disposable AOF files.
- `all` runs doctor, gate (including the regular test pass), launch, drive, stop, persist, event-loop, recovery and cleanup. Use a fresh run. The binary checks can still run after a gate failure, which remains a failure.

For a one-off command, run `python3 .agents/skills/verify-stash/scripts/resp.py "$(cat <artifacts>/server.addr)" <args...>`.

Feature recipes are in [`features/README.md`](features/README.md).

## Evidence

The helper prints a fresh directory under `/tmp/stash-verify/` unless you set `STASH_VERIFY_ARTIFACTS` or export one `STASH_VERIFY_RUN=<id>` for related steps. Recorded commands have `.cmd`, `.stdout`, `.stderr` and `.exit` files. Find Go test events in `test.stdout` or the two JSON files named in `gate.stdout`. The latest manual launch writes `server.log`. The probes retain replies, server logs and AOF copies.

## Cleanup

`verify.sh cleanup` stops only the PID in this run's `server.pid` (SIGTERM, then SIGKILL after 5 s), never anything by name. It removes the work dir (binary and AOF) and keeps every artifact.
