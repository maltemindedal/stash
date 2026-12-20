#!/usr/bin/env bash
# Drive Stash the way a Redis client does and keep the evidence.
# Usage: verify.sh <doctor|build|test|gate|launch|drive|persist|event-loop|recovery|stop|cleanup|all>
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(git -C "$HERE" rev-parse --show-toplevel)"
umask 077
ART="${STASH_VERIFY_ARTIFACTS:-}"
if [ -z "$ART" ]; then
  mkdir -p /tmp/stash-verify || exit 1
  ART="${STASH_VERIFY_RUN:+/tmp/stash-verify/$STASH_VERIFY_RUN}"
  if [ -z "$ART" ]; then ART="$(mktemp -d /tmp/stash-verify/run.XXXXXXXX)" || exit 1; fi
fi
mkdir -p "$ART/work" || exit 1
ART="$(cd "$ART" && pwd -P)" || exit 1
WORK="$ART/work"
BIN="$WORK/stash"
cd "$ROOT" || exit 1
. scripts/pins.sh || exit 1
pins_prefix=verify
echo "artifacts: $ART"

FAILED=0
SKIPPED=0
BUILT=no

run() {
  local name="$1"; shift
  printf '%q ' "$@" > "$ART/$name.cmd"; echo >> "$ART/$name.cmd"
  "$@" > "$ART/$name.stdout" 2> "$ART/$name.stderr"
  local rc=$?
  echo "$rc" > "$ART/$name.exit"
  echo "[$name] exit=$rc  ($ART/$name.*)"
  return "$rc"
}

expect() {
  local desc="$1" file="$2" pattern="$3"
  if grep -qE -- "$pattern" "$file"; then echo "  PASS $desc"; else echo "  FAIL $desc (no /$pattern/ in $file)"; FAILED=1; fi
}

addr() { cat "$ART/server.addr" 2>/dev/null; }

# cmd <name> <arg>...: one RESP command against the running server, reply saved as <name>.stdout
cmd() { local name="$1"; shift; run "$name" python3 "$HERE/resp.py" "$(addr)" "$@" || FAILED=1; }

use_floor() {
  go_honours_gotoolchain || return 1
  GOTOOLCHAIN="$(pinned_go_toolchain)" || return 1
  export GOTOOLCHAIN
}

doctor() {
  echo "repo: $ROOT @ $(git rev-parse --short HEAD) ($(git rev-parse --abbrev-ref HEAD))"
  command -v go >/dev/null || { echo "  FAIL go not on PATH"; return 1; }
  use_floor || return 1
  go version || return 1
  echo "go.mod floor: $(sed -n 's/^go //p' go.mod)"
  command -v python3 >/dev/null && echo "  PASS python3 present (RESP client)" || { echo "  FAIL python3 missing: drive needs it"; return 1; }
  if command -v "${GOLANGCI_LINT:-golangci-lint}" >/dev/null; then
    echo "  INFO gate will check golangci-lint against $(pinned_lint_version)"
  else
    echo "  WARN golangci-lint missing: gate will fail"
  fi
  if [ -s "$ART/server.pid" ] && kill -0 "$(cat "$ART/server.pid")" 2>/dev/null; then
    echo "  PASS server from this run is up: pid $(cat "$ART/server.pid") at $(addr)"
  else
    echo "  INFO no server from this run is running"
  fi
}

ensure_build() {
  if [ "$BUILT" != yes ]; then
    if ! use_floor || ! run build go build -o "$BIN" ./cmd/stash; then
      FAILED=1
      return 1
    fi
    BUILT=yes
  fi
}

report_tests() {
  python3 "$HERE/results.py" "$1" "$ROOT/test/testdata/requirements.json"
  case $? in
    0) ;;
    3) SKIPPED=1 ;;
    *) FAILED=1 ;;
  esac
}

test_go() {
  use_floor || { FAILED=1; return; }
  # Override focused GOFLAGS just as scripts/gate.sh does for a full run.
  run test go test -count=1 -json -run=. -skip= -short=false ./... || FAILED=1
  report_tests "$ART/test.stdout"
}

gate() {
  local logs pass
  use_floor || { FAILED=1; return; }
  logs="$(mktemp -d "$ART/gate.XXXXXXXX")" || { FAILED=1; return; }
  if ! run gate env STASH_GATE_TEST_LOGS="$logs" scripts/gate.sh; then
    FAILED=1
    cat "$ART/gate.stderr" >&2
  fi
  for pass in test race; do
    if [ -f "$logs/$pass.json" ]; then
      report_tests "$logs/$pass.json"
    else
      echo "  FAIL gate did not run $pass"
      FAILED=1
    fi
  done
  expect "scripts/gate.sh exits 0" "$ART/gate.exit" "^0$"
}

# launch [extra flags...]: start our own server on a free loopback port
launch() {
  if [ -s "$ART/server.pid" ] && kill -0 "$(cat "$ART/server.pid")" 2>/dev/null; then echo "  FAIL a server from this run is already up; run stop first"; FAILED=1; return 1; fi
  ensure_build || return 1
  # Clear the previous listener before polling, even if the child starts late.
  : > "$ART/server.addr" && : > "$ART/server.log" || { FAILED=1; return 1; }
  (cd "$WORK" && exec "$BIN" --host 127.0.0.1 --port 0 --dump "" --aof "$WORK/appendonly.aof" "$@" > "$ART/server.log" 2>&1) &
  echo $! > "$ART/server.pid"
  local i
  for i in $(seq 1 50); do
    if grep -q 'msg="Stash listening"' "$ART/server.log" 2>/dev/null; then
      sed -n 's/.*msg="Stash listening" address=\([^ ]*\).*/\1/p' "$ART/server.log" | head -1 > "$ART/server.addr"
      break
    fi
    sleep 0.1
  done
  if [ -s "$ART/server.addr" ] && [ "$(python3 "$HERE/resp.py" "$(addr)" PING 2>/dev/null)" = PONG ]; then
    echo "  PASS server ready at $(addr) (pid $(cat "$ART/server.pid"), PING -> PONG)"
  else
    echo "  FAIL server not ready (see $ART/server.log)"; FAILED=1; stop; return 1
  fi
}

stop() {
  [ -s "$ART/server.pid" ] || return 0
  local pid; pid="$(cat "$ART/server.pid")"
  kill "$pid" 2>/dev/null
  local i; for i in $(seq 1 50); do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
  kill -0 "$pid" 2>/dev/null && kill -9 "$pid" 2>/dev/null
  rm -f "$ART/server.pid" "$ART/server.addr"
  echo "  stopped pid $pid"
}

drive() {
  [ -s "$ART/server.addr" ] || { echo "  FAIL no server; run launch first"; FAILED=1; return; }
  cmd ping PING; expect "PING replies PONG" "$ART/ping.stdout" "^PONG$"
  cmd set SET verify:greeting hello; expect "SET replies OK" "$ART/set.stdout" "^OK$"
  cmd get GET verify:greeting; expect "GET returns the stored value" "$ART/get.stdout" '^"hello"$'
  cmd incr-reset DEL verify:counter; expect "DEL of the counter replies with an integer" "$ART/incr-reset.stdout" '^\(integer\) [01]$'
  cmd incr INCR verify:counter; expect "INCR on a just-deleted key returns 1" "$ART/incr.stdout" '^\(integer\) 1$'
  cmd unknown NOSUCHCOMMAND; expect "unknown command is an explicit error" "$ART/unknown.stdout" "^\(error\) ERR unknown command"
}

persist() {
  [ -s "$ART/server.addr" ] || launch || return
  cmd persist-set SET verify:durable kept; expect "SET before restart replies OK" "$ART/persist-set.stdout" "^OK$"
  stop
  cp "$WORK/appendonly.aof" "$ART/appendonly.aof.copy" || FAILED=1
  expect "AOF on disk records the SET" "$WORK/appendonly.aof" "verify:durable"
  launch || return
  cmd persist-get GET verify:durable; expect "GET after restart returns the AOF value" "$ART/persist-get.stdout" '^"kept"$'
  stop
}

probe() {
  if [ "$1" = event-loop ]; then
    case "$(uname -s)" in
      Darwin|Linux) ;;
      *) echo "  SKIP event-loop: no native poller"; SKIPPED=1; return ;;
    esac
  fi
  ensure_build || return 1
  if run "$1" python3 -B "$HERE/probe.py" "$1" "$BIN" "$ART"; then
    cat "$ART/$1.stdout"
  else
    FAILED=1
    cat "$ART/$1.stderr" >&2
  fi
}

cleanup() {
  stop
  rm -rf "$WORK"
  echo "cleanup done; evidence kept in $ART"
}

STEP="${1:-}"
case "$STEP" in
  doctor) doctor || FAILED=1 ;;
  build) ensure_build ;;
  test) test_go ;;
  gate) gate ;;
  launch) shift; launch "$@" ;;
  drive) drive ;;
  persist) persist ;;
  event-loop|recovery) probe "$STEP" ;;
  stop) stop ;;
  cleanup) cleanup ;;
  all)
    if doctor && [ ! -s "$ART/server.pid" ]; then
      trap cleanup EXIT
      trap 'exit 130' INT TERM
      gate
      if ensure_build; then
        launch && { drive; stop; persist; }
        probe event-loop
        probe recovery
      fi
      cleanup
      trap - EXIT
    else
      FAILED=1
      echo "  FAIL check prerequisites and use a run without a server"
    fi ;;
  *) sed -n '2,3p' "$0"; exit 2 ;;
esac
if [ "$FAILED" != 0 ]; then echo "RESULT: FAIL ($STEP)"; elif [ "$SKIPPED" != 0 ]; then echo "RESULT: PASS with SKIP ($STEP): skipped steps are unverified"; else echo "RESULT: PASS ($STEP)"; fi
exit "$FAILED"
