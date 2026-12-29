#!/usr/bin/env bash
# Disposable real Temporal with persisted development-server history; no application database.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
command -v temporal >/dev/null
command -v git >/dev/null
if [[ -z "${TLA_JAR:-}" ]]; then
  TLA_JAR=$(make -s --no-print-directory tlc-path)
  export TLA_JAR
fi
scratch="$(mktemp -d "${TMPDIR:-/tmp}/mao-temporal.XXXXXX")"
evidence="${TEMPORAL_EVIDENCE_DIR:-$scratch/evidence}"
mkdir -p "$evidence"
export TEMPORAL_EVIDENCE_DIR="$evidence"
server_pid=""
cleanup() {
  result=$?
  trap - EXIT
  if [[ -n "$server_pid" ]]; then
    kill "$server_pid" 2>/dev/null || true
    wait "$server_pid" 2>/dev/null || true
  fi
  printf 'exit=%s\n' "$result" > "$evidence/outcome.txt"
  printf '%s\n' 'Owned Temporal process stopped. No provider resources created by the wrapper.' > "$evidence/cleanup.txt"
  printf 'Evidence: %s\n' "$evidence"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
port="$(python3 - <<'PY'
import socket
with socket.socket() as s:
    s.bind(('127.0.0.1', 0))
    print(s.getsockname()[1])
PY
)"
export TEMPORAL_ADDRESS="127.0.0.1:$port"
temporal server start-dev --ip 127.0.0.1 --port "$port" --headless \
  --db-filename "$scratch/temporal.db" --log-level error > "$evidence/temporal.log" 2>&1 &
server_pid=$!
printf '%s\n' "$server_pid" > "$evidence/owned-temporal-pid.txt"
ready=false
for ((attempt=0; attempt<60; attempt++)); do
  kill -0 "$server_pid" 2>/dev/null || { printf '%s\n' 'Temporal failed to start.' >&2; exit 1; }
  if temporal operator cluster health --address "$TEMPORAL_ADDRESS" >/dev/null 2>&1; then ready=true; break; fi
  sleep 1
done
[[ "$ready" == true ]] || { printf '%s\n' 'Temporal startup timed out.' >&2; exit 1; }
printf '%s\n' 'Real disposable Temporal development server and local Git remotes. Providers and compute are simulated.' > "$evidence/scope.txt"
# Pair -run with its exact complement so new tests join the task suite by default.
# The crash tests own subprocesses and provide the traces used by replay-traces.
recovery='^Test(CombinedRecovery|DisasterRecovery|RejectedSessionCancellationAfterRestart|CancelWaitsForHiddenSessionToBecomeVisible)$'
suite=${1:-all}
tests=(go test -count=1 -race -tags=integration -timeout=20m -v)
case "$suite" in
  recovery) tests+=(-run "$recovery" ./test/durablejourney) ;;
  tasks|all)
    if [[ "$suite" == tasks ]]; then tests+=(-skip "$recovery"); fi
    tests+=(./internal/temporalexec ./internal/temporalstate ./test/durablejourney)
    ;;
  *)
    "$@" 2>&1 | tee "$evidence/test.log"
    exit 0
    ;;
esac
"${tests[@]}" 2>&1 | tee "$evidence/test.log"
if [[ "$suite" == recovery ]]; then exit 0; fi

# A fresh process must serve saved evidence even after the development server exits.
kill "$server_pid"
wait "$server_pid" || true
server_pid=""
unset TEMPORAL_ADDRESS
go test -count=1 -race -tags=integration,restore ./test/durablejourney -run '^TestRestoreArchivedTask$' -v 2>&1 | tee "$evidence/restore.log"
