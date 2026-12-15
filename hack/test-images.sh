#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
target_arch="${TARGETARCH:-$(go env GOARCH)}"
case "$target_arch" in
  amd64|arm64) ;;
  *) printf 'Unsupported TARGETARCH: %s\n' "$target_arch" >&2; exit 1 ;;
esac
openai_image="${OPENAI_WORKER_IMAGE:-mao-openai-workspace:local-$target_arch}"
anthropic_image="${ANTHROPIC_WORKER_IMAGE:-mao-anthropic-workspace:local-$target_arch}"
container=""
trap 'if [[ -n "$container" ]]; then docker rm -f "$container" >/dev/null || true; fi' EXIT

verify_worker() {
  local image="$1" connector="$2" version="$3" output uid attempt
  shift 3
  # The CLI help must show the literal environment-variable name.
  # shellcheck disable=SC2016
  case "$connector" in
    codex) bash hack/test-image-licenses.sh "$image" openai ;;
    ant) bash hack/test-image-licenses.sh "$image" anthropic ;;
  esac
  local -a runtime=(--pull never --platform "linux/$target_arch" --network none --cap-drop ALL --security-opt no-new-privileges)
  docker image inspect "$image" | jq -e --arg arch "$target_arch" '
    .[0] | .Os == "linux" and .Architecture == $arch
    and .Config.User == "10001:10001"
    and (.Config.Env | all(test("^(OPENAI_API_KEY|CODEX_API_KEY|ANTHROPIC_API_KEY|ANTHROPIC_ENVIRONMENT_KEY|ANTHROPIC_WORK_SECRET|ANTHROPIC_WORK_SECRET_FILE|MANAGED_REMOTE_URL|MANAGED_ENVIRONMENT_ID|ANTHROPIC_ENVIRONMENT_ID|ANTHROPIC_SESSION_ID|ANTHROPIC_WORK_ID|MAO_POD_UID)=") | not))
  ' >/dev/null
  if [[ "$connector" == ant ]]; then
    [[ "$(docker image inspect --format '{{.Config.StopSignal}}' "$image")" == SIGKILL ]] || return 1
  fi
  docker run --rm "${runtime[@]}" --entrypoint /bin/sh "$image" -ec '
    test "$(id -u):$(id -g)" = 10001:10001
    test "$(pwd)" = /workspace
    test "$HOME" = /home/worker
    touch "$HOME/.smoke" .smoke
    test ! -e "$HOME/.codex/auth.json"
    test ! -e "$HOME/.config/anthropic"
    test -s "$SSL_CERT_FILE"
    test -s /licenses/managed-agent-orchestrator/LICENSE
    git init -q
    python3 -m venv "$HOME/venv"
    "$HOME/venv/bin/python" -c "print(2 + 2)"
    export GOTOOLCHAIN=local
    go version
    printf "module smoke\n\ngo 1.26.12\n" > go.mod
    printf "package smoke\nfunc Value() int { return 42 }\n" > smoke.go
    printf "package smoke\nimport \"testing\"\nfunc TestValue(t *testing.T) { if Value() != 42 { t.Fatal(Value()) } }\n" > smoke_test.go
    go test -race ./...
  '
  output="$(docker run --rm "${runtime[@]}" --entrypoint "/usr/local/bin/$connector.real" "$image" --version)"
  [[ "$output" == *"$version"* ]] || return 1
  if output="$(docker run --rm "${runtime[@]}" "$image" "$@" --help 2>&1)"; then
    printf '%s started without a Pod UID\n' "$image" >&2
    return 1
  fi
  [[ "$output" == *"Sandbox identity is unavailable"* ]] || return 1

  uid="mao-smoke-$connector"
  container="$(docker run -d "${runtime[@]}" -e "MAO_POD_UID=$uid" "$image" "$@" --help)"
  # A gated --help exits immediately if the wrapper releases too early.
  [[ "$(docker inspect --format '{{.State.Running}}' "$container")" == "true" ]] || return 1
  docker logs "$container" 2>&1 | jq -sRe 'length == 0' >/dev/null
  if printf '%s\n' '{"operation":"release"}' | docker exec -i "$container" mao-workspace --root /workspace --pod-uid other-pod >/dev/null; then
    printf 'Release accepted a different Pod UID\n' >&2
    return 1
  fi
  local -a helper=(docker exec -i "$container" mao-workspace --root /workspace --pod-uid "$uid")
  printf '%s\n' '{"operation":"status"}' | "${helper[@]}" | jq -e --arg uid "$uid" '.pod_uid == $uid and .prepared != true' >/dev/null
  local commit checkouts
  commit="$(docker exec "$container" /bin/sh -ec '
    mkdir /tmp/source
    cd /tmp/source
    git init -q -b main
    printf "restored\n" > restored.txt
    git add restored.txt
    git -c user.name=Smoke -c user.email=smoke@example.invalid commit -qm fixture
    git rev-parse HEAD
  ')"
  checkouts="$(jq -nc --arg commit "$commit" \
    '{smoke:{url:"/tmp/source",base_ref:"main",base_commit:$commit,branch:"tasks/smoke/author",access:"write"}}')"
  docker exec -e "MAO_GIT_REPOSITORIES=$checkouts" "$container" mao-workspace bootstrap /workspace false
  docker exec "$container" /bin/sh -ec '
    test "$(cat /workspace/repos/smoke/restored.txt)" = restored
    test "$(git -C /workspace/repos/smoke rev-parse HEAD)" = "$1"
    test "$(git -C /workspace/repos/smoke remote get-url origin)" = /tmp/source
  ' smoke "$commit"
  printf '%s\n' '{"operation":"inspect","alias":"smoke"}' \
    | docker exec -i -e "MAO_GIT_REPOSITORIES=$checkouts" "$container" mao-workspace --root /workspace --pod-uid "$uid" \
    | jq -e --arg commit "$commit" '.commit == $commit and .failure == null' >/dev/null
  printf '%s\n' '{"operation":"release"}' | "${helper[@]}" | jq -e --arg uid "$uid" '.pod_uid == $uid and .prepared == true' >/dev/null
  for ((attempt = 0; attempt < 30; attempt++)); do
    if [[ "$(docker inspect --format '{{.State.Running}}' "$container")" == "false" ]]; then
      break
    fi
    sleep 1
  done
  [[ "$(docker inspect --format '{{.State.Status}}:{{.State.ExitCode}}' "$container")" == "exited:0" ]] || return 1
  output="$(docker logs "$container" 2>&1)"
  # The CLI help must show the literal environment-variable name.
  # shellcheck disable=SC2016
  case "$connector" in
    codex) [[ "$output" == *"--remote"* && "$output" == *"--environment-id"* ]] || return 1 ;;
    ant) [[ "$output" == *"--workdir"* && "$output" == *"--max-idle"* && "$output" == *'[$ANTHROPIC_WORK_ID]'* ]] || return 1 ;;
  esac
  docker rm "$container" >/dev/null
  container=""

  container="$(docker run -d "${runtime[@]}" -e "MAO_POD_UID=$uid" "$image" "$@" --help)"
  docker stop --time 5 "$container" >/dev/null
  if [[ "$connector" == ant ]]; then
    [[ "$(docker inspect --format '{{.State.ExitCode}}' "$container")" == "137" ]] || return 1
  else
    [[ "$(docker inspect --format '{{.State.ExitCode}}' "$container")" == "143" ]] || return 1
  fi
  docker rm "$container" >/dev/null
  container=""
  printf '%s passed offline workspace smoke tests\n' "$image"
}
verify_worker "$openai_image" codex 0.172.0-alpha.2 exec-server
verify_worker "$anthropic_image" ant 2.12.0 beta:worker run --workdir /workspace --max-idle=0
