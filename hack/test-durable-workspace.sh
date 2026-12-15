#!/usr/bin/env bash
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
scratch="$(mktemp -d "${TMPDIR:-/tmp}/mao-workspace.XXXXXX")"
suffix="$(basename "$scratch" | tr '[:upper:]' '[:lower:]' | tr . -)"
cluster="$suffix"
image="$suffix:fixture"
evidence="${MAO_WORKSPACE_EVIDENCE:-$(mktemp -d "${TMPDIR:-/tmp}/mao-workspace-evidence.XXXXXX")}"
mkdir -p "$evidence"
fixture=test/operationaljourney
mkdir "$scratch/image" "$scratch/source" "$scratch/repositories"
openssl req -new -x509 -newkey rsa:2048 -nodes -days 1 -config "$fixture/TLS.cnf" \
  -keyout "$scratch/tls.key" -out "$scratch/image/fixture.crt" > "$evidence/fixture-tls.log" 2>&1
printf '41\n' > "$scratch/source/value.txt"
printf '#!/bin/sh\ntest "$(cat value.txt)" = 42\n' > "$scratch/source/check.sh"
export GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null
git -C "$scratch/source" init -q -b main
git -C "$scratch/source" add value.txt check.sh
git -C "$scratch/source" -c user.name=Fixture -c user.email=fixture@example.invalid commit -qm baseline
git clone -q --bare "$scratch/source" "$scratch/repositories/calculator.git"
export MAO_WORKSPACE_BASE="$(git -C "$scratch/source" rev-parse HEAD)"
owned_cluster=false
owned_image=false
cleanup() {
  result=$?
  trap - EXIT
  clean=true
  if [[ "$owned_cluster" == true ]]; then
    kind delete cluster --name "$cluster" --kubeconfig "$scratch/kubeconfig" > "$evidence/cluster-cleanup.log" 2>&1 || clean=false
  fi
  if [[ "$owned_image" == true ]]; then docker image rm "$image" > /dev/null 2>&1 || clean=false; fi
  if [[ "$clean" == true ]]; then printf 'Owned cluster and fixture image removed.\n' > "$evidence/cleanup.txt"; else printf 'Cleanup incomplete; inspect ownership.txt.\n' > "$evidence/cleanup.txt"; result=1; fi
  rm -rf "$scratch"
  printf 'exit=%s\n' "$result" > "$evidence/outcome.txt"
  printf 'Evidence: %s\n' "$evidence"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
printf '%s\n' "$cluster" "$image" > "$evidence/ownership.txt"
CGO_ENABLED=0 GOOS=linux GOARCH="$(go env GOARCH)" go build -trimpath -o "$scratch/image/mao-workspace" ./cmd/mao-workspace
CGO_ENABLED=0 GOOS=linux GOARCH="$(go env GOARCH)" go build -trimpath -o "$scratch/image/simulator" ./test/operationaljourney/simulator
cat > "$scratch/image/codex" <<'CONNECTOR'
#!/bin/sh
set -eu
test "$1" = exec-server
touch "/tmp/native-started-$MAO_POD_UID"
exec sleep 3600
CONNECTOR
chmod 755 "$scratch/image/codex"
cp config/workspace/start-connector "$scratch/image/start-connector"
cat > "$scratch/image/Dockerfile" <<'DOCKER'
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update && apt-get install -y --no-install-recommends git busybox-static ca-certificates && rm -rf /var/lib/apt/lists/* \
    && ln -s /bin/busybox /usr/local/bin/httpd && ln -s /bin/busybox /usr/local/bin/wget
COPY fixture.crt /usr/local/share/ca-certificates/fixture.crt
RUN update-ca-certificates
COPY --chmod=0555 simulator /usr/local/bin/mao-simulator
COPY --chmod=0555 mao-workspace /usr/local/bin/mao-workspace
COPY --chmod=0555 codex /usr/local/bin/codex.real
COPY --chmod=0555 start-connector /usr/local/bin/codex
USER 10001:10001
DOCKER
docker build -t "$image" "$scratch/image" > "$evidence/image-build.log" 2>&1
owned_image=true
if kind get clusters | rg -Fxq "$cluster"; then exit 1; fi
owned_cluster=true
kind create cluster --name "$cluster" --kubeconfig "$scratch/kubeconfig" --wait 120s \
  --image kindest/node:v1.35.0@sha256:4613778f3cfcd10e615029370f5786704559103cf27bef934597ba562b269661 > "$evidence/cluster-create.log" 2>&1
kind load docker-image "$image" --name "$cluster" > "$evidence/image-load.log" 2>&1
k() { kubectl --kubeconfig "$scratch/kubeconfig" --context "kind-$cluster" "$@"; }
KUBECONFIG="$scratch/kubeconfig" bash hack/install-controllers.sh "kind-$cluster" --development-network-policy > "$evidence/controllers-install.log" 2>&1
docker cp "$scratch/repositories" "$cluster-control-plane:/fixture-repositories"
docker exec "$cluster-control-plane" chown -R 10001:10001 /fixture-repositories
k create namespace research
k -n research create secret tls mao-simulator-tls --cert="$scratch/image/fixture.crt" --key="$scratch/tls.key"
sed "s|REPLACE_FIXTURE_IMAGE|$image|g" "$fixture/simulator.yaml" | k -n research apply -f -
k -n research rollout status deployment/mao-simulator --timeout=90s
export MAO_WORKSPACE_KUBECONFIG="$scratch/kubeconfig"
export MAO_WORKSPACE_TEST_IMAGE="$image"
export MAO_WORKSPACE_EVIDENCE="$evidence"
go test -count=1 -race -tags=integration ./internal/kube -run TestRealWorkspaceRecovery -v 2>&1 | tee "$evidence/journey.log"
