#!/usr/bin/env bash
# Disposable real Kubernetes/Temporal installation; provider calls are simulated.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
for tool in docker go git helm kind kubectl python3 openssl temporal jq yq; do
  command -v "$tool" >/dev/null || { echo "Missing required tool: $tool" >&2; exit 1; }
done
scratch=$(mktemp -d "${TMPDIR:-/tmp}/mao-chart.XXXXXX")
cluster=$(basename "$scratch" | tr '[:upper:].' '[:lower:]-')
evidence=${MAO_CHART_EVIDENCE:-$(mktemp -d "${TMPDIR:-/tmp}/mao-chart-evidence.XXXXXX")}
mkdir -p "$evidence"
evidence=$(cd "$evidence" && pwd)
export KUBECONFIG="$scratch/kubeconfig"
export MAO_CHART_CONTEXT="kind-$cluster" MAO_CHART_NAMESPACE=chart-test MAO_CHART_EVIDENCE="$evidence"
export MAO_CHART_IMAGE_V1="$cluster:v1" MAO_CHART_IMAGE_V2="$cluster:v2" MAO_CHART_SIM_IMAGE="$cluster:sim"
owned=false
images=("")
cleanup() {
  result=$?
  trap - EXIT
  clean=true
  if [[ "$owned" == true ]]; then
    kubectl --context "$MAO_CHART_CONTEXT" -n chart-test get pods,deployments,pvc -o wide > "$evidence/final-resources.txt" 2>&1 || true
    kubectl --context "$MAO_CHART_CONTEXT" -n chart-test get events --sort-by=.lastTimestamp > "$evidence/events.txt" 2>&1 || true
    for build in v1 v2; do
      for container in orchestrator provider; do
        kubectl --context "$MAO_CHART_CONTEXT" -n chart-test logs "deployment/mao-$build" -c "$container" > "$evidence/$build-$container.log" 2>&1 || true
      done
    done
    kubectl --context "$MAO_CHART_CONTEXT" -n chart-test logs deployment/temporal > "$evidence/temporal-runtime.log" 2>&1 || true
    kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG" > "$evidence/cluster-cleanup.log" 2>&1 || clean=false
    if kind get clusters 2>/dev/null | grep -Fx "$cluster" >/dev/null; then clean=false; fi
  fi
  for image in "${images[@]}"; do
    [[ -n "$image" ]] || continue
    if docker image inspect "$image" >/dev/null 2>&1; then
      docker image rm "$image" >> "$evidence/image-cleanup.log" 2>&1 || clean=false
    fi
  done
  rm -rf "$scratch"
  [[ "$clean" == true ]] || result=1
  printf 'cleanup=%s\nexit=%s\n' "$clean" "$result" > "$evidence/outcome.txt"
  printf 'Evidence: %s\n' "$evidence"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
if kind get clusters 2>/dev/null | grep -Fx "$cluster" >/dev/null; then exit 1; fi
owned=true
kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --wait 120s \
  --image kindest/node:v1.35.0@sha256:4613778f3cfcd10e615029370f5786704559103cf27bef934597ba562b269661 > "$evidence/cluster.log" 2>&1
bash hack/install-controllers.sh "$MAO_CHART_CONTEXT" --development-network-policy > "$evidence/controllers.log" 2>&1
# Reapplying the same pinned install must be safe and ready.
bash hack/install-controllers.sh "$MAO_CHART_CONTEXT" --development-network-policy > "$evidence/controllers-repeat.log" 2>&1
k() { kubectl --context "$MAO_CHART_CONTEXT" -n chart-test "$@"; }
kubectl --context "$MAO_CHART_CONTEXT" create namespace chart-test
k apply -f test/operationaljourney/services.yaml > "$evidence/temporal.log"
k rollout status deploy/temporal --timeout=180s >> "$evidence/temporal.log"
mkdir "$scratch/image"
openssl req -new -x509 -newkey rsa:2048 -nodes -days 1 -config test/operationaljourney/TLS.cnf \
  -keyout "$scratch/tls.key" -out "$scratch/tls.crt" > "$evidence/tls.log" 2>&1
CGO_ENABLED=0 GOOS=linux GOARCH="$(go env GOARCH)" go build -trimpath \
  -o "$scratch/image/simulator" ./test/operationaljourney/simulator
cat > "$scratch/image/Dockerfile" <<'DOCKER'
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update && apt-get install -y --no-install-recommends git ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --chmod=0555 simulator /simulator
USER 65532:65532
ENTRYPOINT ["/simulator"]
DOCKER
for image in "$MAO_CHART_IMAGE_V1" "$MAO_CHART_IMAGE_V2" "$MAO_CHART_SIM_IMAGE"; do
  if docker image inspect "$image" >/dev/null 2>&1; then echo 'Image tag already exists' >&2; exit 1; fi
done
images=("$MAO_CHART_IMAGE_V1" "$MAO_CHART_IMAGE_V2" "$MAO_CHART_SIM_IMAGE")
for build in v1 v2; do
  docker build --build-arg "BUILD_VERSION=$build" -t "$cluster:$build" . > "$evidence/build-$build.log" 2>&1
done
docker build -t "$MAO_CHART_SIM_IMAGE" "$scratch/image" > "$evidence/build-simulator.log" 2>&1
kind load docker-image "${images[@]}" --name "$cluster" > "$evidence/images-load.log" 2>&1
k create secret tls fixture-tls --cert="$scratch/tls.crt" --key="$scratch/tls.key"
openssl rand -base64 32 | tr -d '\n' > "$scratch/key"
k create secret generic mao-secrets --from-file=ORCHESTRATOR_ENCRYPTION_KEY="$scratch/key" --from-literal=FIXTURE_KEY=fixture-openai-key
printf '%s\n' '{"accounts":[{"name":"fixture","provider":"openai","apiKeyEnv":"FIXTURE_KEY","baseURL":"https://localhost:8443"}]}' > "$scratch/providers.json"
k create configmap mao-config --from-file=providers.json="$scratch/providers.json" \
  --from-literal=temporal-address=temporal:7233 --from-literal=temporal-namespace=default
export MAO_CHART_CA="$scratch/tls.crt"
if [[ -z "${MAO_CHART_PACKAGE:-}" ]]; then
  helm package charts/managed-agent-orchestrator --destination "$scratch" > "$evidence/package.log"
  export MAO_CHART_PACKAGE="$scratch/managed-agent-orchestrator-0.1.0-alpha.1.tgz"
else
  [[ -f "$MAO_CHART_PACKAGE" ]] || { echo 'Chart package not found.' >&2; exit 1; }
fi
shasum -a 256 "$MAO_CHART_PACKAGE" > "$evidence/package-sha256.txt"
python3 -B test/chartjourney/run.py 2>&1 | tee "$evidence/journey.log"
