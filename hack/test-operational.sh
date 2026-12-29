#!/usr/bin/env bash
# A deployed orchestrator and real Agent Sandbox, with fixture-only provider endpoints.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
fixture=test/operationaljourney
tools=(docker git go kind kubectl openssl python3)
case "${1:-}" in
  --workspace-only)
    MAO_OPERATIONAL_EVIDENCE=${MAO_WORKSPACE_EVIDENCE:-}
    export MAO_OPERATIONAL_NAMESPACE=research
    ;;
  "")
    tools+=(jq temporal yq)
    if [[ -z "${TLA_JAR:-}" ]]; then
      TLA_JAR=$(make -s --no-print-directory tlc-path)
      export TLA_JAR
    fi
    export MAO_OPERATIONAL_NAMESPACE=mao-journey
    ;;
  *) echo "Usage: $0 [--workspace-only]" >&2; exit 1 ;;
esac
for tool in "${tools[@]}"; do
  command -v "$tool" >/dev/null || { printf 'Missing required tool: %s\n' "$tool" >&2; exit 1; }
done
scratch="$(mktemp -d "${TMPDIR:-/tmp}/mao-ops.XXXXXX")"
cluster="$(basename "$scratch" | tr '[:upper:].' '[:lower:]-')"
evidence="${MAO_OPERATIONAL_EVIDENCE:-$(mktemp -d "${TMPDIR:-/tmp}/mao-ops-evidence.XXXXXX")}"
mkdir -p "$evidence"
MAO_OPERATIONAL_EVIDENCE="$(cd "$evidence" && pwd)"
export MAO_OPERATIONAL_EVIDENCE
evidence="$MAO_OPERATIONAL_EVIDENCE"
export KUBECONFIG="$scratch/kubeconfig"
export MAO_OPERATIONAL_CONTEXT="kind-$cluster"
export MAO_OPERATIONAL_FIXTURE_IMAGE="$cluster:fixture"
export MAO_OPERATIONAL_IMAGE="$cluster:v1"
deploy_patch="$scratch/deploy-patch.json"
k() { kubectl --context "$MAO_OPERATIONAL_CONTEXT" "$@"; }
kn() { k --namespace "$MAO_OPERATIONAL_NAMESPACE" "$@"; }
cluster_owned=false
targets=("$MAO_OPERATIONAL_FIXTURE_IMAGE")
if [[ ${1:-} != --workspace-only ]]; then
  targets+=("$MAO_OPERATIONAL_IMAGE")
fi
images=("")
cleanup() {
  local result=$? clean=true clusters
  trap - EXIT
  if [[ "$cluster_owned" == true ]]; then
    kn get deployments,pods,sandboxes,networkpolicies,pvc -o wide > "$evidence/final-resources.txt" 2>&1 || true
    kn get events --sort-by=.lastTimestamp > "$evidence/events.txt" 2>&1 || true
    kn logs deployment/mao-v1 -c orchestrator > "$evidence/orchestrator-v1.log" 2>&1 || true
    kn logs deployment/temporal > "$evidence/temporal-runtime.log" 2>&1 || true
    kn logs deployment/mao-simulator > "$evidence/simulator-runtime.log" 2>&1 || true
    kind delete cluster --name "$cluster" --kubeconfig "$KUBECONFIG" > "$evidence/cluster-cleanup.log" 2>&1 || clean=false
    if ! clusters=$(kind get clusters) || grep -Fxq "$cluster" <<< "$clusters"; then clean=false; fi
  fi
  for image in "${images[@]}"; do
    [[ -n "$image" ]] || continue
    if docker image inspect "$image" >/dev/null 2>&1; then
      docker image rm "$image" >> "$evidence/image-cleanup.log" 2>&1 || clean=false
    fi
  done
  rm -rf "$scratch"
  printf 'cleanup=%s\n' "$clean" > "$evidence/cleanup.txt"
  [[ "$clean" == true ]] || result=1
  printf 'exit=%s\n' "$result" > "$evidence/outcome.txt"
  printf 'Evidence: %s\n' "$evidence"
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf '%s\n' "$cluster" "${targets[@]}" > "$evidence/ownership.txt"
printf '%s\n' 'Real Kind, Agent Sandbox and network policy. The provider API and connector use fixture code.' > "$evidence/scope.txt"
clusters=$(kind get clusters)
if grep -Fxq "$cluster" <<< "$clusters"; then exit 1; fi
cluster_owned=true
kind create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --wait 120s \
  --image kindest/node:v1.35.0@sha256:4613778f3cfcd10e615029370f5786704559103cf27bef934597ba562b269661 > "$evidence/cluster-create.log" 2>&1
# Bare Git remotes are mounted only into the authenticated fixture server.
mkdir -p "$scratch/source" "$scratch/repositories"
printf '4\n' > "$scratch/source/answer.txt"
cat > "$scratch/source/check.sh" <<'CHECK'
#!/bin/sh
set -eu
test "$(cat answer.txt)" = 5
printf '%s\n' 'fixture arithmetic passed'
CHECK
printf '%s\n' '# Calculator' 'Run sh check.sh to verify the answer.' > "$scratch/source/README.md"
GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git -C "$scratch/source" init -q -b main
GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git -C "$scratch/source" add answer.txt check.sh README.md
GIT_CONFIG_NOSYSTEM=1 GIT_CONFIG_GLOBAL=/dev/null git -C "$scratch/source" \
  -c user.name=Fixture -c user.email=fixture@example.invalid -c commit.gpgsign=false \
  commit -qm "Defective fixture input"
git clone -q --bare "$scratch/source" "$scratch/repositories/calculator.git"
git clone -q --bare "$scratch/source" "$scratch/repositories/formatter.git"
git -C "$scratch/repositories/calculator.git" rev-parse HEAD > "$evidence/baseline-commit.txt"
docker cp "$scratch/repositories" "$cluster-control-plane:/fixture-repositories"
docker exec "$cluster-control-plane" chown -R 10001:10001 /fixture-repositories
bash hack/install-controllers.sh "$MAO_OPERATIONAL_CONTEXT" --agent-sandbox --development-network-policy > "$evidence/controllers-install.log" 2>&1

mkdir "$scratch/image"
openssl req -new -x509 -newkey rsa:2048 -nodes -days 1 -config "$fixture/TLS.cnf" \
  -keyout "$scratch/tls.key" -out "$scratch/tls.crt" > "$evidence/fixture-tls.log" 2>&1
cp "$scratch/tls.crt" "$scratch/image/fixture.crt"
for target in mao-workspace simulator; do
  package=./cmd/mao-workspace
  if [[ "$target" == simulator ]]; then package=./test/operationaljourney/simulator; fi
  CGO_ENABLED=0 GOOS=linux GOARCH="$(go env GOARCH)" go build -trimpath -o "$scratch/image/$target" "$package"
done
cp "$fixture/connector" "$scratch/image/codex.real"
cp config/workspace/start-connector "$scratch/image/codex"
cat > "$scratch/image/Dockerfile" <<'DOCKER'
FROM debian:bookworm-slim@sha256:e67eeead736ff7bbe258ef088bff683635c561b1fcfefad0806c1df4ab49ce0e
RUN apt-get update && apt-get install -y --no-install-recommends git busybox-static ca-certificates && rm -rf /var/lib/apt/lists/* \
    && ln -s /bin/busybox /usr/local/bin/httpd && ln -s /bin/busybox /usr/local/bin/wget
COPY fixture.crt /usr/local/share/ca-certificates/fixture.crt
RUN update-ca-certificates
COPY --chmod=0555 mao-workspace /usr/local/bin/mao-workspace
COPY --chmod=0555 simulator /usr/local/bin/mao-simulator
COPY --chmod=0555 codex.real /usr/local/bin/codex.real
COPY --chmod=0555 codex /usr/local/bin/codex
COPY --chmod=0555 codex.real /usr/local/bin/ant.real
COPY --chmod=0555 codex /usr/local/bin/ant
USER 10001:10001
DOCKER
for image in "${targets[@]}"; do
  if docker image inspect "$image" >/dev/null 2>&1; then
    printf 'Refusing to replace existing fixture tag: %s\n' "$image" >&2
    exit 1
  fi
done
# Record tags before building so cleanup also catches completed builds when a
# termination signal is delivered between Docker exit and the next shell line.
images=("${targets[@]}")
docker build --tag "$MAO_OPERATIONAL_FIXTURE_IMAGE" "$scratch/image" > "$evidence/fixture-image.log" 2>&1
if [[ ${1:-} != --workspace-only ]]; then
  docker build --build-arg BUILD_VERSION=v1 --tag "$MAO_OPERATIONAL_IMAGE" . > "$evidence/orchestrator-v1-build.log" 2>&1
fi
kind load docker-image "${images[@]}" --name "$cluster" > "$evidence/image-load.log" 2>&1

k create namespace "$MAO_OPERATIONAL_NAMESPACE" > "$evidence/namespace-install.log"
kn create secret tls mao-simulator-tls --cert="$scratch/tls.crt" --key="$scratch/tls.key"
sed "s|REPLACE_FIXTURE_IMAGE|$MAO_OPERATIONAL_FIXTURE_IMAGE|g" "$fixture/simulator.yaml" | kn apply -f - >> "$evidence/services-install.log"
kn rollout status deploy/mao-simulator --timeout=90s >> "$evidence/services-install.log"
if [[ ${1:-} == --workspace-only ]]; then
  read -r MAO_WORKSPACE_BASE < "$evidence/baseline-commit.txt"
  export MAO_WORKSPACE_BASE
  export MAO_WORKSPACE_KUBECONFIG="$KUBECONFIG" MAO_WORKSPACE_TEST_IMAGE="$MAO_OPERATIONAL_FIXTURE_IMAGE"
  export MAO_WORKSPACE_EVIDENCE="$evidence"
  go test -count=1 -race -tags=integration ./internal/kube -run '^TestRealWorkspaceRecovery$' -v 2>&1 | tee "$evidence/journey.log"
  exit 0
fi

printf '%s\n' 'The deployed service uses real Temporal.' >> "$evidence/scope.txt"
{
  kn apply -f config/rbac
  kn create serviceaccount managed-agent-orchestrator
  kn create rolebinding managed-agent-orchestrator-sandbox --role=managed-agent-orchestrator-sandbox --serviceaccount="$MAO_OPERATIONAL_NAMESPACE:managed-agent-orchestrator"
  kn create rolebinding managed-agent-orchestrator --role=managed-agent-orchestrator \
    --serviceaccount="$MAO_OPERATIONAL_NAMESPACE:managed-agent-orchestrator"
} >> "$evidence/namespace-install.log"

export MAO_OPERATIONAL_CA="$scratch/tls.crt"
kn create configmap fixture-ca --from-file=ca.crt="$scratch/tls.crt"
kn create secret generic fixture-git-calculator --from-literal=token=fixture-git-calculator-write
kn create secret generic fixture-git-formatter --from-literal=token=fixture-git-formatter-read
kn create secret generic openai-executor --from-literal=key=fixture-connector-key
kn create secret generic project-git --from-literal=token=fixture-git-calculator-write
kn create secret generic fixture-connector --from-literal=key=fixture-connector-key
kn create secret generic fixture-claude-environment --from-literal=key=fixture-claude-environment-key
kn create secret generic fixture-claude-standby --from-literal=key=fixture-standby-key
openssl rand -base64 32 | tr -d '\n' > "$scratch/fixture-key"
kn create secret generic mao-secrets --from-file=ORCHESTRATOR_ENCRYPTION_KEY="$scratch/fixture-key" \
  --from-literal=OPENAI_API_KEY=fixture-openai-key \
  --from-literal=FIXTURE_OPENAI_API_KEY=fixture-openai-key \
  --from-literal=FIXTURE_CLAUDE_API_KEY=fixture-claude-key \
  --from-literal=FIXTURE_CLAUDE_STANDBY_KEY=fixture-standby-key \
  --from-literal=FIXTURE_CLAUDE_ENV_KEY=fixture-claude-environment-key
cat > "$scratch/providers.json" <<'JSON'
{"accounts":[{"name":"fixture","provider":"openai","apiKeyEnv":"FIXTURE_OPENAI_API_KEY","baseURL":"https://mao-simulator:8443"},{"name":"fixture","provider":"anthropic","apiKeyEnv":"FIXTURE_CLAUDE_API_KEY","baseURL":"https://mao-simulator:8443","environmentKeys":{"fixture_self_hosted":"FIXTURE_CLAUDE_ENV_KEY","fixture_self_hosted_standby":"FIXTURE_CLAUDE_STANDBY_KEY"}}]}
JSON
jq --slurpfile example config/first-task/providers.json \
  '.accounts += ($example[0].accounts | map(.baseURL = "https://mao-simulator:8443"))' \
  "$scratch/providers.json" > "$scratch/all-providers.json"
kn create configmap mao-config --from-file=providers.json="$scratch/all-providers.json" \
  --from-literal=temporal-address=temporal:7233 --from-literal=temporal-namespace=default
cat > "$deploy_patch" <<'JSON'
[
  {"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--git-allowed-host=mao-simulator:8443"},
  {"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--git-ca-file=/fixture-tls/ca.crt"},
  {"op":"add","path":"/spec/template/spec/volumes/-","value":{"name":"fixture-ca","configMap":{"name":"fixture-ca"}}},
  {"op":"add","path":"/spec/template/spec/containers/0/volumeMounts/-","value":{"name":"fixture-ca","mountPath":"/fixture-tls","readOnly":true}},
  {"op":"add","path":"/spec/template/spec/containers/0/env/-","value":{"name":"SSL_CERT_FILE","value":"/fixture-tls/ca.crt"}}
]
JSON
kn apply -f "$fixture/services.yaml" >> "$evidence/services-install.log"
sed "s|REPLACE_FIXTURE_IMAGE|$MAO_OPERATIONAL_FIXTURE_IMAGE|g" "$fixture/catalog.yaml" | kn apply -f - >> "$evidence/catalog-install.log"
# Run the README catalog against the private simulator instead of public HTTPS.
OPENAI_AGENT_ID=fixture_first OPENAI_WORKER_IMAGE="$MAO_OPERATIONAL_FIXTURE_IMAGE" \
  EGRESS_CIDRS=192.0.2.1/32 bash config/first-task/render.sh |
  yq 'with(select(.kind == "SandboxTemplate");
    .spec.networkPolicy.egress[1] = {"to": [{"podSelector": {"matchLabels": {"app": "mao-simulator"}}}], "ports": [{"protocol": "TCP", "port": 8443}]}
  )' | kn apply -f - >> "$evidence/catalog-install.log"
kn rollout status deploy/temporal --timeout=180s >> "$evidence/services-install.log"

MAO_DEPLOY_PATCH="$deploy_patch" ./hack/deploy.sh apply --enable-sandbox "$MAO_OPERATIONAL_CONTEXT" "$MAO_OPERATIONAL_NAMESPACE" v1 "$MAO_OPERATIONAL_IMAGE" standard ReadWriteOnce > "$evidence/deploy-v1.log"
kn rollout status deploy/mao-v1 --timeout=180s >> "$evidence/deploy-v1.log"

# The journey owns a 16-minute deadline. Allow time for cleanup and diagnostics.
go test -count=1 -race -tags=integration -timeout=20m ./test/operationaljourney -v 2>&1 | tee "$evidence/journey.log"
