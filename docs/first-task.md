# Run your first task on Kubernetes

Ask one agent to add `FIRST_TASK.md` with a project summary and a command for
checking the code. Inspect the [request](../config/first-task/task.json) and
[single-agent workflow](../config/first-task/catalog.yaml). This workflow has
review disabled.

Start with a source checkout, Bash, [Go](../go.mod), a C compiler, Make, Git,
Python 3, the Temporal CLI, Docker, Kind, kubectl, OpenSSL, jq and yq v4.
Run the commands from the repository root.

**Keep the HTTP API private.** It has no built-in authentication. The live
example binds the local port to loopback. Put access control in front of any
shared deployment.

## Try it with simulated providers

The recovery checks use Java, curl and shasum to run the pinned TLA+ checker.

```sh
make test-operational
```

This test creates a disposable Kind cluster with real Git, Temporal and Agent
Sandbox. A script makes the edit. You need no provider credentials.

Look for `PASS` and the printed evidence directory. Open `first-task.json` for
the saved result. A separate [review scenario](developer-onboarding.md#workflow-example)
records rejected deliveries in `direct-git-review.json`. The harness removes
its cluster and test images.

## Run with a live OpenAI agent

Use the tools listed above plus Helm 4 and curl. Start a new Bash shell in
the repository root. Use a fresh Kind cluster and a disposable GitHub
repository you control.
The live task uses your provider account and can incur charges. The ten-minute
deadline sets no spending limit.

### 1. Set the inputs

Use a saved OpenAI managed agent that supports self-hosted execution. Choose
a GitHub repository with a `main` branch, README, build files and no existing
`FIRST_TASK.md`. Protect `main` and allow pushes to `tasks/*` branches.
The Git token needs read and write access to this repository only.

Put three single-line values in separate files outside the checkout, **without
trailing newlines**. Use `openai-api` for the provider API key, `openai-executor`
for the executor key, and `github-token` for the GitHub token. The worker can
read its Git credential. Use trusted repository contents.

For a restricted OpenAI application key, enable **Agents → Write**,
**Model capabilities → Responses → Write** and **List models → Read**.
The separate executor key connects the self-hosted environment. See
[session creation diagnostics](running.md#diagnose-an-openai-session-creation-failure)
if the key can read the agent but cannot start a session.

Replace the values below. Supply comma-separated HTTPS destination CIDRs
approved for `api.openai.com`, `codex-cloud-environments.chatgpt.com` and
`github.com` as resolved from the cluster. A single address from a laptop
DNS lookup can miss the address used by the worker.

```sh
export OPENAI_AGENT_ID='YOUR_SAVED_AGENT_ID'
export EGRESS_CIDRS='YOUR_APPROVED_CIDRS'
KEYS='/absolute/path/to/key-files'
REPO='https://github.com/OWNER/REPOSITORY.git'
```

### 2. Install Kubernetes resources

Keep the same shell for the remaining steps. The [installer](../hack/install-controllers.sh)
installs the pinned controllers and the two [catalog CRDs](../config/crd/bases).
The development network controller is for this fresh Kind cluster only.

```sh
set -o pipefail
umask 077
WORK=$(mktemp -d "${TMPDIR:-/tmp}/mao-demo.XXXXXXXX")
export KUBECONFIG="$WORK/kubeconfig"
CLUSTER="mao-demo-$(date +%s)"
CONTEXT="kind-$CLUSTER"
NS=first-task
kind create cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG" \
  --image kindest/node:v1.35.0@sha256:4613778f3cfcd10e615029370f5786704559103cf27bef934597ba562b269661 --wait 120s
k() { kubectl --context "$CONTEXT" --namespace "$NS" "$@"; }
bash hack/install-controllers.sh "$CONTEXT" --agent-sandbox --development-network-policy
kubectl --context "$CONTEXT" create namespace "$NS"
k apply -f test/operationaljourney/services.yaml
k rollout status deployment/temporal --timeout=180s
```

This starts a disposable Temporal development server. For a persistent
installation, follow the [Helm guide](helm-installation.md).

### 3. Build the images and install the service

Build locally so you don't need published images. The worker build also
produces the Anthropic image. Only the OpenAI worker is loaded here.

```sh
BUILD=$(git rev-parse HEAD)
IMAGE="mao-demo-service:$BUILD"
export OPENAI_WORKER_IMAGE="mao-demo-openai:$BUILD"
export ANTHROPIC_WORKER_IMAGE="mao-demo-anthropic:$BUILD"
make image BUILD_VERSION="$BUILD" IMAGE="$IMAGE"
make worker-images
kind load docker-image "$IMAGE" "$OPENAI_WORKER_IMAGE" --name "$CLUSTER"

openssl rand -base64 32 | tr -d '\n' > "$WORK/encryption-key"
k create secret generic mao-secrets \
  --from-file=ORCHESTRATOR_ENCRYPTION_KEY="$WORK/encryption-key" \
  --from-file=OPENAI_API_KEY="$KEYS/openai-api"
k create secret generic openai-executor --from-file=key="$KEYS/openai-executor"
k create secret generic project-git --from-file=token="$KEYS/github-token"
k create configmap mao-config --from-file=config/first-task/providers.json \
  --from-literal=temporal-address=temporal:7233 --from-literal=temporal-namespace=default

cat > "$WORK/values.yaml" <<YAML
sandbox: {enabled: true}
worker:
  build: "$BUILD"
  image: "$IMAGE"
  imagePullPolicy: Never
  replicas: 1
storage: {className: standard, accessMode: ReadWriteOnce, size: 10Gi}
YAML
helm install mao charts/managed-agent-orchestrator --kube-context "$CONTEXT" \
  --namespace "$NS" --values "$WORK/values.yaml" --wait --timeout 5m
```

### 4. Apply the catalog

Inspect [catalog.yaml](../config/first-task/catalog.yaml). The `Profile` points
to your native agent ID and [provider account](../config/first-task/providers.json).
Its `OrchestratorManaged` mode selects a `SandboxTemplate` and an executor
Secret. OpenAI returns the environment ID when the session starts.
The `WorkflowTemplate` selects that Profile as
the sole coordinator and sets the deadline. Applying them starts no task.

```sh
bash config/first-task/render.sh > "$WORK/catalog.yaml"
k apply --dry-run=server -f "$WORK/catalog.yaml"
k apply -f "$WORK/catalog.yaml"
k port-forward --address 127.0.0.1 svc/mao-http 18080:8080 > "$WORK/forward.log" 2>&1 &
FORWARD_PID=$!
API=http://127.0.0.1:18080
curl -fsS --retry 10 --retry-connrefused --retry-delay 1 "$API/readyz"
```

### 5. Submit and follow the task

Review the [request](../config/first-task/task.json). The following POST starts
paid work. Reuse the same key and request body if the connection drops.
HTTP 202 returns a receipt. Poll the task URL for progress.

```sh
TASKS="$API/v1/namespaces/$NS/tasks"
jq --arg url "$REPO" '.repositories.project.url = $url' \
  config/first-task/task.json > "$WORK/task.json"
curl -fsS "$TASKS" -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: first-task-001' --data-binary @"$WORK/task.json" > "$WORK/receipt.json"
TASK="$TASKS/$(jq -er .task_id "$WORK/receipt.json")"
while true; do
  curl -fsS "$TASK" > "$WORK/status.json"
  jq '{state, deadline, graph: .graph.state, reason: .graph.reason}' "$WORK/status.json"
  if jq -e '.graph.state == "closed"' "$WORK/status.json" >/dev/null; then break; fi
  sleep 5
done
```

If the agent needs input, interrupt polling with Ctrl+C and follow the
[answer instructions](http-api.md#answer-a-question-or-change-task-state).
Ctrl+C only stops the local poll. For a failed or held task, see
[troubleshooting](running.md).

To cancel an active task instead of completing it, run this optional command.
Rerun the polling loop until the graph closes, then skip to cleanup.

```sh
curl -fsS "$TASK/commands" -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: cancel-first-task-001' --data '{"kind":"cancel"}'
```

### 6. Verify the commit

Continue only after `completed` and `closed`. Use your own Git credentials to
fetch the branch. Check that the branch tip matches the saved result and
only `FIRST_TASK.md` changed since admission.

```sh
(
set -e
RESULT=$(jq -er 'select(.state=="completed" and .graph.state=="closed") | .graph.latest_result_id' "$WORK/status.json")
curl -fsS "$TASK/results/$RESULT" > "$WORK/result.json"
jq -e '.complete_task and .outcome=="success"' "$WORK/result.json"
REF=$(jq -er '.repositories.project.ref | select(startswith("refs/heads/tasks/"))' "$WORK/result.json")
SHA=$(jq -er .repositories.project.commit "$WORK/result.json")
BASE=$(jq -er .graph.repositories.project.revision "$WORK/status.json")
git init -q "$WORK/review"
git -C "$WORK/review" fetch --no-tags "$REPO" "$REF"
test "$(git -C "$WORK/review" rev-parse FETCH_HEAD)" = "$SHA"
git -C "$WORK/review" merge-base --is-ancestor "$BASE" "$SHA"
test "$(git -C "$WORK/review" diff --name-only "$BASE" "$SHA")" = FIRST_TASK.md
git -C "$WORK/review" show "$SHA:FIRST_TASK.md"
)
```

Check the proposed command against the build files before merging.

### 7. Clean up

The service closes the session and Sandbox. The Git branch stays on GitHub.
Save any local evidence you need before deleting this demo cluster and its
temporary files. Leave your original key files outside `$WORK`.

```sh
kill "$FORWARD_PID"
kind delete cluster --name "$CLUSTER" --kubeconfig "$KUBECONFIG"
[[ "$WORK" == */mao-demo.???????? ]] && rm -rf -- "$WORK"
unset KUBECONFIG
```
