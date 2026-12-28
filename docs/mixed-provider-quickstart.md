# Run OpenAI and Claude on one Git task

An OpenAI coordinator asks Claude to compare two rows of fictional bicycle
sales. Claude pushes `BRIEF.md`. OpenAI fetches that commit in a separate
Sandbox, runs the test and approves it before returning the brief.

[Workflow](../config/mixed-provider/workflow.yaml) · [Task request](../config/mixed-provider/task.json) · [Input files](../config/mixed-provider/fixture)

On 21 December 2026, GPT-6.1 Sol and Claude Haiku 5.5 completed this workflow
in 136 seconds on Kind. The task reached `completed`, the graph closed and both
saved results survived a service restart. That run used a temporary HTTPS Git
server inside the cluster. This walkthrough uses a disposable GitHub repository
so you can use the default worker images and inspect the branch afterward.

**The submission in step 4 starts paid work on both accounts.** The ten-minute
timeout sets no spending limit. Keep the HTTP API private.

## 1. Prepare the inputs

Use a source checkout, a new Bash shell and the [first-task prerequisites](first-task.md).
Run all commands from the repository root in that shell. You need:

- A saved OpenAI coordinator and a saved Claude agent with shell and Git access.
  Both must support self-hosted execution. The orchestrator adds the workflow tools.
- A dedicated Claude self-hosted environment with no other worker polling its
  queue. Generate its key in the [Claude Console](https://platform.claude.com/docs/en/managed-agents/self-hosted-sandboxes).
- Five single-line files outside the checkout, without trailing newlines.
  Use `openai-api` and `openai-executor` with the [required permissions](first-task.md#1-set-the-inputs),
  `anthropic-api`, `anthropic-environment` and `github-token`.
  Limit the Git token to this disposable repository. Both workers can read it.
- An empty GitHub repository. Use your own Git credentials to push the initial
  branch and fetch the result. Keep tokens out of URLs.

Replace these values. Each comma-separated CIDR list must allow the addresses
used by the cluster for GitHub and that worker's provider. Include
`api.openai.com` and `codex-cloud-environments.chatgpt.com` for OpenAI and
`api.anthropic.com` for Claude.

```sh
EXAMPLE=config/mixed-provider
KEYS=/absolute/path/to/key-files
REPO=https://github.com/OWNER/REPOSITORY.git
export OPENAI_AGENT_ID='YOUR_OPENAI_AGENT_ID'
export ANTHROPIC_AGENT_ID='YOUR_CLAUDE_AGENT_ID'
export ANTHROPIC_ENVIRONMENT_ID='YOUR_SELF_HOSTED_ENVIRONMENT_ID'
export OPENAI_EGRESS_CIDRS='YOUR_OPENAI_AND_GITHUB_CIDRS'
export ANTHROPIC_EGRESS_CIDRS='YOUR_CLAUDE_AND_GITHUB_CIDRS'
```

## 2. Start Kind and seed the repository

Run **only [step 2 of the first-task guide](first-task.md#2-install-kubernetes-resources)**.
It creates a fresh cluster, installs Agent Sandbox and the two catalog
CRDs, and starts Temporal. Both Profiles use `OrchestratorManaged` compute.
Only the orchestrator polls the Anthropic environment queue.
It also sets `WORK`, `CLUSTER`, `CONTEXT`, `NS` and the `k` helper used below.

```sh
git init -q -b main "$WORK/input"
cp "$EXAMPLE"/fixture/{README.md,data.csv,check.sh} "$WORK/input/"
git -C "$WORK/input" add README.md data.csv check.sh
git -C "$WORK/input" commit -m 'Add fictional bicycle sales'
git -C "$WORK/input" push "$REPO" HEAD:refs/heads/main
```

Protect `main` and allow pushes to `tasks/*`. The workflow uses `calculator`
as the repository alias, so both checkouts appear at `repos/calculator`.

## 3. Install both workers and the workflow

The [renderer](../config/mixed-provider/render.sh) fills in the
[provider accounts](../config/mixed-provider/providers.json) and
[catalog](../config/mixed-provider/catalog.yaml). It reuses the first-task
Sandbox layout with a separate image and network policy for each provider.

```sh
BUILD=$(git rev-parse HEAD)
IMAGE="mao-demo-service:$BUILD"
export OPENAI_WORKER_IMAGE="mao-demo-openai:$BUILD"
export ANTHROPIC_WORKER_IMAGE="mao-demo-claude:$BUILD"
make image BUILD_VERSION="$BUILD" IMAGE="$IMAGE"
make worker-images
kind load docker-image "$IMAGE" "$OPENAI_WORKER_IMAGE" "$ANTHROPIC_WORKER_IMAGE" --name "$CLUSTER"

bash "$EXAMPLE/render.sh" providers > "$WORK/providers.json"
bash "$EXAMPLE/render.sh" catalog > "$WORK/catalog.yaml"
k apply --dry-run=server -f "$WORK/catalog.yaml" -f "$EXAMPLE/workflow.yaml"
k apply -f "$WORK/catalog.yaml" -f "$EXAMPLE/workflow.yaml"
k create configmap mao-config --from-file="$WORK/providers.json" \
  --from-literal=temporal-address=temporal:7233 --from-literal=temporal-namespace=default
openssl rand -base64 32 | tr -d '\n' > "$WORK/encryption-key"
k create secret generic mao-secrets \
  --from-file=ORCHESTRATOR_ENCRYPTION_KEY="$WORK/encryption-key" \
  --from-file=OPENAI_API_KEY="$KEYS/openai-api" \
  --from-file=ANTHROPIC_API_KEY="$KEYS/anthropic-api" \
  --from-file=ANTHROPIC_ENVIRONMENT_KEY="$KEYS/anthropic-environment"
k create secret generic openai-executor --from-file=key="$KEYS/openai-executor"
k create secret generic claude-environment --from-file=key="$KEYS/anthropic-environment"
k create secret generic fixture-git-calculator --from-file=token="$KEYS/github-token"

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
k port-forward --address 127.0.0.1 svc/mao-http 18080:8080 > "$WORK/forward.log" 2>&1 &
FORWARD_PID=$!
API=http://127.0.0.1:18080
curl -fsS --retry 10 --retry-connrefused --retry-delay 1 "$API/readyz"
```

## 4. Submit once and follow the task

Review the workflow and request first. If the connection drops, reuse the
same idempotency key and request body. HTTP 202 confirms admission.

```sh
TASKS="$API/v1/namespaces/$NS/tasks"
jq --arg url "$REPO" '.repositories.calculator.url = $url' \
  "$EXAMPLE/task.json" > "$WORK/task.json"
curl -fsS "$TASKS" -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: market-git-001' --data-binary @"$WORK/task.json" > "$WORK/receipt.json"
TASK="$TASKS/$(jq -er .task_id "$WORK/receipt.json")"
while curl -fsS "$TASK" > "$WORK/status.json"; do
  jq '{state, graph: .graph.state, members: [.graph.members[] | {role,state,reason,create_failure}]}' "$WORK/status.json"
  jq -e '.graph.state == "closed" or .state == "blocked" or any(.graph.members[]; .state == "held")' "$WORK/status.json" >/dev/null && break
  sleep 5
done
```

For questions or cancellation, use the [task commands](http-api.md#answer-a-question-or-change-task-state).
Stopping the poll leaves the task running. If a member is held,
[check the failure and cleanup status](running.md#diagnose-an-openai-session-creation-failure)
before deleting anything.

## 5. Verify the delivery and clean up

Continue only after `completed` and `closed`. Check the approval, result
reference, remote branch and changed files. Run the original test from the
source checkout against the delivered report.

```sh
(
set -eu
STATUS="$WORK/status.json"
RESULT=$(jq -er 'select(.state=="completed" and .graph.state=="closed") | .graph.latest_result_id' "$STATUS")
curl -fsS "$TASK/results/$RESULT" > "$WORK/final.json"
FINDINGS=$(jq -er '.graph.members[] | select(.work_key=="comparison" and .outcome=="success") | .result_id' "$STATUS")
curl -fsS "$TASK/results/$FINDINGS" > "$WORK/findings.json"
jq -e --arg id "$FINDINGS" --slurpfile research "$WORK/findings.json" '
  .complete_task and .outcome=="success" and (.references | index($id) != null)
  and .repositories.calculator == $research[0].repositories.calculator
' "$WORK/final.json"
jq -e --arg id "$FINDINGS" '[.reviews[] | select(.result_id==$id)] | last | .approved and .member_id!=.author_member_id' "$STATUS"
REF=$(jq -er '.repositories.calculator.ref | select(startswith("refs/heads/tasks/"))' "$WORK/final.json")
SHA=$(jq -er .repositories.calculator.commit "$WORK/final.json")
BASE=$(jq -er .graph.repositories.calculator.revision "$STATUS")
git init -q "$WORK/review"
git -C "$WORK/review" fetch --no-tags "$REPO" "$REF"
test "$(git -C "$WORK/review" rev-parse FETCH_HEAD)" = "$SHA"
git -C "$WORK/review" merge-base --is-ancestor "$BASE" "$SHA"
test "$(git -C "$WORK/review" diff --name-only "$BASE" "$SHA")" = BRIEF.md
git -C "$WORK/review" show "$SHA:BRIEF.md" > "$WORK/BRIEF.md"
cp "$EXAMPLE/fixture/check.sh" "$WORK/check.sh"
(cd "$WORK" && sh check.sh)
jq -r '.outputs[] | select(.name=="brief") | .content' "$WORK/final.json"
)
```

Expect Sweden 120, Germany 185 and a difference of 65 units. Save the results
you need, then [remove the disposable cluster](first-task.md#7-clean-up).
The task branch remains on GitHub. Nothing merges it into `main`.
