# Task HTTP API

Connect to the private API through your deployment's access layer. The service
accepts task routes only under its configured namespace. Request and response
schemas are in [OpenAPI](../api/openapi.yaml).

Use the same task URL across provider switches. Follow each member’s
`execution_id`, `prior_executions` and optional `checkpoint` to see which
attempt received the work. [Recovery permissions](recovery.md) come from
the saved WorkflowTemplate. A caller cannot select a backup via HTTP.

## Submit a task

Use your installation namespace and the name of an installed WorkflowTemplate.
Configure the native agents and Profiles first; provide the goal and repository
access for the task. The values below are placeholders to replace.

```sh
TASKS_URL=http://127.0.0.1:8080/v1/namespaces/research/tasks
curl -fsS http://127.0.0.1:8080/readyz

RECEIPT=$(curl -fsS "$TASKS_URL" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: code-example-001' \
  --data-binary '{
    "workflow": "your-workflow",
    "goal": "Fix duplicate order creation on webhook retries",
    "checkout": [],
    "repositories": {
      "orders": {
        "url": "https://github.com/example-org/orders.git",
        "ref": "refs/heads/main",
        "access": "write",
        "credential_ref": {"name": "orders-git", "key": "token"}
      }
    },
    "acceptance": ["Reproduce the reported issue", "Independently verify the pushed fix"]
  }')
TASK_ID=$(printf '%s\n' "$RECEIPT" | jq -er '.task_id')
TASK_URL="$TASKS_URL/$TASK_ID"
```

HTTP 202 returns an immutable receipt for saved intent. A retry with the same
key and equivalent accepted content returns that receipt, even if the catalog
changed. A changed request under the same key returns 409. If the HTTP outcome
is uncertain, retry using that same key and body. Send a new key for a separate
task. Keys are 1–128 printable non-space ASCII characters. Command keys starting
with `system/` are reserved.

For work that spans repositories, include each alias in the same request.
The HTTP request body limit is 64 KiB.

```json
{
  "workflow": "your-workflow",
  "goal": "Update the orders API and its client together",
  "checkout": [],
  "repositories": {
    "orders": {
      "url": "https://github.com/example-org/orders.git",
      "ref": "refs/heads/main",
      "access": "write",
      "credential_ref": {"name": "orders-git", "key": "token"}
    },
    "client": {
      "url": "https://github.com/example-org/orders-client.git",
      "ref": "refs/heads/main",
      "access": "write",
      "credential_ref": {"name": "client-git", "key": "token"}
    }
  },
  "work_board": {"repository": "orders", "path": ".tasks/api-client-update"},
  "acceptance": ["Test the API and client at the delivered commits"]
}
```

The service pins both inputs at admission. Set `checkout` to the coordinator's
aliases on every task. Use `[]` when the coordinator needs no checkout, even
when it delegates repository work. The coordinator selects aliases for
each worker on `workflow_delegate`. Assignments with selected checkouts
require OrchestratorManaged Profiles. Configure [Git credentials and branch access](durable-running.md#configure-git-access)
for the remotes. The optional `work_board` points agents to a notes folder in
one attached checkout. Omit `path` to use `.tasks/<task-id>` in that repository.
Agents commit and push notes like other files. GitHub Issues and Projects have
no automatic integration in this release. Tasks without repository work can omit
`repositories`.

## Inspect progress and retrieve evidence

```sh
curl -fsS "$TASK_URL" |
  jq '{state, desired_state, deadline, temporal_workflow_id, graph}'
curl -fsS "$TASK_URL/results" | jq .
```

Use the returned `temporal_workflow_id` to inspect the owning execution in
Temporal. Task status and graph are read separately, so they can briefly reflect
different revisions. Choose a result ID from `items` and fetch its saved outputs.

```sh
RESULT_ID=REPLACE_WITH_A_SAVED_RESULT_ID
curl -fsS "$TASK_URL/results/$RESULT_ID" | jq .
```

A repository result exposes the exact commit and remote ref per alias in
`repositories`. Fetch each ref and verify its commit before using the delivered
source. See [review and delivery](durable-running.md#review-and-deliver-a-result).

The result collection includes records saved through `workflow_result`. Inspect the saved implementation, any required independent verification, and
the coordinator answer with its approved revisions. Then check that the task is
`completed` and the graph is `closed`. Inspection retention leaves resources
parked until cleanup is explicitly requested.

For an OpenAI session that failed to start, inspect the optional
`graph.members[].create_failure` and the corresponding entry in
`prior_executions` after replacement. The `definitely_not_created` flag
distinguishes confirmed non-creation from an uncertain outcome. A cancellation
can remain pending with `state: blocked` and `desired_state: cancelled` while
the service checks ownership. See [session creation diagnostics](running.md#diagnose-an-openai-session-creation-failure).

Collections at `/results`, `/plan`, `/questions`, `/commands` and `/audit`
accept `offset` and `limit`. The defaults are 0 and 100 and the maximum limit
is 1000.

## Answer a question or change task state

```sh
curl -fsS "$TASK_URL/questions" | jq .
QUESTION_ID=REPLACE_WITH_THE_OPEN_QUESTION_ID
jq -n --arg id "$QUESTION_ID" --arg text 'Fix the reported bug without adding new features.' \
  '{kind: "answer", question_id: $id, text: $text}' |
  curl -fsS "$TASK_URL/commands" \
    -H 'Content-Type: application/json' \
    -H 'Idempotency-Key: code-example-answer-001' \
    --data-binary @-

curl -fsS "$TASK_URL/commands" | jq .
```

Use the exact open question ID. The command receipt confirms admission.
The command collection shows whether the command is saved, delivered, applied
or rejected. An applied answer also appears on its original question.

For lifecycle commands use the same route and a new idempotency key per
command. The body contains just `kind`.

| Kind | What to check |
| --- | --- |
| `pause` | The task stops admitting new work and settles into its paused state after required suspension. Dirty work holds suspension at preflight. Changes found after the native writer stops leave the predecessor workspace retained. |
| `resume` | Resume supersedes a pending pause or starts fresh attempts from recoverable Git commits. The original deadline still applies. |
| `cancel` | The task stops admitting new work and proceeds through owned-resource cleanup. |
| `cleanup` | A task retained for inspection releases its owned resources and closes its graph. |

See [repository pause and retention](durable-running.md#pause-and-resume-repository-work)
for workspace disposition. The deadline includes time spent queued, waiting for
a human, or paused.
For cancellations and explicit cleanup, poll task status until cleanup
completes.
