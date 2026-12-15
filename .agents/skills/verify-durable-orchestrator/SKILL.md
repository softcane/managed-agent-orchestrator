---
name: verify-durable-orchestrator
description: Verify namespace-scoped task HTTP admission, immutable receipts, durable questions, lifecycle commands, and Temporal-owned recovery using isolated simulated providers. No application PostgreSQL or caller token is required.
---

# Verify the durable task HTTP API

Run the HTTP contract checks from the repository root:

```sh
go test -count=1 -race ./internal/httpapi
```

The application delegates authentication and access control to its deployment.
Check that requests without an Authorization header reach normal validation,
wrong namespaces are rejected, unknown or duplicate JSON fields are rejected,
and replaying a request ID returns the original receipt. Changed request content
must conflict, including after the template was edited or removed.

For questions and lifecycle commands, compare the original receipt with the
current command state. A saved answer must refer to the exact question; cancel
must stop work and confirm owned-resource cleanup. Check that task status exposes
the Temporal Workflow ID. Do not interpret HTTP 202 as successful task completion.

Read status with `GET /v1/namespaces/{namespace}/tasks/{id}` and compare
`revision` and `graph_revision` between observations. Read all pages of `results`,
`plan`, `questions`, `commands` and `audit` using `next_offset`; fetch original
result content through `GET .../results/{result_id}`.

Submit answers through the command endpoint with the exact `question_id` and
`text`. Replay the same command key to check its original receipt, then compare
the question's saved `command_id` with the applied command. Actor fields are
system attribution, not proof of an authenticated caller. Exercise `pause`,
`resume`, `cancel` and retained-resource `cleanup` with distinct command keys.

[HTTP request examples and routes](../../../docs/http-api.md).

## Real Temporal with simulated providers

```sh
make test-integration
```

The maintained integration harness must start an isolated Temporal service, use
simulated providers, retain evidence outside the checkout, and clean up only the
resources it created. It must not read live provider credentials. Verify:

- Separate submissions and templates keep their identities, results and frozen bindings.
- Exact admission and command retries remain idempotent across worker restarts.
- Human answers, cancellation, deadline and cleanup survive restart and history rollover.
- Ambiguous provider mutations remain held; a stale activity cannot overwrite a newer attempt.
- Shared native queue ownership survives restart and cannot be bypassed with account aliases.
- Encrypted artifacts and final receipts remain readable with the original key.
- Repository admission pins each alias to an exact commit. Verify that selected
  assignments receive their checkouts and Git access. Check that the recorded
  refs and commits match the remote and the independent reviewer's checkout.
- Verify that clean pause and fresh attempts recover from remote task branches
  or the admission baseline. Inspect the final result's exact per-alias revisions.
- Dirty preflight keeps the original writer available pending resume or
  cancellation. Separately exercise edits detected after provider stop and
  check workspace retention, continuation and terminal cleanup.

Run `make fmt build vet test lint` for the complete local checks. The separate
`make test-e2e` journey uses Agent Sandbox and simulated connectors to verify
workspace preparation, restoration and cleanup. Record actual commands, outcomes
and limitations; do not infer infrastructure coverage from passing unit tests.

## Installation journey

```sh
make test-operational
```

Use the fresh Kind installation to verify deployed readiness, HTTP task progress,
Agent Sandbox operation and cleanup with simulated providers. Check the evidence
location printed by the harness and distinguish executed checks from skipped
ones.

The maintained PVC scenarios must run against the normal project image. Verify
unsaved bytes on the same PVC/PV after Pod replacement while the connector is
still gated, separate claims for concurrent tasks, Git restoration onto
a fresh claim after Sandbox loss, and cancellation of an unbound claim. A PVC
finalizer must prevent cleanup from being reported complete. Export the resource
UIDs and file hashes, then confirm dedicated claim/PV absence before teardown.
Do not treat single-node Kind storage as proof of production CSI or node-loss
recovery. See [storage configuration](../../../docs/durable-running.md#dedicated-workspace-storage).

## Native qualification

Live provider qualification requires an explicit request, designated credentials,
native agent and environment IDs, and any model and run limits. Confirm a native
session ran and produced saved evidence before reporting live completion. Verify
cleanup of task-owned resources and preserve reusable provider resources.
