# Customer-managed OpenAI workers

## Ownership

The orchestrator creates the self-hosted OpenAI session. A customer worker
owns the executor and connects it to that exact session. Configure the worker
endpoint with `--external-worker-url` at orchestrator startup and use a
`CustomerManaged` OpenAI Profile.
The worker supplies its own OpenAI credentials for the Profile's account.
It reads the session with `GET /v1/agents/sessions/{session_id}`, verifies the
runtime environment ID, and uses the returned relay URL to connect its executor.
The orchestrator sends only the IDs. The relay URL can contain a credential.

Use a trusted HTTPS endpoint and deployment access controls such as a service
mesh with mutual TLS. Use a separate base URL or base path for each orchestrator
deployment. Task IDs can repeat across independent deployments. The endpoint
binds existing attempts to its durable records across orchestrator and worker
restarts. When changing the address or migrating the records, first finish the
existing attempts against their original endpoint. HTTP on a literal loopback
address is available for local simulators.

This mode supports OpenAI only. Anthropic queue polling requires a separate
claim-ownership protocol. The worker contract covers execution and shutdown.
Customer infrastructure stays under the customer's control.

## HTTP contract

The resource for one attempt is
`{base_url}/v1/attempts/{namespace}/{execution_id}`. Treat the namespace and
execution ID together as the key. Echo every field of the `execution` object
in the receipt. Requests and receipts use `application/json`. Return
`Cache-Control: no-store` and serve reads from durable, current state.

| Request | Worker behavior |
| --- | --- |
| `PUT` on the attempt | Persist the full identity and runtime binding before allowing a single executor to start. Honor the supplied deadline when admitting a start. An identical request returns current evidence. Reject a different identity or runtime binding for that key. |
| `GET` on the attempt | Read the exact current receipt from durable storage. Return `404` only for an absent record. While the start is pending, return `202`. |
| `PUT` on the attempt's `/stop` subresource | Persist the stop intent and fence delayed starts atomically. Stop the exact executor. If no executor started, create a permanent stopped record for the attempt. Repeat requests return current evidence. |

Example handoff request body:

```json
{
  "execution": {
    "namespace": "research",
    "task_id": "team-example",
    "assignment_id": "member-example",
    "execution_id": "execution-example",
    "attempt": 1,
    "provider": "openai",
    "account": "research",
    "deadline": "2027-01-02T03:04:05Z"
  },
  "runtime": {
    "session_id": "session_example",
    "environment_id": "environment_example"
  }
}
```

Stop requests carry the same `execution` object. When the orchestrator has
saved a worker receipt, the request also includes `expected_worker_id` and
`minimum_sequence`. Check both against the durable record before mutating
state. Return `409` if the worker has changed, the record is missing despite
the precondition, the sequence is behind, or the execution identity differs.

A receipt carries the `execution` object and the following fields.

| Field | Value |
| --- | --- |
| `runtime` | The session and environment IDs from the accepted handoff. A stop recorded before handoff may omit this object. |
| `worker_id` | The stable owner ID for the lifetime of the attempt. Assign one even for an attempt stopped before handoff. |
| `sequence` | A positive integer that increases when the worker publishes new progress or changes state. The same receipt may be read repeatedly. |
| `state` | `running` once the exact executor handoff is acknowledged, or `stopped` once it cannot execute anymore. |

Return `200` with the current receipt, or `201` with the first receipt from a
`PUT`. Return `202` without a receipt while work is pending. A stopped record
is terminal. Keep it durable across worker restarts and for as long as a
delayed handoff can arrive. A delayed handoff may read the stop record, but
cannot create another executor. Return `409` for conflicting identities.

The orchestrator pins the acknowledged worker ID, checks the sequence and
requires a separate `GET` to confirm `stopped` after requesting shutdown.
Advance the stopped sequence past any previously published running receipt.
Publish `stopped` only after preventing all further execution for the attempt.
An absent record, a lost reply or a stale receipt leaves shutdown unconfirmed.
The protocol relies on the trusted worker to implement these durability and
fencing rules even if its process restarts during a request.

Run the local protocol tests from the repository root.

```sh
go test -race ./internal/externalworker
```
