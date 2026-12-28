# Continue a task on another provider

The [research example](../config/research/catalog.yaml) gives an OpenAI
coordinator 15 minutes to compare two sales figures. It saves the figures
in a brief. If its session ends before it finishes, Claude may read that
brief and finish the comparison. The task ID, assignment ID and deadline
stay the same. Claude gets a new execution ID and a new session.

## Try it locally

From the repository root, exercise both directions and both assignment types
with in-process simulators. The tests send requests through the provider
adapters. The simulated customer worker starts a separate local executor
process. After the process exits, the test drops the stop reply and blocks
readback. Cleanup must wait for independent confirmation. A delayed start
must observe the stopped receipt.

```sh
go test -race -count=1 -v ./internal/workflow ./internal/externalworker ./test/durablejourney \
  -run 'TestPortableRecovery|TestCustomerWorkerProviderConnection|TestSimulatorProviderWire'
```

With the [integration prerequisites](developer-onboarding.md), run
`make test-integration` to exercise the [Temporal journeys](../test/durablejourney/fallback_test.go).
The delegated cases keep the OpenAI coordinator running and interrupt the
analyst after the coordinator saves a draft. They restart the orchestrator
after the replacement connects. The replacement can read only the named
brief. Each direction must produce one handoff, three session creates and
three deletes. The evidence files are `delegated-provider-recovery.json`
and `delegated-provider-recovery-reverse.json`.

After the full journey, the harness stops Temporal. A fresh process copies
the encrypted fixture archive into an empty directory and reads the task
and original result through the HTTP handler. It also checks that a wrong
key returns HTTP 503. To repeat this check against saved simulator evidence,
set `TEMPORAL_EVIDENCE_DIR` to the directory containing
`durable-http-journey.json` and the corresponding namespace directory.

```sh
go test -count=1 -race -tags=integration,restore ./test/durablejourney -run '^TestRestoreArchivedTask$' -v
```

This checks recovery of a completed task. Restoring an active Temporal
cluster or a production storage volume requires a separate exercise.

## Qualify delegated recovery with live providers

The [two qualification templates](../test/durablejourney/testdata/delegated-recovery.yaml)
use the [mixed-provider Profiles](../config/mixed-provider/catalog.yaml).
They contain no credentials. Applying a template alone runs no task.
Submitting a task can incur charges. Use an isolated installation, approved
accounts and a single owner of the Anthropic queue.

1. Choose one direction at a time. Submit a goal with fictional sales of
   160 for Germany and 120 for Sweden, a fresh private marker and no checkout.
   Keep the same request ID for any readback of that submission.
2. Record the task, deadline, assignment and execution IDs. Watch for the
   saved draft and the first analyst's confirmed `workflow_status` reply.
   In an isolated test deployment, a read-only Temporal observer can use
   [the graph query](../internal/temporalstate/client.go) with the deployment's
   payload converter. Match the action to the first analyst's execution and
   require `ReplyConfirmed` with no tool error. Stop the orchestrator as soon
   as that reply is confirmed. Waiting for the session to go idle can miss
   the interruption window. If the analyst already saved its finding, record
   a missed interruption. Otherwise, verify the Sandbox and Pod identities,
   interrupt only that analyst's ephemeral worker and confirm its exit.
   Restart on the same history and storage.
3. Check that the coordinator keeps its execution and session. The analyst
   must keep its assignment and deadline, change provider and session, and
   receive the draft ID. Inspect the replacement input and tool reply.
   The tracking code must come from the approved brief. Neither should
   contain the private marker.
4. Verify that the finding cites the draft and the final output cites the
   finding. Both must give the same code and a difference of 40. Confirm
   closure of all three sessions, stopped Claude work and removal of the
   task's Sandboxes. Verify the saved results after restart and replay the
   task history. Preserve reusable agents, environments and queue history.

The 15-minute timeout applies to the whole task. The analyst has two
attempts. A deployment running with a strict session cap must separately
enforce the total across assignments. The templates alone cannot do that.

## Configure access

Use the [account names](running.md) in the example, substitute existing native
IDs and install both Profiles and the WorkflowTemplate in the task namespace.
Submit [task.json](../config/research/task.json) via the [task API](http-api.md).
Submitting against real accounts can incur charges. The example uses no Git
repositories, Sandbox controller or worker image.

Restrict writes to Profiles to platform administrators. A Profile selects all
of the native agent's preconfigured privileges. Grant template write access
only to trusted authors who may decide which providers see task data. Review
both objects together. The service freezes primary and backup settings at
admission, including native IDs and queue alternatives. A changed Profile
applies to future submissions. Removing or changing the deployment credentials
for a frozen account can leave an existing task on hold.

Omit `fallback` to disable switching. Set it separately on the coordinator
and each eligible role. Choose a same-namespace Profile on the other provider.
The only destination is the one approved at admission. Further permitted
attempts stay there. Set `maxAttempts` from 2 to 8, including the first
execution. Attempts are counted per assignment, including replacements
after suspension. A timeout limits elapsed time across the whole task.
Neither adapter enforces a hard currency or token cap here. Provider charges
can continue while shutdown is pending. Apply spending controls at the
provider account where available.

An explicit `allow: []` grants no task data classes. The replacement still
gets the approved agent and template instructions, role, task protocol,
assignment identifiers, remaining work instruction and original deadline.
Keep sensitive task inputs out of reusable instructions.

| Grant | What it permits |
| --- | --- |
| `Input` | Original task text. Delegated text also requires Messages. |
| `Results` | Saved result IDs and reads. Use a nonempty `resultNames` list to return only those output bodies across the task. This also removes free-form reports and Git metadata from result reads. Omitting the list permits full result bodies. |
| `Messages` | Application messages, questions and carried-forward correspondence. Pending messages that cannot be shared block the switch. |
| `Workspace` | Repository access under the assignment's existing permissions. Selected checkouts require OrchestratorManaged compute. A task with repositories needs this grant even if a particular assignment selected none. |

Tool checks apply even to a caller that knows an exact result ID. Mixed
evidence and further delegation require broad access. Grants control channels.
An authorized brief or message can itself quote a source. The service does
not classify prose or remove access that a native agent already has through
its own tools. Use a dedicated agent and limit those tools accordingly.

## What happens at interruption

1. A terminal session, a confirmed external worker stop or loss of the worker
   Pod on ephemeral storage can request recovery. A failed Pod with a verified
   persistent volume follows the separate local repair process.
   A timeout communicating with the provider alone grants no permission to
   start over. Local Pod repair and standby queue selection have separate rules.
2. The service closes the old execution and checks its recorded ownership,
   cleanup and outstanding effects. A lost create or claim response, a
   dispatched message or tool reply with an unknown outcome (including from
   an earlier attempt), an unconfirmed worker stop or retained resources can
   prevent a switch. Never infer shutdown from a missing heartbeat.
   Reconcile uncertain effects before continuing.
3. Temporal checks the predecessor again as it saves the new attempt.
   The checkpoint identifies the source execution, destination Profile,
   assignment, deadline, remaining work and up to 20 recent permitted result
   IDs. The agent can page older references through evidence tools.
   The unresolved list is empty on dispatch. Unresolved actions block it.
   Private session transcripts stay at the original provider.
4. Read the member's `checkpoint`, `prior_executions` and current execution
   through the task API. If held, inspect the reason before intervening.
   Cancellation, expiry and exhausted attempts prevent new dispatches.

These checks cover actions recorded by the orchestrator and observable
provider state. For side effects inside customer tools, use idempotency
keys and durable receipts at the tool itself. A checkpoint cannot prove
whether an unreported external change took effect.

## Live verification

On 28 December 2026, an OpenAI coordinator kept its execution and session
while an OpenAI analyst took over from Claude. The replacement read the
saved brief, returned the correct tracking code and difference, and the
coordinator cited that finding. The original Claude session could still
issue tool calls after its worker stopped. The service closed that session
and stopped its work before starting the replacement. A Pod exit alone
cannot establish provider shutdown.

The reverse delegated test finished on the original OpenAI analyst before
the observer saw the reply. That run verified normal completion and cleanup.
Live OpenAI-to-Claude **analyst** recovery remains unverified.

On 27 December 2026, GPT-6 Luna and Claude Haiku 5.5 each took over a
coordinator assignment from the other provider. Both used dedicated Agent
Sandbox workers on Kind. The first agent saved two sales figures and a
random tracking code in a text output named `brief`, then ended its turn
with the calculation unfinished. We stopped the orchestrator, terminated
that worker and restarted the orchestrator.

Each replacement received the saved result ID, read the approved brief
through `workflow_read_result` and returned the same code and correct
difference. The original task, assignment and deadline survived. Both
Temporal task histories replayed, and the drafts and final results remained
readable after another restart. In one run, an interrupted activity took
about 76 seconds to retry. Allow time for recovery within the task deadline.

We also cancelled a real Claude session after Anthropic queued the work
and before the first poll. The service stopped the exact item without
acknowledging it or starting a Sandbox. Anthropic still counted one waiting
delivery. More than four hours later, an independent task received that
stopped item, verified the earlier owner's receipt and then received its own
work. Only the new work was acknowledged. The task finished and its history
replayed without any configured `retiredWork` entries.

The waiting count fell to zero and the pending count rose from one to two.
The older pending delivery stayed out of the way. A separate test interrupted
the orchestrator after native stop and before closure. The queue still named
the original execution on restart. The service verified shutdown and released
the reservation without another poll or stop request. See
[queue reuse and monitoring](durable-running.md#reuse-an-anthropic-environment-after-cancellation)
for the remaining provider limitation.

## Provider evaluation

OpenAI and Anthropic have session adapters. Only the orchestrator polls
managed Anthropic queues. [Customer-managed workers](external-worker.md)
are limited to OpenAI because a second queue owner could take the same work.

Gemini stays disabled. Google's [Interactions API](https://ai.google.dev/api/interactions-api)
documents creation, retrieval by ID and cancellation. Its
[getting started guide](https://ai.google.dev/gemini-api/docs/get-started)
describes stateful follow-ups. A known interaction ID helps with polling.
We could not establish how to recover a unique lost create response,
verify the origin of a root agent tool call, reconcile a lost reply or
prove that all side effects have stopped under this contract.
[Agent runtime](https://docs.cloud.google.com/gemini/platform/build/runtime)
also needs a separate evaluation of executor ownership and shutdown.
No Gemini credential, registration or inference is used.
