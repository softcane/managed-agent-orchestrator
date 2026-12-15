# Temporal execution contract

The direct Git v4 runtime stores task state in its owning Temporal Workflow. It has no
application database or database-to-Temporal delivery bridge.

## Admission and state ownership

The HTTP service validates a submission, resolves the Kubernetes catalog and
freezes the template and every permitted role's Profile. Namespace and request ID
derive a stable task ID. The service starts `orchestrator.task.v4` and compares the
original request digest before returning its immutable receipt. Retries cannot
silently pick up later template edits or change the accepted goal.

`internal/temporalstate` adapts the existing domain interfaces to workflow Queries
and acknowledged Updates. The owning workflow serializes graph, execution and
command mutations, checking revisions and invariants before applying them.
Activities persist mutation intent through these Updates before calling a
provider. A successful Temporal activity retry is not evidence that an uncertain
provider mutation is safe to repeat.

The supervisor invokes reusable activities and starts
`orchestrator.work-item.v4` child workflows for bounded assignment episodes.
Activities and children receive task identities, not copies of the full task state.
The parent carries its state across Continue-As-New after children and message
handlers settle. Different WorkflowTemplates use the same registered workflow
and activity code.

## Commands and recovery

HTTP commands are recorded through workflow Updates. Read-only Queries expose
state to the API and activity adapters. Validated commands and active queries need
an available workflow worker; starting a new task needs durable server acceptance.
The API provides no caller authentication;
deployments supply access control. Kubernetes namespace scoping and task identity
checks remain application validation rules.

A pause or cancellation revokes permission for new work when its command is saved.
Pause waits for recoverable remote Git commits and suspension; unpushed edits keep it pending. A later resume or cancel can supersede an unapplied pause. Cancellation waits for cleanup.
Unstarted assignments can park without consuming a replacement attempt. The saved
deadline includes queueing, human waits, pauses and replacements. Expiry fences new
work and continues cleanup after that deadline.

Workflow-owned operation locks fence state writes from stale activity attempts.
Locks do not authorize repeating ambiguous provider creates or claims: saved
intents and verified provider observations remain authoritative for recovery.
An independent `orchestrator.provider-queue.v2` workflow owns each native Anthropic
self-hosted environment queue. Queue identity excludes account aliases, and an
uncertain claim keeps ownership until it is safely resolved.

## Payloads and final evidence

The service and workers use the same encrypted DataConverter. AES-256-GCM protects
payload contents. Payloads above 128 KiB use references to immutable encrypted
files under `--artifact-root`. Repeated identical payloads reuse the same
encrypted object through a key-scoped content index. The index and object are
hard links to the same ciphertext. Encryption retains random nonces and the
existing payload format, so earlier workers can read these objects. The codec
verifies object hashes and authenticated encryption before decoding. A missing
or damaged artifact blocks replay; it is never replaced by empty state. Each serialized artifact is limited to 64 MiB. This bounds encrypted task-state payloads, not repository size; repository bytes stay in Git.

This storage does not own mutable coordination state. Its files must remain
available for every Temporal history that refers to them. Replicas need the same
durable filesystem and encryption key. There is no automatic artifact garbage
collection. Provider API credentials remain runtime configuration.

Before task closure, the archive activity saves immutable final evidence,
including the original admission receipt, under a stable task identity. Exact
retries succeed. Conflicting bytes cannot overwrite evidence. The API can use
that archive after Temporal history retention expires. Repository files live in
Git remotes. Selected Sandboxes use normal Git credentials and origin remotes.

## Worker upgrades

Workers register a pinned workflow/activity deployment version. The first version
initializes unrouted queues; starting a later build does not promote it. Keep the
old worker version for its outstanding executions and promote new builds explicitly. See the
[deployment guide](../../docs/deployment.md) for the promotion and retirement
commands.

Use a fresh development Temporal namespace for v4 if the current namespace
contains histories from the earlier task contracts. Keep their original workers
available until the old tasks are settled and their provider resources are
released.

## Verification

```sh
make fmt build vet test lint
make test-integration
```

The integration journey uses real disposable Temporal and simulated providers.
It must exercise HTTP submission, duplicate admission, saved results, worker
restart and cleanup. Queue quarantine, command recovery, encrypted artifacts and
history rollover need their own behavioral checks. See the
[verification recipe](../../.agents/skills/verify-durable-orchestrator/SKILL.md)
and [HTTP guide](../../docs/http-api.md). Live provider qualification requires
evidence from the deployed build and native provider resources.

Temporal Go references: [message passing](https://docs.temporal.io/develop/go/workflows/message-passing),
[Continue-As-New](https://docs.temporal.io/develop/go/workflows/continue-as-new),
[data handling](https://docs.temporal.io/develop/go/data-handling).
