# Keep the task independent of the agent provider

**Status — Breaking alpha for fresh installations.** The review covered
revision `13e1c47`. This checkout implements the new catalog, customer-managed
OpenAI execution and opt-in recovery. Both coordinator fallback directions
passed with real OpenAI and Anthropic managed agents on Kind and Temporal.
The [recovery guide](recovery.md#live-verification) describes the scope
and how stopped Anthropic deliveries affect queue counts. An OpenAI analyst
also took over a Claude assignment live while the OpenAI coordinator stayed
in place. In the reverse test the original analyst finished before interruption.
Both delegated directions passed with simulators, as did ambiguous requests
and customer-managed workers.

Customers bring their own managed agents. We coordinate the work and keep
its history and results available even after a provider session ends.
Customers can use one provider for the whole task or assign different roles
to different providers.

## What we keep

- Applications submit and manage tasks through [one HTTP API](http-api.md).
- Kubernetes holds reusable configuration and can run dedicated Sandboxes.
- Temporal records task progress, assignments and decisions so the
  orchestrator can recover after a restart.
- Provider adapters handle the differences between OpenAI and Anthropic.
  [Gemini remains disabled](recovery.md#provider-evaluation). Each adapter states which operations it
  can safely support, including cancellation and recovery.

## Who owns what

- **Customers** configure agents, models, tools, instructions, credentials,
  permissions and reusable infrastructure. They decide which providers may
  receive their data.
- **The orchestrator** manages tasks, provider sessions, delegation, saved
  results, recovery and cancellation. It cleans up only resources it owns.
- **Providers** run their managed agents. Who runs the tools depends on the
  execution mode.

We focus on reliable execution across providers. Building an agent
framework or a general sandbox platform is outside this scope.

## Who runs the tools

| Execution mode | Who starts and stops the compute? | Status |
| --- | --- | --- |
| Provider-hosted | The provider | Supported |
| Orchestrator-managed | We request and release a Kubernetes Sandbox using the customer's template | Supported |
| Customer-managed | The customer's existing worker system | OpenAI only, with a [trusted worker](external-worker.md) |

All three modes use the same task API. A customer worker returns receipts
for start, progress and stop, bound to the exact execution and endpoint.

An environment can matter even when the customer supplies the machine.
For self-hosted OpenAI sessions, the executor uses the environment ID returned
at session creation to connect. For Claude, the environment identifies
[the queue a worker polls](../test/formal/queue-handoff.md). Exactly one
system should own claiming work from that queue.

## How recovery works

[OpenAI and Claude can collaborate](mixed-provider-quickstart.md) in one task.
An interrupted assignment can also [switch providers](recovery.md) under a
policy set at admission.

- Record intent before starting a session or claiming work. A lost reply
  leaves the outcome unknown. Check what happened before trying again.
- Save a portable checkpoint with accepted results, remaining work and
  unresolved actions. A replacement gets that evidence. The original
  agent's private session state stays with its provider.
- Switch only when the customer authorized the destination, the previous
  attempt can no longer act and any outstanding actions are accounted for.
  If we cannot establish that, hold the task and explain why.
- Keep the original task ID and history. Record each attempt separately.

## Decisions for the rewrite

**D12 is explicitly authorized.** Rewrite the current
`orchestration.softcane.io/v1alpha1` contract in place for fresh installs.
Remove obsolete code and manifests. Skip migrations, conversion webhooks,
legacy readers, compatibility flags and a parallel API version. This also
allows replacing the internal Temporal state format. Existing deployments
and data are outside the rewrite. Never delete shared cluster resources.
Tasks started on the new build must survive restarts and history rollover.

The other decisions below are the design defaults from the review.

| ID | Decision | Why |
| --- | --- | --- |
| D1 | Keep two orchestrator CRDs, `Profile` and `WorkflowTemplate`. Remove our `Agent` and `Environment` CRDs. | Neither wrapper provisions or manages the native resource. |
| D2 | Customers provision reusable agents, environments and credentials. | Customers retain control of the tools and data available to agents. |
| D3 | A trusted platform team approves Profiles. Workflow authors select Profiles by name in the same namespace. | This simplifies configuration at the cost of separate approval rights for agents and environments. |
| D4 | Make orchestrator-managed compute optional. | Hosted tasks should run without Agent Sandbox or its permissions. |
| D5 | Separate provider and compute code inside this application. | Avoid another operator or service to install. |
| D6 | Support customer-managed workers with verifiable ownership and shutdown. | A missing heartbeat alone cannot establish that a worker stopped. |
| D7 | Give adapters a common session contract and explicit optional capabilities. | OpenAI has no Anthropic work queue. A new provider must never enter a queue path by default. |
| D8 | Permit fallback only by explicit policy, for coordinators and workers. | An outage alone cannot authorize a second execution. |
| D9 | Require permission for both the destination and the data it receives. | Approving an agent to read a summary does not authorize access to source documents. |
| D10 | Keep Anthropic environment pools and queue protections. | Standby capacity and recovery from an interrupted assignment are separate problems. |
| D11 | Keep Git workspaces and exact-commit review optional. | Research tasks can use saved results alone. |
| D13 | Evaluate Gemini after the first two providers pass the new contract. | Document supported capabilities and gaps before claiming support. |
| D14 | Keep Kubernetes, Temporal, durable evidence storage and one HTTP task API. | Applications can follow the same task across attempts. |

## What changes in the code

### Make Profile the execution configuration

[Catalog resolution](../internal/kube/catalog.go) reads a namespaced Profile
for each execution configuration. The Profile identifies the native agent,
provider account, mode and relevant environment. Credentials stay in the
deployment or named Secrets. Only OrchestratorManaged uses a SandboxTemplate.

| Provider | Hosted | Self-hosted |
| --- | --- | --- |
| OpenAI | Use the configured environment template ID. | Get the runtime environment ID and connection details when the session starts. |
| Anthropic | Verify the configured cloud environment ID. | Keep the native environment ID and the credential reference for each queue we manage. |

Freeze the approved configuration, allowed alternatives and permissions at
admission. Preserve native IDs, provider scope and the selected queue across
restarts. An edit to a Profile affects future tasks. Two aliases for the
same queue must still compete for one reservation. Keep an ambiguous claim
on hold even after cleanup. Never use a transport error as proof of capacity.

### Separate compute ownership from session control

The [task engine](../internal/task/engine.go) separates session creation,
optional queue operations and compute launch. The adapter declares its
capabilities. Temporal owns the durable record of intent and shutdown.

- **ProviderHosted** must work without the Sandbox controller, worker images,
  Pod execution or deletion rights, or task compute resource write access.
  Update application startup, [preflight](../hack/preflight.sh), Helm and
  manifest permissions together.
- **OrchestratorManaged** retains [Sandbox ownership checks](../internal/kube/compute.go),
  startup gates, Git verification, workspace retention, Pod recovery and
  confirmed cleanup of task-owned resources.
- **CustomerManaged** requires an idempotent worker endpoint. The worker
  connects the OpenAI executor with its own credentials. Its stop record
  must prevent delayed starts. The orchestrator cannot independently stop
  a dishonest endpoint and never deletes customer infrastructure.
  Anthropic queues have one poller, the orchestrator. External queue
  handoff is disabled.

### Recover from accepted evidence

Extend [attempt replacement](../internal/workflow/temporal.go) and
[continuation records](../internal/temporalexec/activities.go). Keep the
original deadline, assignment identity and prior attempts. Save the selected
destination and checkpoint before starting a replacement. Bound attempts and
stop on cancellation, unresolved effects or exhausted limits.

Apply data permissions wherever a replacement can get information, including
its initial input, messages, evidence tools, [saved result reads](../internal/workflow/actions.go),
Git and workspace access. Filtering the first prompt alone leaves other routes
open. Deny unapproved access even when the agent knows a result ID.

### Limits and tradeoffs

- A single frozen destination avoids changing providers repeatedly during
  an outage. An unavailable backup can block admission because the service
  verifies it before spending on the primary. Attempt limits count the first
  session and all replacements. The original task deadline always applies.
- The [checkpoint and access policy](recovery.md) use accepted outputs
  and explicit grants. Unsaved reasoning is lost. A short list of result
  IDs keeps prompts bounded. Older results stay available through paged
  tools under the same permissions.
- Neither provider adapter imposes a hard monetary ceiling. The task
  deadline and the 2–8 attempt limit on each configured assignment bound
  different things. Delayed usage reports cannot prevent overspending.
- A [trusted worker](external-worker.md) can supply compute without a
  second operator. This trades direct control of shutdown for an explicit
  stop receipt and a durable fence against late starts.

## First demonstration

Use simulated providers to run a research task. Have OpenAI save the source
material, interrupt the analysis, then let Claude finish from the saved
evidence. Repeat in reverse.

Verify that completed work survives, the two attempts share one task history
and cleanup preserves reusable resources. Repeat with an uncertain shutdown
and with fallback disabled. In both cases, no replacement should start and
no data should reach the other provider.
