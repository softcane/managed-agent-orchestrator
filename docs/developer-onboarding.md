# Developer guide

This guide explains what the service owns, how to set it up, how a task moves
through it, and where to find the code. Start with the concepts below, then run
the local checks before connecting provider accounts. Use the setup sections
when you are ready to run agents; the later sections are a reference for
operating and changing the service.

- [Understand the project](#understand-the-project)
- [Local development](#local-development)
  - [Run the local demo](#run-the-local-demo)
  - [Run your first task on Kubernetes](first-task.md)
- [Set up an installation](#set-up-an-installation)
- [Submit and follow a task](#submit-and-follow-a-task)
- [How agents work together](#how-agents-work-together)
  - [Workflow example](#workflow-example)
  - [What happens if the branch moves after review?](#what-happens-if-the-branch-moves-after-review)
- [Storage, recovery and cleanup](#storage-recovery-and-cleanup)
- [Find your way through the code](#find-your-way-through-the-code)
- [Make a change](#make-a-change)

## Understand the project

Managed Agent Orchestrator accepts a goal and coordinates the agents that carry
it out. Work can span one or several repositories containing source code,
documentation, research or work-board files. Agents use Git and their available
tools to make changes. The service records who is doing what, saves results and
manages the resources used by the task.

The coordinator is an agent, not a hard-coded task planner. It can work directly
or delegate to roles allowed by the selected workflow. A workflow may require
particular work or independent review, but declaring a role does not start an
agent automatically.

The service can remain running in the background. A submitted task is one unit
of work with a goal and deadline. The caller chooses when to submit another task.
The deadline includes time spent provisioning, waiting, paused or waiting for a
human answer; it is not just model execution time.

### The main terms

| Term | Plain meaning |
| --- | --- |
| Task | A submitted goal, its accepted inputs, deadline and recorded progress. |
| Native agent | A reusable provider configuration: model, instructions, tools and settings. It is not a running process or a newly trained model. |
| Session | One provider-managed conversation and tool loop using a native agent. |
| Coordinator | The task's lead participant. It plans work and submits the final result. |
| Role | A configured recipe for work that may be delegated, such as research or implementation. |
| Member | One assignment of a role within a task. A role can have more than one assignment. |
| Execution | One attempt to run a member. Replacing an execution preserves the logical assignment. |
| Sandbox | A dedicated tool workspace requested through Agent Sandbox and run as a Kubernetes Pod. |
| Result | A saved output, including exact Git refs and commits when repository changes are delivered. |

### Who does what

The self-hosted execution path looks like this:

```mermaid
flowchart LR
    Caller[Your application or operator] --> Service[Orchestrator]
    Service <--> Temporal[Temporal task state]
    Service --> Sessions[Provider sessions]
    Service --> Workers[Sandbox workers]
    Sessions <--> Workers
    Workers <--> Git[Git repositories]
    Service <--> Archive[Encrypted artifacts]
```

| Component | Responsibility |
| --- | --- |
| Caller | Supplies the goal, repository access and acceptance criteria; answers questions and requests lifecycle changes. |
| Agents | Decide how to perform the work, run tools, communicate and report results. |
| Orchestrator | Validates and records assignments, manages provider sessions and compute, checks delivery requirements, and cleans up task resources. |
| OpenAI or Anthropic | Runs the models and manages native sessions. |
| Temporal | Stores execution history and task state so the service can resume after a restart. |
| Kubernetes and Agent Sandbox | Runs the requested workspaces and manages their Pods and volumes. |
| Git remotes | Store the commits that agents exchange and results reference. |
| Deployment owner | Provisions provider resources, credentials, networking, access control, Temporal and durable storage. |

There are two binaries:

- `orchestrator` serves the HTTP API and runs Temporal workers. Those workers
  execute the Go code that advances tasks and contacts providers and Kubernetes.
- `mao-workspace` runs inside the agent images. It prepares Git checkouts,
  supplies selected Git credentials, checks workspace identity and Git status,
  and releases the worker's startup gate.

An **orchestrator worker** runs this service's Go code. An **agent worker** runs
`codex exec-server` or `ant beta:worker run` and executes the model's commands.
They are different processes with different lifecycles.

## Local development

You can build and test the service without provider accounts. The commands
below use a Unix-style shell and `make`; race tests also need a C compiler.
Use Go with the
toolchain selected in [go.mod](../go.mod), Git, Python 3, the Temporal CLI and
`golangci-lint`. The recovery checks in both journeys also need Java, curl
and shasum. The first run downloads and verifies the pinned TLC model checker.

From the repository root:

```sh
make install-lint
export PATH="$PWD/bin:$PATH"
make fmt build vet test lint
make test-formal
make test-integration
```

Skip `make install-lint` if the pinned linter is already available. Formatting
can modify Go files, so inspect `git diff` afterward.

A successful run builds `bin/orchestrator` and `bin/mao-workspace`, passes the
static and race checks, and finishes the Temporal journey. The integration
wrapper prints an evidence directory containing its log, outcome and cleanup
record. It stops its own Temporal server; it does not leave an interactive
orchestrator installation running.

| Command | What it checks | Additional setup |
| --- | --- | --- |
| `make build` | Both binaries compile. | Go toolchain and dependencies. |
| `make test` | Unit tests with the race detector. | Go, Git and any tools used by the package fixtures. |
| `make vet lint` | Static analysis and repository lint rules. | Pinned linter. |
| `make test-formal` | Check six protocol models against Go, test the [queue handoff proposal](../test/formal/queue-handoff.md) and generate seven combined recovery schedules. | Java, curl and shasum. |
| `make test-integration` | Run four recovery schedules and the existing journeys on disposable Temporal with simulated providers and compute. | TLC prerequisites, Temporal CLI, Git and Python 3. |
| `make test-api` | Catalog validation against a disposable Kubernetes API server. | `KUBEBUILDER_ASSETS` pointing to an API server and etcd bundle. |
| `make test-e2e` | Workspace preparation, storage, startup gating and networking in Kind. | Docker, Kind and the tools checked by the script. |
| `make test-operational` | Run three recovery schedules and the deployed service journey in Kind with Temporal, Agent Sandbox and simulated providers. | TLC prerequisites, Docker, Kind, kubectl, Go, Git, Python 3, jq, OpenSSL, Temporal CLI and yq v4. |
| `make replay-traces` | Compare the seven saved traces with a fresh TLC search. | TLC prerequisites and both [evidence directories](../test/formal/README.md#run-and-replay-the-combined-failures). |
| `make worker-images test-images` | Provider worker images and offline workspace/connector smoke checks. | Docker; set the target architecture and image names for your environment. |

The scripts under [hack](../hack) check their prerequisites. Kind is Kubernetes
running inside Docker on your machine. The disposable journeys create and remove
their own infrastructure; they are not the installation you use for later tasks.
These checks do not start paid model work.

### Run the local demo

In this simulation, an OpenAI coordinator delegates a fix across two Git
repositories to an Anthropic worker. The worker asks a question. The test
restarts the API and workers while the question is open, then answers it
and follows the fix through testing and review.

This [integration test](../test/durablejourney/journey_test.go) uses real Git and
Temporal with simulated provider APIs and workspaces. It runs without Kubernetes.

If you already ran the README demo, set `evidence` to the directory printed
after `Evidence:`. Otherwise, start a new run from the repository root.

```sh
evidence=$(mktemp -d)
TEMPORAL_EVIDENCE_DIR="$evidence" make test-integration
```

Use jq to inspect the saved result.

```sh
jq '{state: .task.state, restarted: .worker_api_store_restart, repos: (.pushed_commits | keys)}' \
  "$evidence/durable-http-journey.json"
jq '.pushed_commits' "$evidence/durable-http-journey.json"
```

A successful run produces this summary followed by the full Git refs and
commit IDs for both repositories.

```json
{
  "state": "completed",
  "restarted": true,
  "repos": ["calculator", "formatter"]
}
```

For a deployed test with real Agent Sandbox workspaces, follow
[Run your first task on Kubernetes](first-task.md). Start with simulated
providers or use the optional live OpenAI walkthrough.

## Set up an installation

Use the [Helm installation guide](helm-installation.md) for a packaged installation.
This section explains the configuration and ownership boundaries.

A running API needs more than the compiled binary. Use this order, with the
[deployment guide](deployment.md) for the actual installation commands.

### 1. Prepare infrastructure

Run installation commands from the repository root. Select the intended cluster
explicitly; choose a dedicated task namespace:

```sh
export CONTEXT=YOUR_KUBERNETES_CONTEXT
export NAMESPACE=research
```

If you choose another namespace, update the namespaced example manifests and
HTTP task URLs to match.

Choose the Kubernetes cluster and create its task namespace. Install the
[two catalog CRDs](../config/crd/bases) and the
ServiceAccount and permissions described in the deployment guide. Install Agent Sandbox and its extensions only for OrchestratorManaged execution. Use networking
that enforces Kubernetes NetworkPolicy. Kind is suitable for local development;
a cloud installation uses your chosen cluster.

Provide a Temporal Service with Worker Deployment Versioning enabled and a
Temporal namespace. The Kubernetes task namespace and Temporal namespace are
separate settings. HTTP task URLs use the **Kubernetes task namespace**.

Provide persistent storage for the orchestrator's encrypted artifacts and keep
its encryption key stable. The deployment guide specifies filesystem, access-mode,
permissions and backup requirements. The service has no application database of
its own; Temporal has its own persistence requirements.

### 2. Prepare provider resources and credentials

Provision the native agents, their models, instructions and tools through the
provider. Configure only the providers and execution modes you need.

| Mode | Where commands run | What you configure |
| --- | --- | --- |
| `OrchestratorManaged` | Your Kubernetes Sandbox. This can be local or in the cloud. Models still run at the provider. | Worker image, SandboxTemplate, connector credentials and provider environment choice. |
| `ProviderHosted` | Provider-managed compute. | A supported existing provider environment and Profile. |
| `CustomerManaged` | Customer-owned OpenAI executor. | [Trusted worker endpoint](external-worker.md) and its own provider credentials. |

Assignments with selected repository checkouts require `OrchestratorManaged` Profiles.
An assignment without a selected checkout can use supported hosted execution.

For self-hosted OpenAI execution, the service creates a per-session environment
and connects the executor to it. For Anthropic, provision a reusable self-hosted
environment and environment key. The service reserves its queue, claims the work
for the expected session, saves that identity and starts the worker for it.
Do not run a separate queue poller against that same environment.

The [installation guide](helm-installation.md) covers infrastructure and Secret
ownership; the [worker image guide](../config/workspace/README.md) covers images.
Keep credentials separate by purpose:

| Credential | Used for |
| --- | --- |
| Provider application API key | The orchestrator's calls to the provider API. |
| OpenAI executor key | Connecting `codex exec-server` to its environment. |
| Anthropic environment key | Queue access by the service and the Anthropic worker. |
| Anthropic per-work secret | One claimed work item; obtained and managed by the service. |
| Repository token | Git access to a selected repository. |
| Orchestrator encryption key | Reading and writing encrypted task-history payloads and artifacts. |

Provider account configuration names environment variables that contain secrets;
it does not contain the secret values. Profiles and repository requests refer
to Kubernetes Secret names and keys. Keep actual credentials out of Git, task
prompts and logs. A repository's `read` declaration does not reduce a
write-capable token's permissions; the Git host enforces the token's real access.

### 3. Build or obtain worker images

The agent workers need the connector, `mao-workspace`, Git and the tools needed
by their assignments. Use the [worker image guide](../config/workspace/README.md)
and make the chosen images available to the cluster through a registry or
`kind load docker-image`.

Include project-specific tools, dependencies and skills when the work needs
them. A skill installed on your laptop does not automatically exist in a cloud
worker. The task or role instructions should tell the agent where to find the
relevant material. Keep reusable methods in skills, task-specific requirements
in the goal, and the workflow tool protocol in the service.

### 4. Configure the catalog

The catalog is a set of namespaced Kubernetes custom resources. Installing the
CRDs makes these resource types available; applying an object configures how
the orchestrator may use an existing provider resource.

| Object | Purpose |
| --- | --- |
| `Profile` | Native agent ID, provider account, execution mode and applicable environment ID. OrchestratorManaged Profiles also select a SandboxTemplate and credential reference. |
| `WorkflowTemplate` | Defines the coordinator, allowed roles, deadline, required work and review policy. |

A `SandboxTemplate` belongs to Agent Sandbox. It defines the image, worker
container, workspace volume, resource limits and network policy. A `Sandbox`
is a request for actual compute; its Pod runs the worker. A persistent volume
claim, or PVC, requests a disk when a workspace needs one.

Each coordinator or role selects a local Profile. The service freezes its
settings and any [approved recovery policy](recovery.md) before starting
work. The [research example](../config/research/catalog.yaml) uses hosted
agents only. Its replacement can read the brief and receives no original goal.

Define these resources using the [catalog API types](../api/v1alpha1/types.go)
and [CRD schemas](../config/crd/bases). Applying a catalog configures references;
it does not provision native agents or start tasks. Install only templates with
approved images, workspace storage and network-policy rules for your deployment.

Roles are available recipes, not automatically scheduled workers. `requiredWork`
can mandate particular assignments, and `reviewRequired` controls whether a
repository delivery needs another member's approval. A coordinator-only workflow
can omit roles and required work. Choose native instructions that fit the
workflow you intend to run.

At admission, the service resolves the coordinator and permitted roles and saves
the accepted configuration. Catalog edits apply to later tasks. That snapshot
cannot prevent an external agent definition, credential or environment from
being changed or removed by its owner.

### 5. Deploy and check the API

Create the ConfigMap and Secrets described in the
[deployment guide](deployment.md#configure-and-deploy). Apply the catalog and
worker templates, build or select the service image, run preflight, and deploy
the service with an explicit cluster context and namespace.

Protect the API through your deployment or gateway. It has no built-in caller
authentication; a Kubernetes namespace is not an HTTP access-control mechanism.
Allow the service and workers to reach the providers, relays and Git remotes
they need. The example network addresses are placeholders.

After deployment, keep this port-forward running in one terminal:

```sh
kubectl --context "$CONTEXT" -n "$NAMESPACE" port-forward svc/mao-http 8080:8080
```

In another terminal:

```sh
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/readyz
```

A successful readiness response checks the service workers, Temporal connectivity
and artifact storage. It does not prove that a particular provider session has
connected or that a task has succeeded.

## Submit and follow a task

The commands below use `curl` and `jq`. Replace the namespace, `your-workflow`,
Git URL and Secret reference with your installed configuration. Use a
repository-scoped credential with the required permissions. Submission
starts real provider execution and may incur charges.

```sh
TASKS_URL=http://127.0.0.1:8080/v1/namespaces/research/tasks
RECEIPT=$(curl -fsS "$TASKS_URL" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: documentation-update-001' \
  --data-binary '{
    "workflow": "your-workflow",
    "goal": "Update the README to explain setup and local tests. Verify the instructions against the repository build files.",
    "checkout": ["project"],
    "repositories": {
      "project": {
        "url": "https://github.com/example-org/project.git",
        "ref": "refs/heads/main",
        "access": "write",
        "credential_ref": {"name": "project-git", "key": "token"}
      }
    }
  }')
TASK_ID=$(printf '%s\n' "$RECEIPT" | jq -er '.task_id')
TASK_URL="$TASKS_URL/$TASK_ID"
printf '%s\n' "$RECEIPT" | jq .
```

HTTP `202` means the request was saved, not that the work is finished. Keep the
receipt. If a submission response is lost, retry the same body with the same
idempotency key. A different request under that key returns `409`. Use a new key
for intentionally new work.

`project` is a repository alias used by the agents. Add more entries for work
that spans repositories. The service pins their starting commits at admission.
`checkout` explicitly selects the coordinator's aliases; `[]` means it needs no
checkout. Delegated workers select their aliases through `workflow_delegate`.
Selected checkouts are under `<working_dir>/repos/<alias>`. For work without
repository files, omit `repositories` and use `checkout: []` with a workflow
suited to that task.

An optional `work_board` points to a notes folder in an attached repository.
Agents create and update those files using Git. It does not synchronize branches,
replace task execution state or automatically start jobs. See the
[multi-repository request](http-api.md#submit-a-task) and
[Git access rules](durable-running.md#configure-git-access).

Read progress and results:

```sh
curl -fsS "$TASK_URL" | jq '{state, desired_state, deadline, graph}'
curl -fsS "$TASK_URL/results" | jq .
curl -fsS "$TASK_URL/questions" | jq .
curl -fsS "$TASK_URL/commands" | jq .
```

Collections use `offset` and `limit`; follow `next_offset` for more records.
A `null` next offset means there are no more pages.
The task status and graph are read separately and can briefly show different
revisions. `desired_state` is the requested lifecycle state, not a guarantee
that the change has finished.

If the task asks a question, answer the returned question ID through
`POST "$TASK_URL/commands"`. The same endpoint accepts `pause`, `resume`,
`cancel` and `cleanup`, each with an idempotency key. Poll command status to see
whether a command was applied. A cleanup command releases inspection-retained
resources; normal successful tasks already clean up automatically.

A pause may wait for a safe Git state. Push work that must survive before
pausing. Resume does not extend the original task deadline. The
[HTTP API guide](http-api.md) provides complete command bodies and response rules.

To retrieve a saved result, select its ID from the results collection:

```sh
RESULT_ID=REPLACE_WITH_A_RESULT_ID
curl -fsS "$TASK_URL/results/$RESULT_ID" | jq .
```

For repository work, fetch the reported remote ref and verify the exact commit
before using it. Follow the [Git delivery guide](durable-running.md#review-and-deliver-a-result).
A completed task and an accepted result do not prove every claim about the code
or documents: run the relevant acceptance checks against the delivered files.

## How agents work together

For a self-hosted assignment, the service creates a Sandbox from the saved
template, and Agent Sandbox creates its Pod. An init container prepares the
selected Git checkouts. The connector waits at a startup gate until the service
verifies the Pod identity and any required workspace recovery, then connects
tool execution to the provider session.

The coordinator saves a plan before delegating or submitting a successful
final result. It can do the work directly or delegate it. Each delegated
assignment follows its own session and workspace lifecycle. A saved result lets
another member fetch the exact commits, review them when required, and report back. The coordinator submits the final result
when the workflow's completion requirements are satisfied.

The service gives agents workflow tools in addition to their native tools.
These calls create durable records; a model saying it will delegate is not an
assignment until the tool call is accepted.

| Tool | Purpose |
| --- | --- |
| `workflow_plan` | Save the coordinator's plan. |
| `workflow_delegate` | Assign work to an allowed role and select its repositories. |
| `workflow_message` / `workflow_read_message` | Send a message and read exact saved inbox content. |
| `workflow_question` | Ask the caller for information and identify blocked work. |
| `workflow_result` | Save an output and any delivered Git refs and commits. |
| `workflow_review` | Record another member's decision on an exact saved candidate. |
| `workflow_release` | Release a finished worker whose result and responses are settled. |
| `workflow_status`, `workflow_evidence`, `workflow_read_result` | Read progress and saved evidence. |

The provider adapters preserve native agent instructions and add the workflow's
instructions and generated protocol. Task goals supply the particular work.
The generated protocol and schemas live in [instructions.go](../internal/task/instructions.go)
and [tools.go](../internal/task/tools.go); avoid copying them into every role prompt.

For repository work, agents edit and test in separate checkouts. Writable
assignments use `tasks/<task-id>/<member-id>` branches. Agents commit and push
with ordinary Git, then save the full remote ref and commit ID in a result.
They fetch each other's commits when sharing changes.

A member can save an implementation with `complete_task: false`. Only the
coordinator can finish the whole task with `complete_task: true`. Completion
checks the workflow's required work, result dependencies and outstanding
responses.

### Workflow example

A coordinator pushes a fix. A reviewer fetches the candidate in a separate
Sandbox and records a decision. See the [workflow configuration](../test/operationaljourney/catalog.yaml)
and the [test that rejects a review of the wrong commit](../test/operationaljourney/repository_test.go).

![WorkflowTemplate with a coordinator and reviewer, from task submission through Git review, saved results and cleanup.](assets/task-flow-new.gif)

### What happens if the branch moves after review?

A reviewer approves commit `A`. The author pushes commit `B` to the same branch.
With [`reviewRequired: true`](durable-running.md#review-and-deliver-a-result),
**commit `B` needs a new approval** before the coordinator can deliver it.

- A different workflow member must review the candidate from a clean checkout at the exact commits.
- For a change across multiple repositories, one approval must cover the whole set of commits.
- The service checks that each reported commit is reachable from its Git ref.

Agent test reports are labeled `agent_reported`. Run your own CI on the
delivered commits before merging.

Try the [review checks](../internal/coordination/delivery_test.go) from a source
checkout with Go. They need no cluster or provider account.

```sh
go test -v ./internal/coordination -run 'ReviewAndFinalDelivery|CombinedCommitSet'
```

## Storage, recovery and cleanup

| Data | Where it lives |
| --- | --- |
| Task state, commands, assignments and execution history | Temporal. |
| Source code, documents, work-board files and pushed changes | Git remotes. |
| Encrypted history payloads and final evidence | The orchestrator's artifact filesystem. |
| Working files and local edits | The assignment's Sandbox volume. |
| Provider and repository credentials | Deployment-managed Secrets; per-work Secrets are task-owned. |

A service restart resumes recorded work. A lost response from an external API
is handled differently from a confirmed failure: the service checks saved
identities and provider evidence before acting again. A held state means it
cannot safely determine what to do next; repeating the task under a new ID is
not a reliable recovery procedure.

A fresh execution can recover pushed work from its assignment branch or the
pinned starting commit. A replacement Pod on the same verified persistent
workspace can preserve local files. A temporary workspace does not protect
unpushed changes from Pod or volume loss. The
[repository recovery guide](durable-running.md) explains storage choices,
retention, pause and provider-specific recovery.

Normal cleanup closes the task's provider sessions, stops its claimed work
and removes its owned compute.
Reusable native agent definitions, the reusable Anthropic environment and
operator-managed credentials remain. Remote Git branches also remain. Inspection
retention deliberately keeps resources until an explicit cleanup request.

Back up Temporal, the artifact filesystem and its encryption key together, and
protect the Git commits needed by saved results. Artifact files may be needed
for history replay; do not delete them just because a task has finished.

### Investigate a stalled task

Start with the task's reported `temporal_workflow_id`, member `session_id` and
`sandbox_name`. These connect API state to Temporal, the provider and Kubernetes.
Use those exact identities instead of guessing from similar resource names.

| Observation | Next check |
| --- | --- |
| HTTP `202`, but no session | Temporal workers, routing and the member's state/reason. |
| Pod Ready, but no agent progress | Provider connection and workspace preparation. |
| Open question | The exact question ID and the task deadline. |
| Commit pushed, but no delivery | Saved result, outstanding responses and required review. |
| Held member or message | Recorded reason and provider evidence; preserve the ownership records. |
| Resources remain after work ends | Inspection retention, pending cleanup and command state. |

Use [troubleshooting](running.md) for readiness and logs. Restart workers with
the same image and Build ID. To change versions, [reinstall the alpha](deployment.md#reinstall-for-a-new-release).

## Find your way through the code

Start at [runDurable](../cmd/orchestrator/durable.go), which connects the API,
Temporal, provider registry, catalog, workspace access and execution engine.
Then trace one submitted task through these packages:

| Location | What it owns |
| --- | --- |
| [api/openapi.yaml](../api/openapi.yaml) | HTTP request and response contract. |
| [api/v1alpha1](../api/v1alpha1) | Kubernetes catalog resource types. |
| [internal/httpapi](../internal/httpapi) | HTTP validation, receipts and public views. |
| [internal/workflow](../internal/workflow) | Team rules, assignments, messages and result acceptance. |
| [internal/task](../internal/task) | One execution's session, claim, workspace and cleanup lifecycle. |
| [internal/coordination](../internal/coordination) | Agent-facing plans, questions, evidence and reviews. |
| [internal/durable](../internal/durable) | Caller commands, questions and execution permission. |
| [internal/temporalstate](../internal/temporalstate) | Authoritative state updates, revision fences and queue ownership. |
| [internal/temporalexec](../internal/temporalexec) | Durable scheduling and external-operation activities. |
| [internal/openai](../internal/openai), [internal/anthropic](../internal/anthropic) | Provider-specific session, tool and cleanup behavior. |
| [internal/kube](../internal/kube) | Catalog snapshots, Sandbox requests and owned resource access. |
| [internal/repository](../internal/repository), [internal/workspaceio](../internal/workspaceio) | Remote Git verification and in-workspace checkout operations. |
| [internal/temporalpayload](../internal/temporalpayload) | Encrypted payload and archive storage. |
| [config](../config), [hack](../hack), [test](../test) | Deployment configuration, operator scripts and integration fixtures. |

In Temporal, a **workflow** is the durable Go program, an **activity** performs
external work, a **query** reads state, and an **update** validates and saves a
state change. A Kubernetes `WorkflowTemplate` is configuration for a task; it is
not that Go program. Short child-workflow episodes advance assignments without
imposing a separate session lifetime. History rollover continues the same task;
it does not create a new goal or extend its deadline.

## Make a change

Put a change at the layer that owns it. A new task goal belongs in the request;
allowed roles and required work belong in the WorkflowTemplate; reusable native
instructions and tools belong in provider configuration. Skills and project
dependencies must be available in the worker's actual environment.

For service behavior, trace the HTTP or agent-tool entry point through its owner
and add a focused regression check. Save intent before external mutations,
preserve native identities across retries, and keep credentials and raw provider
errors out of public output. Do not treat a timeout as proof that an external
operation never happened.

For changes to queue ownership, session creation, delivery, attempt authority,
Git review or workspace recovery, run `make test-formal`. The source checkout
includes the [rules and examples](../test/formal/README.md). Change the model
and its Go comparison together when the intended contract changes.

Read [AGENTS.md](../AGENTS.md) for repository development instructions. Run the
local checks above and the integration journey that exercises the changed
boundary. For catalog type changes, run `make generate` and the API-server
admission checks. Worker or deployment changes also need image and deployment
verification. Describe what actually ran and any unverified behavior when
handing over the change.
