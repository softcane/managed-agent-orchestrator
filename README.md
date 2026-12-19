# Managed Agent Orchestrator

**Coordinate existing OpenAI and Anthropic managed agents in one workflow.**

Define a team in a Kubernetes `WorkflowTemplate`. Submit a goal and the
template name over HTTP. The coordinator can work alone or delegate to
the roles you’ve allowed.

[Try it locally](#run-your-first-task) · [Developer guide](docs/developer-onboarding.md) · [HTTP API](docs/http-api.md) · [Install with Helm](docs/helm-installation.md)

## How a task runs

Suppose your app needs a brief comparing two markets. An OpenAI coordinator
delegates the comparison to an Anthropic researcher, then uses the saved
findings to write the brief. Your app retrieves it over HTTP. Git is optional.

![The market-brief WorkflowTemplate in action. An OpenAI coordinator delegates to an Anthropic researcher, reads the saved findings and returns a brief through the orchestrator.](docs/assets/agent-workflow.gif)

[View the static diagram](docs/assets/agent-workflow.svg)

### Example WorkflowTemplate

This Kubernetes custom resource (CR) uses two existing
[Profiles](docs/developer-onboarding.md#4-configure-the-catalog) in the same
namespace. Replace `openai-lead` and `claude-research` with your Profile names.
Each Profile selects an agent, account and environment.

```yaml
apiVersion: orchestration.softcane.io/v1alpha1
kind: WorkflowTemplate
metadata:
  name: market-brief
spec:
  timeout: 30m
  reviewRequired: false
  coordinator:
    profileRef:
      name: openai-lead
    instructions: >
      Assign "comparison" to the researcher.
      Write a brief using the saved findings.
    outputKinds:
      brief: Text
  roles:
    - name: researcher
      profileRef:
        name: claude-research
      instructions: Compare the two markets.
      outputKinds:
        findings: Text
  requiredWork:
    - key: comparison
      role: researcher
```

Applying the template defines the team. To start a task, send this request
body to the [task API](docs/http-api.md#submit-a-task).

```json
{
  "workflow": "market-brief",
  "goal": "Compare the bicycle markets in Sweden and Germany.",
  "checkout": []
}
```

You configure the agents’ tools and permissions. The orchestrator manages
sessions, routes messages, saves results and cleans up task resources.

## What you can control

- **Delegation.** Use `dependsOn` to require a successful result from each
  prerequisite role before assigning work. The coordinator or an authorized
  team member decides when to delegate.
- **Completion.** Use `requiredWork` to name mandatory assignments. In the
  example, the coordinator must cite the researcher’s successful result for
  `comparison` before it can report success.
- **Human input.** Answer questions, pause, resume or cancel through the
  [HTTP API](docs/http-api.md). Temporal preserves task progress and open
  questions across service restarts.
- **Workspaces.** Run commands in a provider-hosted environment or your own
  Kubernetes Sandbox. Each assignment that checks out a repository requires
  its own Sandbox.
- **Git review.** Set `reviewRequired: true` to require another
  member’s approval of the [exact commits](docs/durable-running.md#review-and-deliver-a-result)
  across repositories. Run your own checks before merging.

## Run your first task

Try a two-repository fix with real Git and Temporal. The demo restarts the
service while a question is open, answers it and checks the reviewed commits.
It simulates providers and workspaces, so you need no provider credentials
or Kubernetes cluster.

You'll need [Go](go.mod), a C compiler, Make, Git, Python 3 and the Temporal
CLI. Run the demo from the repository root.

```sh
make test-integration
```

Look for `PASS` and the printed evidence directory.
[Inspect the saved commits](docs/developer-onboarding.md#run-the-local-demo)
or [run the service on Kubernetes](docs/first-task.md).

[Watch a Git task](docs/assets/task-flow.gif) · [Static diagram](docs/assets/task-flow.png) · [Watch a workflow with a reviewer](docs/developer-onboarding.md#workflow-example)

**Experimental alpha.** The HTTP API has no built-in authentication. Keep it
private and put access control in front of it.
