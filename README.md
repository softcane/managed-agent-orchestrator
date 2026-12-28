# Managed Agent Orchestrator

**Coordinate existing OpenAI and Anthropic managed agents in one workflow.**

Define a team in a Kubernetes `WorkflowTemplate`. Submit a goal and the
template name over HTTP. The coordinator can work alone or delegate to
the roles you’ve allowed.

[Try it locally](#run-your-first-task) · [Developer guide](docs/developer-onboarding.md) · [HTTP API](docs/http-api.md) · [Install with Helm](docs/helm-installation.md)

For fresh installations, the catalog has two namespaced resources. A
`Profile` selects a customer-owned native agent, account and compute mode.
A `WorkflowTemplate` assigns Profiles to roles. Hosted tasks need no Agent
Sandbox installation. Enable dedicated Sandboxes for Git work or configure
an [external OpenAI worker](docs/external-worker.md).

[Try the recovery example](docs/recovery.md) to see a replacement finish
from an approved brief on the other provider. Fallback is off by default.
This breaking alpha has no migration path for previous catalogs or task histories.

## How a task runs

Suppose your app needs a brief comparing two markets. An OpenAI coordinator
delegates the comparison to an Anthropic researcher, then uses the saved
findings to write the brief. Your app retrieves it over HTTP. Git is optional.

![The market-brief WorkflowTemplate in action. An OpenAI coordinator delegates to an Anthropic researcher, reads the saved findings and returns a brief through the orchestrator.](docs/assets/agent-workflow.gif)

[View the static diagram](docs/assets/agent-workflow.svg)

### Example with Git review

Claude compares the sample bicycle sales figures and pushes `BRIEF.md` to a
task branch. The OpenAI coordinator checks out that commit in a separate
Sandbox, runs the test and reviews the change before returning the brief.

[Run this example](docs/mixed-provider-quickstart.md) · [Workflow YAML](config/mixed-provider/workflow.yaml) · [Task request](config/mixed-provider/task.json)

### Example WorkflowTemplate without Git

This example uses two existing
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

Use `requiredWork` to require saved findings and `dependsOn` to order assignments.
For Git tasks, [require independent review](docs/durable-running.md#review-and-deliver-a-result)
of the exact commits. Your app can [answer questions, pause, resume or cancel](docs/http-api.md).

## Run your first task

| Try | Start here | Provider keys |
| --- | --- | --- |
| Local demo with real Git and Temporal | `make test-integration` | None |
| Kubernetes Sandboxes with simulated agents | [`make test-operational`](docs/first-task.md#try-it-with-simulated-providers) | None |
| One live OpenAI agent | [First task on Kubernetes](docs/first-task.md#run-with-a-live-openai-agent) | OpenAI |
| Two live agents with Git review | [Mixed-provider quickstart](docs/mixed-provider-quickstart.md) | OpenAI and Anthropic |

For the local demo, install [Go](go.mod), a C compiler, Make, Git, Python 3,
the Temporal CLI, Java, curl and shasum. Run `make test-integration` from the repository root.
It simulates agents and workspaces. Look for `PASS` and
[inspect the saved commits](docs/developer-onboarding.md#run-the-local-demo).

[Watch a Git task](docs/assets/task-flow.gif) · [Static diagram](docs/assets/task-flow.png) · [Watch a workflow with a reviewer](docs/developer-onboarding.md#workflow-example)

**Experimental alpha.** [Reinstall for each new release](docs/deployment.md#reinstall-for-a-new-release).
If you have running tasks, finish or cancel them on their original build first.
Keep the HTTP API private and put access control in front of it. It has no built-in authentication.
