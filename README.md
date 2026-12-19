# Managed Agent Orchestrator

**Run OpenAI and Anthropic coding agents in one workflow. Get back the exact Git commits to review.**

Submit a goal over HTTP, such as updating an API and its client across two
repositories. A coordinator can do the work or delegate it to other agents.

[Try it locally](#run-your-first-task) · [Developer guide](docs/developer-onboarding.md) · [HTTP API](docs/http-api.md) · [Install with Helm](docs/helm-installation.md)

![Your app submits a task. The orchestrator starts an agent, which pushes a Git commit. Your app fetches the saved result.](docs/assets/task-flow.gif)

[Static diagram](docs/assets/task-flow.png) · [Watch a workflow with a reviewer](docs/developer-onboarding.md#workflow-example)

## Why use Managed Agent Orchestrator?

- **Mix providers.** Assign OpenAI and Anthropic agents different roles in the same task.
- **Resume after restarts.** Temporal preserves task progress and pending questions.
- **Require review.** Tie approval to the exact Git commits delivered across repositories.
- **Separate workspaces.** Each assignment that checks out code gets its own Kubernetes Sandbox.
- **Stay in control.** Answer questions, pause, resume or cancel a task through the API.

## Run your first task

Try a two-repository task with real Git and Temporal. The demo simulates
providers and workspaces, so you need no provider credentials or Kubernetes
cluster.

You'll need [Go](go.mod), a C compiler, Make, Git, Python 3 and the Temporal
CLI. Run the demo from the repository root.

```sh
make test-integration
```

Look for `PASS` and the printed evidence directory.
[Inspect the saved commits](docs/developer-onboarding.md#run-the-local-demo)
or [run the service on Kubernetes](docs/first-task.md).

**Experimental alpha.** The HTTP API has no built-in authentication. Keep it
private and put access control in front of it. Review changes before merging.
