# Run and troubleshoot the orchestrator

Use the [deployment guide](deployment.md) to install the service. Each instance
serves one Kubernetes task namespace. A task freezes its WorkflowTemplate and
permitted Profiles at admission. Catalog edits apply to future tasks.

## Provider accounts

Set the Profile's `account` to a provider account name from the deployment's
JSON configuration. The configuration references environment variable names.
Store the referenced credentials in a Secret. These account names are
illustrative; they must match the Profiles you install. For Anthropic self-hosted
execution, also set `environmentKeys` to a map from native environment ID to the
environment variable holding that environment key. Keep those values in Secrets.

```json
{
  "accounts": [
    {"name": "openai-research", "provider": "openai", "apiKeyEnv": "OPENAI_API_KEY"},
    {"name": "claude-research", "provider": "anthropic", "apiKeyEnv": "ANTHROPIC_API_KEY"}
  ]
}
```

Provision reusable provider agents and any referenced provider environments
separately, and put their native IDs into the catalog. For dedicated compute, configure SandboxTemplates, the
provider-specific work credentials and enforced network policies. The
[installation guide](helm-installation.md) shows the
catalog and templates.

For files that must survive replacement of a Sandbox Pod, configure a
[dedicated workspace PVC](durable-running.md#dedicated-workspace-storage).

## Diagnose readiness and progress

1. Call `/healthz` to check that HTTP responds. Call `/readyz` before admitting
   tasks. A 503 from readiness means the service is starting, draining or a
   checked dependency is unavailable. Readiness checks worker status, Temporal
   connectivity and writable artifact storage.
2. Read the orchestrator container's JSON logs. For a `readiness_changed`
   event, `temporal_unavailable` points to Temporal connectivity and
   `storage_unavailable` points to the artifact volume. Use the
   startup build identity and Kubernetes Pod events to check the deployed image
   and configuration. Check Temporal queue routing when an admitted task stalls.
3. For an admitted task, read its status, commands, questions and audit
   collection. Follow the reported Temporal workflow ID. For dedicated compute,
   inspect the task-owned Sandbox and Pod alongside the member state. A ready
   Sandbox Pod confirms compute availability. The task also needs the native
   provider connection and any required Git checkout or workspace restoration.
4. If a provider mutation remains unresolved, retain its task and provider
   ownership evidence for inspection. Use the task API to request cancellation
   or release resources retained for inspection.

The default listener is loopback. The Kubernetes deployment listens on a
non-loopback address with `--allow-non-loopback` and exposes a private Service.
Use the access controls described in the deployment guide.

## Verify with simulated providers

Follow the [developer verification commands](developer-onboarding.md#local-development).
The operational harness prints its evidence directory or uses
`MAO_OPERATIONAL_EVIDENCE` when set. Record the command, outcome and evidence
location. Keep run records outside the public source tree.
