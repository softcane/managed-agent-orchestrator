# Managed Agent Orchestrator Helm chart

Use one release per dedicated task namespace. The chart owns namespaced RBAC,
the HTTP Service, artifact storage and one worker Deployment. Temporal, provider
configuration, credential Secrets, controllers and CRDs are external prerequisites.

The default serves `ProviderHosted` Profiles with access to the catalog. Set
`sandbox.enabled=true` for `OrchestratorManaged` Profiles and Git workspaces.
Install Agent Sandbox before enabling it. For `CustomerManaged` OpenAI
Profiles, set `worker.externalWorkerURL` to the trusted HTTPS endpoint.
Follow the [external worker protocol](https://github.com/softcane/managed-agent-orchestrator/blob/main/docs/external-worker.md).

Set `worker.image` to the release image digest reference and `worker.build` to
its full source SHA. The Build ID pins work to the matching worker image.
Follow the [installation guide](https://github.com/softcane/managed-agent-orchestrator/blob/main/docs/helm-installation.md).

Each alpha release requires a fresh install. The chart rejects Helm upgrades.
Before uninstalling, stop admissions, finish task and provider cleanup and save
required results. Helm retains the chart-created `mao-data` PVC. Use a new
Kubernetes namespace, empty Temporal namespace, empty artifact volume and a new
encryption key for the next installation.
