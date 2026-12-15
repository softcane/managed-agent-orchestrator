# Managed Agent Orchestrator Helm chart

Use one release per dedicated task namespace. The chart owns namespaced RBAC,
the HTTP Service, artifact storage and explicit worker-build Deployments.
Temporal, provider configuration, credential Secrets, controllers and CRDs are
external prerequisites.

Start with [the installation guide](https://github.com/softcane/managed-agent-orchestrator/blob/main/docs/helm-installation.md).
`activeBuild` and `workers` are required; the empty defaults intentionally cannot
start an installation with guessed images or credentials. Release images should
be selected by digest, with their full source SHA as the Build ID.

The first install accepts exactly one build to establish Temporal routing. Add
other builds with a subsequent upgrade. For restoration, start Temporal's
already-current build first and keep admissions blocked until all needed builds
and data are restored.

Do not replace an old worker build while Temporal histories still need it. Add
the new worker, promote with `worker-rollout.sh`, reconcile `activeBuild`, then
retire the old worker only when Temporal reports it drained. `helm rollback`
does not coordinate that routing. Uninstall retains the data PVC; callers must
finish task cleanup before uninstalling.
