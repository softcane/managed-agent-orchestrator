# Sandbox Git checkouts and connector images

The orchestrator adds an init container to prepare selected Git checkouts under
`<working_dir>/repos/<alias>` before the connector starts. Both containers use
the SandboxTemplate's shared writable workspace volume. Repository credentials
are projected as read-only Secret files into the init container and connector.
The Git helper supplies credentials for the matching repository URL. Agents
can use Git directly from their checkouts.

Build and test both worker images for the cluster's node architecture.

```sh
export TARGETARCH=arm64 # or amd64
./hack/build-images.sh
./hack/test-images.sh
```

The default tags are `mao-openai-workspace:local-$TARGETARCH` and
`mao-anthropic-workspace:local-$TARGETARCH`. Both scripts accept
`OPENAI_WORKER_IMAGE` and `ANTHROPIC_WORKER_IMAGE` overrides. Tagged releases
can publish both architectures after redistribution review in the [release workflow](../../.github/workflows/release.yml).
Use the reported image index digest for SandboxTemplates.

The Anthropic image uses `STOPSIGNAL SIGKILL` so infrastructure-driven Pod
replacement does not turn the native CLI's SIGTERM handler into cancellation of
the provider work claim. The orchestrator owns explicit provider stop and cleanup.
The OpenAI image retains its normal stop signal. `hack/test-images.sh` checks
both image metadata and actual container stop behavior. Crash recovery preserves
the verified workspace; it does not run native shutdown-time memory syncing.
See [Anthropic worker shutdown behavior](https://platform.claude.com/docs/en/managed-agents/self-hosted-sandboxes-operations).

Both images use digest-pinned Debian Bookworm and a digest-pinned official Go
toolchain. Debian supplies Git, Python with virtual environments, GCC, Make,
Bash, ripgrep, jq and curl. They run as UID/GID 10001 with a writable
`/home/worker` and `/workspace`.

- OpenAI uses the official Codex CLI `0.172.0-alpha.2` release, with the archive
  SHA-256 checked for each architecture. OpenAI's `codex-universal` is a reference
  Codex environment with roughly 10 GB of compressed layers per architecture.
  The CLI distribution provides the required `codex exec-server` flags directly.
  [Codex Universal](https://github.com/openai/codex-universal) · [Codex release](https://github.com/openai/codex/releases/tag/rust-v0.172.0-alpha.2)
- Anthropic uses the official `ant` `2.12.0` release, also verified by archive
  SHA-256. The published `cma-sandbox:0.1.1` ships `ant` `2.5.0`, lacks Git,
  Python and Go, and its worker help advertises `ANTHROPIC_WORK_SECRET_FILE`.
  The orchestrator injects `ANTHROPIC_WORK_SECRET`; the current CLI help
  advertises the separate `--work-secret-file` option. The separate runtime image uses Debian's trust store and the
  SandboxTemplate's NetworkPolicy for egress.
  [Anthropic sandbox docs](https://platform.claude.com/docs/en/managed-agents/self-hosted-sandboxes-per-session) · [Anthropic CLI release](https://github.com/anthropics/anthropic-cli/releases/tag/v2.12.0)

The image installs the native connector as `codex.real` or `ant.real`.
The wrapper at the normal command path waits on the service's per-Pod gate,
then replaces itself with the native connector. It exits after five minutes
if restoration has yet to be released.

Set the selected connector container's image to the worker image and add this
environment entry to its administrator-authored SandboxTemplate:

```yaml
env:
  - name: MAO_POD_UID
    valueFrom:
      fieldRef:
        fieldPath: metadata.uid
```

The service verifies the saved Sandbox UID, NetworkPolicy UID, work Secret UID, Pod
controller reference and Pod UID before it executes the workspace helper. The
helper checks the downward-API UID to reject a same-name Pod replacement between
lookup and exec. An absent helper or identity field blocks the operation.
Compute readiness and provider connection have separate checks.

With a [dedicated workspace PVC](../../docs/durable-running.md#dedicated-workspace-storage),
the service also checks the actual mounted claim is Bound and controlled by the
saved Sandbox UID. The claim survives Pod replacement; the Pod-scoped startup
gate still requires preparation before the replacement connector can run.

Before release, `Workspace.Prepared` reports the current Pod UID and whether
that Pod's startup gate has already been released. The service calls
`Workspace.Release` after workspace readiness and recovery checks. The helper
writes a gate outside the repository, named for that Pod UID. A replacement
Pod has its own gate. The same verified workspace volume preserves its files
across Pod replacement.

The service verifies result refs against the remote. When a reviewer records
a decision, the helper checks clean Git status and exact commits in the
reviewer's checkout. Tests run through the agent's regular shell.
See [repository work and review](../../docs/durable-running.md).

`hack/test-durable-workspace.sh` creates a disposable Kind cluster with Agent
Sandbox and network-policy enforcement. It exercises workspace preparation and
gated startup with a simulated connector. The harness writes evidence to the
directory printed on exit, or to `MAO_WORKSPACE_EVIDENCE` when set.

The service has namespace-scoped `pods/exec` permission; sandboxes must not receive
that Kubernetes identity or downstream action credentials. Install the
[service Role](../rbac/role.yaml) only in its dedicated task namespace.
