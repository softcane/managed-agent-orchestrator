# Kubernetes deployment and worker upgrades

Run one orchestrator installation per dedicated Kubernetes task namespace. It
serves an HTTP API and polls the workflow and activity queues in an external
Temporal Service. The API writes durable task state to Temporal. A shared
filesystem holds encrypted overflow payloads and final evidence. Git remotes retain
the commits that task results reference.

For Helm, follow the [Helm installation guide](helm-installation.md). The commands
below describe the existing manifest-based path; choose one owner for an
installation rather than applying both over the same resources.

## Prerequisites

- Run the deployment commands from the repository root with Bash, kubectl, jq
  and a Temporal CLI that supports Worker Deployments.
- Install a durable Temporal Service with Worker Deployment Versioning enabled
  and create a namespace for the installation. The application connects to a
  private Temporal frontend using an address and namespace. Restrict access to
  that frontend at the infrastructure layer. Keep the Temporal namespace,
  Kubernetes task namespace and encryption key stable across releases.
- Install the Agent Sandbox controller and extensions alongside a CNI that
  enforces Kubernetes NetworkPolicies. Install the orchestrator's
  [catalog CRDs](../config/crd/bases). The
  [namespace and ServiceAccount example](../config/install.yaml) uses
  `research`. Adapt the namespace and binding subject to the target namespace,
  and apply the [Role](../config/rbac/role.yaml) there.
- Choose a persistent CSI StorageClass that supports `ReadWriteMany` across
  nodes, supports POSIX hard links and makes the volume writable to group
  65532. Versions share the claim during an upgrade. Choose a reclaim policy
  and backup process for Temporal history and the data it references.
  `ReadWriteOnce` is available for single-node disposable tests. Budget
  10 GiB initially and monitor usage and filesystem health.
- Provision the provider accounts, environments and templates required by the
  [provider account configuration](running.md#provider-accounts). Install qualified connector images with the
  [workspace helper and startup gate](../config/workspace/README.md) for
  dedicated Agent Sandbox compute. Keep provider credentials and catalog names
  needed by active histories available during an upgrade.

The API has no built-in caller authentication. Authorize all permitted callers
at the deployment boundary. The standard Service uses ClusterIP. The included
ingress NetworkPolicy admits TCP 8080 from namespaces labeled
`orchestration.softcane.io/http-clients=true`. Apply that label only to dedicated
caller or authenticated gateway namespaces. Verify policy enforcement with the
deployed CNI. Kubernetes administrators can grant port-forward and exec
permissions independently of that policy. Restrict those permissions and keep
provider credentials in the orchestrator's trusted namespace.

## Configure and deploy

Create a ConfigMap called `mao-config` with these keys.

| Key | Value |
| --- | --- |
| `providers.json` | Provider account configuration containing credential environment variable references. See [provider accounts](running.md#provider-accounts). |
| `temporal-address` | Private frontend address, including the port |
| `temporal-namespace` | Temporal namespace provisioned for this installation |

Create a Secret called `mao-secrets` with the keys referenced in
`providers.json` and `ORCHESTRATOR_ENCRYPTION_KEY`, a base64 string
representing 32 random bytes. Supply values through your secret management
workflow. Back up the encryption key securely together with the recovery plan
for Temporal and `mao-data`. Use stable config and Secret keys, and retain the
old referenced credentials while their workers or histories need them.

Use the orchestrator image index digest from the [tagged release workflow](../.github/workflows/release.yml).
For a local build, run `make image BUILD_VERSION="$(git rev-parse HEAD)" IMAGE="$IMAGE"`
and make that image available to your cluster.

Choose a unique release Build ID of up to 40 lowercase letters, digits and
hyphens, with an alphanumeric start and end. For production, identify the image
by digest and record the Build ID alongside the digest in the release
provenance. Use the same Build ID for a restart of the same release. Build ID
changes create separate Kubernetes Deployments and Temporal poller versions.
The disposable test uses `MAO_DEPLOY_PATCH` for a Deployment JSON patch and
requires Mike Farah's yq v4 and jq. The rendered patch must preserve the
release image, Build ID, and Kubernetes and Temporal routing settings.

Run the Temporal CLI with an address that reaches the same frontend as the
Pod. Set `MAO_TEMPORAL_CLI_ADDRESS` if the CLI needs a local port-forward or
private operator route. Preflight and worker rollout use the Temporal namespace
in `mao-config`.

```sh
# Apply the namespace, ServiceAccount, RoleBinding, ConfigMap and Secret first.
kubectl --context "$CONTEXT" apply -f config/crd/bases
kubectl --context "$CONTEXT" -n "$NAMESPACE" apply -f config/rbac/role.yaml
hack/preflight.sh "$CONTEXT" "$NAMESPACE" "$STORAGE_CLASS"
hack/deploy.sh render "$CONTEXT" "$NAMESPACE" "$BUILD" "$IMAGE" "$STORAGE_CLASS"
hack/deploy.sh apply "$CONTEXT" "$NAMESPACE" "$BUILD" "$IMAGE" "$STORAGE_CLASS"
kubectl --context "$CONTEXT" -n "$NAMESPACE" rollout status "deployment/mao-$BUILD" --timeout=5m
MAO_PREFLIGHT_BUILD="$BUILD" hack/preflight.sh "$CONTEXT" "$NAMESPACE" "$STORAGE_CLASS"
```

Run preflight with an operator identity that can read the named ConfigMap and
Secret, inspect the cluster and impersonate the application ServiceAccount.
For dedicated compute, append the installed SandboxTemplate names after the
StorageClass in each preflight command. Preflight inspects managed policy and
Pod identity fields. `MAO_PREFLIGHT_BUILD` also requires operator exec access
and checks that UID 65532 can write, hard-link and read a temporary file in
the artifact root on the bound claim.
Set `MAO_PREFLIGHT_LOCAL_IMAGES=1` to execute the helper's status operation
inside each locally loaded template image as its configured image user, with
Docker networking disabled.
That local image check uses the Docker host architecture. The deployed
readiness probe checks worker health, Temporal connectivity and write access to
the artifact directory. The separate liveness probe
monitors the HTTP process. Provider sessions and resource ownership are
exercised by the disposable simulator journeys.

First startup registers both queues and bootstraps the current Temporal build
when the deployment has never been routed. The initial Service selects that
Build ID. An operator can access the API through an authorized route such as
this port-forward. Leave it running and check readiness from another terminal.

```sh
kubectl --context "$CONTEXT" -n "$NAMESPACE" port-forward svc/mao-http 8080:8080
```

```sh
curl --fail http://127.0.0.1:8080/readyz
```

With GitOps, manage the shared claim, policy, Service and each versioned
Deployment as distinct objects. Keep the Service's build selector aligned with
promotion. Pruning an older Deployment removes the corresponding pollers, so
retain it while Temporal still needs it.

## Promote, roll back and retire

1. Confirm that the old and new versions share compatible HTTP contracts,
   Temporal workflow inputs and archive formats during the transition. Render
   and apply a new Build ID and image. The new Deployment starts
   alongside the existing one and registers both queues. The existing Service
   and claim remain in place. Wait for the new Deployment and run the
   post-deploy preflight.
2. Serialize routing and retention operations for each installation. Promote
   the new build explicitly. The command waits for ready replicas, verifies
   both queues are registered, updates Temporal current routing and switches
   the Service selector. These are two separate writes. Rerun the same
   promotion if a failure occurs between them.
3. Keep both versions running. Existing workflows and their activities are
   pinned to the serving Build ID. To roll back new admissions, promote the old
   build while both Deployments are ready. Work already pinned to the newer
   build still requires those pollers.
4. Retire an old version only after Temporal reports it as drained. The helper
   checks both routing systems and scales the Deployment to zero. The
   Deployment object retains its image and Build ID. An Anthropic environment
   reservation can keep its queue workflow open after a task completes.
   Its pinned build may remain Draining indefinitely, including when no
   ordinary task appears active. Keep that build polling to preserve
   reservation ownership and claim quarantine.

```sh
hack/worker-rollout.sh promote "$CONTEXT" "$NAMESPACE" "$NEW_BUILD"
hack/worker-rollout.sh retire "$CONTEXT" "$NAMESPACE" "$OLD_BUILD"
```

On recovery, restore the same key, Temporal history and the matching
filesystem backup. Recreate each version required by retained pinned
histories using its original image and Build ID. The shared claim and Temporal
data remain under the deployment owner's backup and retention policies.

## Repository task upgrade

The direct Git API and runtime introduce a breaking change. Before routing
new repository tasks to this release, drain tasks admitted by the earlier
runtime on their original worker build. Keep their original catalog, worker
images, storage and credentials available until task cleanup and any required
artifact retrieval finish. Follow Temporal's reported drain status before
retiring those pollers. Start new repository work with the `repositories` map
and an explicit coordinator `checkout` list. Old histories require the
previous runtime and its storage.

For repository tasks, allow HTTPS egress from the orchestrator and each selected
SandboxTemplate to the Git remote. See the [Git access guide](durable-running.md#configure-git-access)
for credentials and branch rules.
Back up Git remotes together with Temporal histories, the artifact root and its
encryption key.
