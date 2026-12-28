# Kubernetes deployment

**This alpha supports fresh installs only.** To change versions, follow the
[reinstall procedure](#reinstall-for-a-new-release) before deploying.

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
  and create an empty Temporal namespace for the installation. The application connects to a
  private Temporal frontend using an address and namespace. Restrict access to
  that frontend at the infrastructure layer. Keep the Temporal namespace,
  Kubernetes task namespace and encryption key stable for the lifetime of the installation.
- Use a CNI that enforces Kubernetes NetworkPolicies. Install the two
  [catalog CRDs](../config/crd/bases). The
  [namespace and ServiceAccount example](../config/install.yaml) uses
  `research`. Adapt the namespace and binding subject to the target namespace,
  and apply the [Role](../config/rbac/role.yaml) there.
- Choose a persistent CSI StorageClass that supports `ReadWriteMany` across
  nodes, supports POSIX hard links and makes the volume writable to group
  65532. Choose a reclaim policy and backup process for Temporal history and
  the data it references.
  `ReadWriteOnce` is available for single-node disposable tests. Budget
  10 GiB initially and monitor usage and filesystem health.
- Provision the provider accounts, environments and templates required by the
  [provider account configuration](running.md#provider-accounts). Install qualified connector images with the
  [workspace helper and startup gate](../config/workspace/README.md) for
  dedicated Agent Sandbox compute. Keep provider credentials and catalog names
  available while their tasks run.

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

Set `BUILD` to the image's `--version` output. The installer accepts up to
40 lowercase letters, digits and hyphens, with an alphanumeric start and end.
The service rejects a mismatched `--temporal-build`. Record the image digest
and Build ID together. Restart the same release with the same image and Build ID.
The worker refuses to serve a deployment routed to a different build.
The disposable test uses `MAO_DEPLOY_PATCH` for a Deployment JSON patch and
requires Mike Farah's yq v4 and jq. The rendered patch must preserve the
release image, Build ID, and Kubernetes and Temporal routing settings.

Run the Temporal CLI with an address that reaches the same frontend as the
Pod. Set `MAO_TEMPORAL_CLI_ADDRESS` if the CLI needs a local port-forward or
private operator route. Preflight uses the Temporal namespace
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

These commands deploy hosted tasks with read-only catalog access. For
[customer workers](external-worker.md), pass `--external-worker-url HTTPS_URL`
immediately after both `render` and `apply`. The endpoint must be reachable
from the orchestrator Pod and must never contain a credential.

For OrchestratorManaged tasks, including Git checkouts, run these additional
steps **before** preflight and deployment. Use a fresh namespace and the
same ServiceAccount as above.

```sh
bash hack/install-controllers.sh "$CONTEXT" --agent-sandbox
kubectl --context "$CONTEXT" -n "$NAMESPACE" apply -f config/rbac/sandbox.yaml
kubectl --context "$CONTEXT" -n "$NAMESPACE" create rolebinding managed-agent-orchestrator-sandbox \
  --role=managed-agent-orchestrator-sandbox \
  --serviceaccount="$NAMESPACE:managed-agent-orchestrator"
```

Add `--enable-sandbox` immediately after `render` and `apply` in the deployment
commands. In each preflight command, put it after the StorageClass, followed
by any SandboxTemplate names to inspect.

Run preflight with an operator identity that can read the named ConfigMap and
Secret, inspect the cluster and impersonate the application ServiceAccount.
For dedicated compute, preflight inspects managed policy and
Pod identity fields. `MAO_PREFLIGHT_BUILD` checks the rollout, bound claim
and compute flag. The readiness probe checks file writes, hard links and
reads under the service identity. Hosted preflight needs no Pod exec rights.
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

The manifest installer creates the application resources once. It refuses to
reuse an existing Deployment, Service, network policy or artifact claim.
Kubernetes can restart Pods of this installation normally.

## Reinstall for a new release

1. Stop new submissions. Keep the original workers, credentials, catalog and
   storage available until all tasks finish or you cancel them. Run cleanup for
   retained resources and verify closure through the [task API](http-api.md).
2. Save the results you need. Back up the original Temporal history, artifact
   volume, encryption key and Git remotes together. Only the original build
   should resume that history. A new installation starts with no task records,
   receipts or idempotency keys.
3. Check that the old installation has released its provider sessions, work
   claims and dedicated compute. Never point two installations at the same
   Anthropic work queue. If ownership remains uncertain, keep that environment
   isolated and use a separate one for new work.
4. Once cleanup is confirmed, [uninstall the Helm release](helm-installation.md#4-uninstall)
   or remove the old manifest deployment through its owner. Preserve any data
   you still need. Leave shared controllers, CRDs and reusable provider resources
   in place.
5. Install the new release in fresh Kubernetes and Temporal namespaces with
   empty artifact storage and a new encryption key. Apply the current catalog
   schema and recreate the catalog from reviewed configuration. CRDs affect the
   whole cluster. Use a separate cluster if another installation depends on
   incompatible schemas.

## Git access

For repository tasks, allow HTTPS egress from the orchestrator and each selected
SandboxTemplate to the Git remote. See the [Git access guide](durable-running.md#configure-git-access)
for credentials and branch rules.
Back up Git remotes together with Temporal histories, the artifact root and its
encryption key.
