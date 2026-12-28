# Install with Helm

This installs the orchestrator in one dedicated Kubernetes namespace. It uses
existing provider agents, external Temporal and credentials you supply. The chart
does not provision native agents or submit paid work.

**Changing releases?** The chart rejects in-place upgrades. Follow the
[reinstall procedure](deployment.md#reinstall-for-a-new-release) first.

Use Kubernetes 1.35 or later and Helm 4. The installation journey is tested on
single-node Kind with simulated providers. Production storage, networking and
access control remain deployment responsibilities.

## 1. Install the controllers and CRDs

From this repository or the extracted installation bundle, select your cluster:

```sh
export CONTEXT=YOUR_CLUSTER_CONTEXT
export NAMESPACE=research
bash hack/install-controllers.sh "$CONTEXT"
```

This cluster-admin command installs the Profile and WorkflowTemplate CRDs.
The default hosted installation has no Agent Sandbox dependency. Its
ServiceAccount can read the two catalog types. For a hosted example,
see the [research catalog](../config/research/catalog.yaml).

To run OrchestratorManaged assignments or Git checkouts, append
`--agent-sandbox` to the installer command and set `sandbox.enabled: true`
in Helm values. This adds the controller and extensions at installation
and grants the application its separate compute Role when Helm deploys it.
For CustomerManaged OpenAI execution, configure
`worker.externalWorkerURL` with the [trusted HTTPS endpoint](external-worker.md).
It needs no Sandbox privileges.

Downloads are checked against `config/dependencies/controllers.json`. Conflicting
server-side field ownership is reported; the installer does not force changes.
Run it once per cluster and review the pinned manifests before applying them.

Your cluster must already enforce Kubernetes NetworkPolicy. For a **fresh local
Kind cluster only**, `--development-network-policy` explicitly installs the pinned
development network-policy controller. Do not use that option to replace a cloud
cluster's existing CNI. Repeating the same pinned install is supported.

The orchestrator uses Kubernetes CRDs as configuration. It does not need a separate
provider-provisioning operator. Provision reusable OpenAI/Anthropic resources
through the provider or your existing provisioning system.

The chart deliberately does not own controllers or CRDs. Removing an application
release must not remove another namespace's configuration.

## 2. Prepare Temporal, storage and configuration

Provide a reachable Temporal frontend with Worker Deployment Versioning enabled
and a fresh Temporal namespace. Provide a persistent StorageClass with POSIX hard-link support,
group 65532 write access and `ReadWriteMany` access across worker nodes. Use
`ReadWriteOnce` only for a suitable single-node development installation.

Create the task namespace, then provide these **external** objects in it:

| Object | Required data |
| --- | --- |
| ConfigMap `mao-config` | `providers.json`, `temporal-address`, `temporal-namespace` |
| Secret `mao-secrets` | `ORCHESTRATOR_ENCRYPTION_KEY` and the credential environment variables referenced by `providers.json` |
| Worker credential Secrets | Only the names and keys referenced by OrchestratorManaged Profiles |
| Repository credential Secrets | Names and keys selected by task requests |

See [provider accounts](running.md#provider-accounts) for the account JSON fields.
Use your secret-management system, or `kubectl create secret generic` with
`--from-file`, to install credentials without putting values in command arguments.
Keep secrets out of values files: Helm stores release values in Kubernetes.
The encryption key must remain stable alongside Temporal history and artifact
backups. It is a base64 string representing 32 random bytes.

The application exposes no built-in caller authentication. The chart uses a
ClusterIP Service and an ingress policy allowing only namespaces matching
`orchestration.softcane.io/http-clients=true`. Label only a trusted gateway or
caller namespace. Kubernetes administrators can separately authorize port-forward
access. Configure access control before exposing the API beyond that boundary.

## 3. Install an immutable worker build

Create a non-secret `values.yaml`:

```yaml
worker:
  build: REPLACE_WITH_BUILD_ID
  image: ghcr.io/softcane/managed-agent-orchestrator/orchestrator@sha256:REPLACE_WITH_IMAGE_DIGEST
  replicas: 1
storage:
  className: YOUR_STORAGE_CLASS
  accessMode: ReadWriteMany
  size: 10Gi
```

The chart installs one orchestrator build. Its replicas share the same queues
and artifact volume. Task workspaces come from catalog Profiles. Under `worker`,
use `extraEnv`, `extraVolumes`, `extraVolumeMounts`, `resources` and `sidecars`
to configure the Pod. The chart reserves installation identity variables, primary
volumes and the orchestrator container.

The Build ID must match the image's `--version` output. Official release images
use the full source commit SHA as the Build ID. IDs are at most 40 lowercase
letters, digits or hyphens, beginning and ending with a letter or digit.
Use a fresh ID for every changed image. Check the release's `images.json` for
image digests; repository visibility does not establish GHCR package visibility.

From a source checkout:

```sh
helm install mao charts/managed-agent-orchestrator \
  --kube-context "$CONTEXT" --namespace "$NAMESPACE" --create-namespace \
  --values values.yaml --wait --timeout 5m
```

After an OCI chart has actually been published, use its release version:

```sh
VERSION=REPLACE_WITH_CHART_VERSION
helm install mao \
  oci://ghcr.io/softcane/managed-agent-orchestrator/charts/managed-agent-orchestrator \
  --version "$VERSION" --kube-context "$CONTEXT" --namespace "$NAMESPACE" \
  --create-namespace --values values.yaml --wait --timeout 5m
```

An unpublished alpha will not be pullable. The release's local `.tgz` chart can
also replace the chart path in the first command. The chart creates namespaced
RBAC, the `mao-http` Service, a shared artifact PVC and one Deployment named
`mao-<build>`. Install only one release per task namespace.
To use an empty pre-provisioned volume, set `storage.existingClaim`; the chart then
creates no PVC. Backups and reclaim policies remain your responsibility.

Install your Profiles and WorkflowTemplates. For managed Sandboxes, also
install SandboxTemplates with matching provider-worker images. The [developer guide](developer-onboarding.md#4-configure-the-catalog)
explains those bindings. The image publication workflow gates provider-worker
publication separately; build those images yourself if the release does not
include them. The chart does not embed provider credentials or a default model.

Check readiness through an authorized route:

```sh
kubectl --context "$CONTEXT" -n "$NAMESPACE" port-forward svc/mao-http 8080:8080
```

In another terminal, `curl --fail http://127.0.0.1:8080/readyz` must return HTTP
200. Then submit work through the [task API](http-api.md#submit-a-task).
Readiness proves the service and its dependencies are ready, not that a provider
task has succeeded.

## 4. Uninstall

Stop submissions, finish or cancel tasks, verify cleanup and save results.
Follow the [reinstall checklist](deployment.md#reinstall-for-a-new-release)
before removing workers. Uninstalling the release leaves Temporal history in place.

```sh
helm uninstall mao --kube-context "$CONTEXT" --namespace "$NAMESPACE" --wait
```

The chart retains its `mao-data` PVC using Helm's `keep` policy. A new Helm install
checks for that claim and refuses to adopt it by default. External Secrets,
ConfigMaps, CRDs, controller installations and Git branches are not removed.
Delete retained data only through a separate, deliberate storage operation.
Do not uninstall the shared Agent Sandbox controller or delete its CRDs while
any namespace still uses them.
