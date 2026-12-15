# Install with Helm

This installs the orchestrator in one dedicated Kubernetes namespace. It uses
existing provider agents, external Temporal and credentials you supply. The chart
does not provision native agents or submit paid work.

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

This cluster-admin command installs the pinned Agent Sandbox controller and
extensions, applies the orchestrator's four catalog CRDs, and waits for readiness.
Downloads are checked against `config/dependencies/controllers.json`. Conflicting
server-side field ownership is reported; the installer does not force changes.
Run it once per cluster, and review the pinned manifests before controller upgrades.

Your cluster must already enforce Kubernetes NetworkPolicy. For a **fresh local
Kind cluster only**, `--development-network-policy` explicitly installs the pinned
development network-policy controller. Do not use that option to replace a cloud
cluster's existing CNI. Repeating the same pinned install is supported.

The orchestrator uses Kubernetes CRDs as configuration. It does not need a separate
provider-provisioning operator. Provision reusable OpenAI/Anthropic resources
through the provider or your existing provisioning system.

The chart deliberately does not own controllers or CRDs. Removing an application
release must not remove another namespace's configuration. Helm also does not
normally upgrade CRDs in its `crds/` directory; see [Helm's CRD guidance](https://helm.sh/docs/chart_best_practices/custom_resource_definitions/).

## 2. Prepare Temporal, storage and configuration

Provide a reachable Temporal frontend with Worker Deployment Versioning enabled
and a namespace. Provide a persistent StorageClass with POSIX hard-link support,
group 65532 write access and `ReadWriteMany` access across worker nodes. Use
`ReadWriteOnce` only for a suitable single-node development installation.

Create the task namespace, then provide these **external** objects in it:

| Object | Required data |
| --- | --- |
| ConfigMap `mao-config` | `providers.json`, `temporal-address`, `temporal-namespace` |
| Secret `mao-secrets` | `ORCHESTRATOR_ENCRYPTION_KEY` and the credential environment variables referenced by `providers.json` |
| Worker credential Secrets | Names and keys referenced by your self-hosted Profiles |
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
activeBuild: REPLACE_WITH_BUILD_ID
workers:
  REPLACE_WITH_BUILD_ID:
    image: ghcr.io/softcane/managed-agent-orchestrator/orchestrator@sha256:REPLACE_WITH_IMAGE_DIGEST
    replicas: 1
storage:
  className: YOUR_STORAGE_CLASS
  accessMode: ReadWriteMany
  size: 10Gi
```

Each `workers` entry is a version of the orchestrator service. Agent workspaces
are created later from the catalog Profiles when tasks run. The first install
accepts exactly one build, preventing several new builds from racing to establish
Temporal's initial route. Add other builds through a later upgrade.

When restoring existing Temporal history, install its already-current build first,
then restore every other build still needed by that history. Keep admissions
blocked until the required pollers, original encryption key and artifact data
are available. The chart cannot discover Temporal's current route for you.

The Build ID must match the image's `--version` output. Official release images
use the full source commit SHA as the Build ID. IDs are at most 40 lowercase
letters, digits or hyphens, beginning and ending with a letter or digit.
Use a fresh ID for every changed image. Check the release's `images.json` for
image digests; repository visibility does not establish GHCR package visibility.

From a source checkout:

```sh
helm upgrade --install mao charts/managed-agent-orchestrator \
  --kube-context "$CONTEXT" --namespace "$NAMESPACE" --create-namespace \
  --values values.yaml --wait --timeout 5m
```

After an OCI chart has actually been published, use its release version:

```sh
VERSION=0.1.0-alpha.1
helm upgrade --install mao \
  oci://ghcr.io/softcane/managed-agent-orchestrator/charts/managed-agent-orchestrator \
  --version "$VERSION" --kube-context "$CONTEXT" --namespace "$NAMESPACE" \
  --create-namespace --values values.yaml --wait --timeout 5m
```

An unpublished alpha will not be pullable. The release's local `.tgz` chart can
also replace the chart path in the first command. The chart creates namespaced
RBAC, the `mao-http` Service, a shared artifact PVC and one Deployment named
`mao-<build>` per entry in `workers`. Install only one release per task namespace.
To use a pre-provisioned volume, set `storage.existingClaim`; the chart then
creates no PVC. Backups and reclaim policies remain your responsibility.

Add your catalog resources and SandboxTemplates, using matching provider-worker
images. The [developer guide](developer-onboarding.md#4-configure-the-catalog)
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

## 4. Add, promote and retire builds

A normal rolling replacement would remove pollers needed by pinned Temporal
histories. Keep old builds explicit in your values:

```yaml
activeBuild: old-build
workers:
  old-build:
    image: registry.example/orchestrator@sha256:OLD_DIGEST
    replicas: 1
  new-build:
    image: registry.example/orchestrator@sha256:NEW_DIGEST
    replicas: 1
```

1. Add the new build and run `helm upgrade` with the full values file. Keep
   `activeBuild` set to the old build. Both Deployments now run.
2. Provide the Temporal CLI access to the same frontend. If it needs a local
   port-forward, set `MAO_TEMPORAL_CLI_ADDRESS`. Promote explicitly:

   ```sh
   bash hack/worker-rollout.sh promote "$CONTEXT" "$NAMESPACE" new-build
   ```

3. Set `activeBuild: new-build` in your values and run `helm upgrade` again.
   This records the confirmed route in Helm. Keep the old worker entry running
   until Temporal reports it drained. Serialize promotion and Helm changes.
4. Use `worker-rollout.sh retire` to check drainage and scale down the old build.
   Then set its values entry to `replicas: 0`, or remove it in a later Helm upgrade.
   Do not delete the entry before retirement. Anthropic queue histories can keep
   an older build needed even after visible tasks finish.

During cluster-connected installs/upgrades, the chart rejects changing a build's
image or artifact claim, removing or scaling a running build to zero before
retirement, or changing the Service selector before promotion. Offline `helm template` cannot perform those live checks;
supply `--kube-version 1.35.0` when using a Helm client with an older rendering
default, and `--is-upgrade` when rendering values containing several builds. The chart does not query Temporal or prove a build has drained: the
retirement command owns that check. Manually scaling a Deployment to zero is
not a substitute for checking drainage.

Do not use `helm rollback` to roll back application routing. It reapplies an old
manifest without coordinating Temporal. Promote the previous build with the
rollout helper, then reconcile your full Helm values. Do not use pruning or
uninstall to remove workers still required by histories.

Per-build `extraEnv`, `extraVolumes`, `extraVolumeMounts`, `resources` and
`sidecars` support administrator-managed certificates and operational extensions.
Do not change an active build's Pod settings casually; that restarts its Pods.
Use a new build entry for material workload changes. Reserved installation
identity variables, primary volumes and the orchestrator container cannot be
replaced through those extension values.

## 5. Uninstall deliberately

Stop admissions, finish or cancel tasks, and confirm cleanup. Retain every
worker still needed by Temporal histories, including queue histories. Back up
Temporal, the artifact volume and its key before removing an installation.

```sh
helm uninstall mao --kube-context "$CONTEXT" --namespace "$NAMESPACE" --wait
```

The chart retains its `mao-data` PVC using Helm's `keep` policy. External Secrets,
ConfigMaps, CRDs, controller installations and Git branches are not removed.
Delete retained data only through a separate, deliberate storage operation.
Do not uninstall the shared Agent Sandbox controller or delete its CRDs while
any namespace still uses them.
