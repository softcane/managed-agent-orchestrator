# Prepare and publish an experimental release

Ship an experimental alpha first. This project has local and live verification
for specific paths, not a production-readiness guarantee. Keep verification results with the exact source SHA in your private release
records. Raw run logs and experiment results are not release assets.

## What the repository produces

- Linux amd64 and arm64 orchestrator images.
- Matching provider-worker images, built and checked on both architectures.
- An OCI-compatible Helm chart, a versioned installation archive and checksums.
- A draft GitHub prerelease with source identity and immutable image receipts.

CI and publishing are separate. [CI](../.github/workflows/ci.yml) runs on pull
requests and `main` with read-only repository permissions. Pushes to `main`
that change only the root README or GIF and PNG files in `docs/assets/`
skip the repeat run. Pull requests, manual runs and releases keep the full checks.

Six jobs start in parallel. One checks Go, generated files, workflow syntax
and dependencies. Two more run isolated Temporal servers. The recovery job
runs formal checks and crash scenarios. The tasks job runs the remaining
tests, then stops Temporal and verifies archive restoration.
The Kind job checks packaging, task lifecycle, storage, fresh installation and
upgrade rejection. Its two clusters share the runner’s Docker build cache.
Two native jobs build and smoke-test the worker and service images on amd64
and arm64. All provider calls use simulators.

The required **Go and Temporal checks** job waits for Go, Temporal and Kind
to pass, then replays both sets of recovery traces. Both image checks are
required separately. Tagged releases build the images once, after verification.

Disposable GitHub-hosted Linux jobs remove unused Android, .NET and Haskell SDKs
to leave room for Go builds and Kind image exports. The cleanup helper refuses
to run on local or self-hosted machines.

[The release workflow](../.github/workflows/release.yml) runs only on a `v*` tag
push. It validates the version, reruns the checks, builds matching architecture
images, publishes their digest-pinned multi-platform indexes and the OCI chart,
and creates a **draft prerelease** with installation assets. Only release jobs
have package-write permissions. No `latest` tag is published.

## Public-release decisions

The project source has an Apache-2.0 license. Before changing repository
visibility, review the complete Git history and all release assets for credentials
and private data. An ignored-file scan of the current checkout is not that review.
Publishing a tag or changing repository/package visibility requires an intentional
release action; routine local packaging does neither.

The native provider CLI binaries have their own distribution terms. The [image-license guide](image-licenses.md) describes the included notices,
dependency inventories and source archives, and the remaining review boundaries. Provider-worker images are therefore
**built and tested but not published by default**. Set the repository variable
`PUBLISH_PROVIDER_WORKERS=true` only after that review permits their distribution.
The orchestrator image and chart can be published independently. A release must
say when users need to build worker images from source.

Use `v0.1.0-alpha.1` for the first candidate. The installation audience must supply
Kubernetes with network-policy enforcement, Temporal, suitable persistent storage,
API access control and provider API access. The chart installs no database,
provider agents or credentials. See [Helm installation](helm-installation.md).

## Prepare locally

From the reviewed source tree:

```sh
make fmt build vet test lint
make generate
git diff --exit-code -- api config/crd/bases
make test-formal
export TEMPORAL_EVIDENCE_DIR="$(mktemp -d)"
export MAO_OPERATIONAL_EVIDENCE="$(mktemp -d)"
make test-integration
make test-operational
make replay-traces
make test-chart test-chart-install
make worker-images test-images
```

The recovery checks use Java, curl and shasum. Chart checks need Helm 4 and
yq v4. Full CI additionally runs pinned actionlint,
ShellCheck and govulncheck. Run `actionlint` and
`shellcheck hack/install-ci-tools.sh hack/ci/*.sh hack/test-integration.sh hack/test-operational.sh` to check the workflows
and their scripts locally. On Linux amd64, `hack/install-ci-tools.sh DIR checks`
installs the pinned linters. The other tool selections are `temporal`, `kind`
and `helm`. Each download is checked against its pinned SHA-256 digest.

Prepare reviewable files without creating a tag or contacting a registry:

```sh
hack/package-release.sh v0.1.0-alpha.1 dist/release-candidate
python3 hack/check-release.py dist/release-candidate
```

Use a new empty output directory. Packaging stamps the requested semantic version
into a temporary chart copy, leaving the source chart unchanged. The output has:

| File | Contents |
| --- | --- |
| `managed-agent-orchestrator-VERSION.tgz` | Helm chart for a fresh installation. |
| `managed-agent-orchestrator-VERSION-install.tar.gz` | Controller installer, pinned dependency metadata, catalog CRDs, deployment helpers and installation guides. |
| `SOURCE.txt` | Source commit, version and whether the working tree was dirty. |
| `SHA256SUMS` | SHA-256 checksums of the prepared artifacts. |

A dirty-tree package is a local preview, not a release candidate. Inspect archive
contents and use a clean, committed revision for publishing. Private run evidence,
`.env`, provider responses and encryption keys must never enter release assets.

## Publish a candidate

1. Review and merge the source change. Require the exact revision's hosted CI
   checks to pass. Local execution alone does not establish hosted CI success.
2. Create and push the intended version tag from that clean revision. **The tag
   push publishes GHCR packages**, even though the GitHub Release remains a draft.
   Do not reuse or move published version tags.
3. Wait for verification, both architecture jobs and the publish job. The image
   Build ID is the full source SHA, and must be used as the chart's worker key.
4. Review the draft's `images.json`, chart receipt, installation files, checksums
   and source SHA. The image indexes are checked for both Linux architectures.
   The workflow refuses to replace an already published GitHub Release.
5. Verify package visibility and anonymous pulls from a clean environment if the
   release is intended to be public. Repository visibility does not imply GHCR
   package visibility. Install the exact chart and image digests from the draft.
6. Publish the draft only after the release notes and installation proof have
   been reviewed. Leave limitations and any failed verification explicit.

Images are under `ghcr.io/softcane/managed-agent-orchestrator/`. Charts are under
`oci://ghcr.io/softcane/managed-agent-orchestrator/charts/managed-agent-orchestrator`.
The OCI chart version omits the Git tag's leading `v`. Release notes list only the
images actually published; missing provider images are not silently assumed.

Alpha releases require a [fresh installation](deployment.md#reinstall-for-a-new-release).
Ship the matching image, chart, CRDs and installation instructions together.
