# Licenses and dependency material in images

The project's own code is Apache-2.0. Provider executables, language runtimes
and operating-system packages retain their own licenses. Do not describe the
whole image as exclusively Apache-2.0.

Every image includes `/licenses`:

| Directory | Contents |
| --- | --- |
| `managed-agent-orchestrator/` | This project's license. |
| `orchestrator/` or `mao-workspace/` | Go dependency notices, a license report and binary build information; Go's LICENSE and PATENTS. |
| `os/` | Installed Debian package versions, copyright files, common license texts and checksum-verifiable matching source archives. |
| `codex/` | The pinned Codex LICENSE and NOTICE, Linux dependency inventory, readable third-party notices, selected upstream notice files, native-library notices and reciprocal-license source archives. |
| `anthropic-cli/` | The pinned ant LICENSE and retained LICENSE-MIT, its Go dependency notices and the actual binary's build information. |

Debian source archives travel with the image, so recipients can obtain the exact
installed packages' source and Debian patches directly. This increases image
size. The collector fails if copyright files or matching source packages cannot
be obtained. Source archive checksums are checked against the Debian descriptors.
The build uses signed Debian repositories and does not disable signature checks.

Go notices are generated with `go-licenses` v2.0.1 for the target platform.
The image check compares the executable's embedded module list with the license
report and verifies that notice files exist. Unknown licenses are not ignored.
Provider versions and command interfaces remain unchanged.

The Codex inventory is deliberately broader than one executable: it covers the
Linux workspace graph, including build-time dependencies. It is not a precise
linked-binary SBOM. The release tag stamps the workspace version while retaining
a lockfile with workspace version `0.0.0`; license analysis normalizes only that
version in a temporary audit copy and requires the lockfile to remain unchanged.
`cargo-about` v0.9.3 resolves license expressions with `--workspace --locked --fail`
and both `--target x86_64-unknown-linux-musl` and
`--target aarch64-unknown-linux-musl`. Keep `--workspace`: the upstream default
members omit other binaries and support crates.

Some upstream crates declare a license and authors but supply no separate notice
file. Their declarations, authors and canonical license terms are preserved in
`codex/dependencies.json` and `THIRD_PARTY_NOTICES.html`; no copyright year or
holder is invented. Those entries are explicitly identified as `metadata_only`.
The native notices include the pinned V8 source tree, Rust, musl and OpenSSL.
Review the metadata-only entries and provider service terms before enabling
worker-image publication. File-presence checks are not a legal certification.

## Check images

```sh
hack/test-image-licenses.sh YOUR_SERVICE_IMAGE service
hack/test-image-licenses.sh YOUR_OPENAI_IMAGE openai
hack/test-image-licenses.sh YOUR_ANTHROPIC_IMAGE anthropic
```

The normal worker smoke tests include these checks. CI also checks the service
image. Checks require Docker and Python 3; they do not start provider sessions.

## Update provider versions deliberately

Provider versions, source tags and binary checksums must be updated together.
Retain the upstream LICENSE/NOTICE files at the selected revision. Regenerate
Go notices from the same source with the pinned exporter, and compare the
result against the downloaded binary's embedded module list for each architecture.

For Codex, obtain the source at the pinned release tag, retain the original
Cargo.lock hash, and use `config/licenses/codex-about.toml` with cargo-about.
Use `hack/collect-cargo-licenses.py` to supplement notices from checksum-verified
crate archives or exact upstream Git revisions; use `hack/render-cargo-notices.py`
to remove local builder paths and create the distributable inventory. Preserve
sources for reciprocally licensed components. Verify that every resolved crate
has a license section and that all included source archives match their hashes.

Keep raw audit logs, experiments and downloaded working trees outside the public
source tree. Only distributable notices, provenance and required source material
belong under `third_party/`. Provider-worker publication remains opt-in through
`PUBLISH_PROVIDER_WORKERS`; passing a smoke test does not enable that flag.
