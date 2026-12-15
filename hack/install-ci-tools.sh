#!/usr/bin/env bash
# Pinned Linux amd64 tools for GitHub-hosted CI; never reads provider credentials.
set -euo pipefail
[[ $# == 1 ]] || { echo "Usage: $0 TOOL_DIRECTORY" >&2; exit 1; }
[[ "$(uname -s)" == Linux && "$(uname -m)" == x86_64 ]] || { echo "CI tool installer requires Linux amd64." >&2; exit 1; }
mkdir -p "$1"
tools=$(cd "$1" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
fetch() {
  curl --fail --silent --show-error --location --retry 3 "$1" -o "$scratch/$3"
  printf '%s  %s\n' "$2" "$scratch/$3" | sha256sum -c -
}
fetch https://get.helm.sh/helm-v4.3.3-linux-amd64.tar.gz \
  6cdf79e68da335e67f615c89c9ff090ff4733dbfef5ee8fd5f93ffbdd7460656 helm.tar.gz
tar -xzf "$scratch/helm.tar.gz" -C "$scratch"
install "$scratch/linux-amd64/helm" "$tools/helm"
fetch https://github.com/temporalio/cli/releases/download/v1.10.1/temporal_cli_1.10.1_linux_amd64.tar.gz \
  4c1500e2ce2d4de136e5fe8852d9b7f82eb62f19b6b383b3e0c040519a9d20b1 temporal.tar.gz
tar -xzf "$scratch/temporal.tar.gz" -C "$scratch" temporal
install "$scratch/temporal" "$tools/temporal"
fetch https://github.com/koalaman/shellcheck/releases/download/v0.12.0/shellcheck-v0.12.0.linux.x86_64.tar.gz \
  11b3672390576d2dc9d7172d52d51a90f917100b07e0f840a1a96bcc6bc9294e shellcheck.tar.gz
tar -xzf "$scratch/shellcheck.tar.gz" -C "$scratch"
install "$scratch/shellcheck-v0.12.0/shellcheck" "$tools/shellcheck"
GOBIN="$tools" go install sigs.k8s.io/kind@v0.31.0
GOBIN="$tools" go install github.com/mikefarah/yq/v4@v4.52.4
GOBIN="$tools" go install github.com/rhysd/actionlint/cmd/actionlint@v1.7.12
curl --fail --silent --show-error --location --retry 3 \
  https://dl.k8s.io/release/v1.35.0/bin/linux/amd64/kubectl -o "$scratch/kubectl"
curl --fail --silent --show-error --location --retry 3 \
  https://dl.k8s.io/release/v1.35.0/bin/linux/amd64/kubectl.sha256 -o "$scratch/kubectl.sha256"
printf '%s  %s\n' "$(cat "$scratch/kubectl.sha256")" "$scratch/kubectl" | sha256sum -c -
install "$scratch/kubectl" "$tools/kubectl"
