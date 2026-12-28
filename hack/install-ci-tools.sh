#!/usr/bin/env bash
# Install only the pinned Linux amd64 binaries needed by this job.
set -euo pipefail
[[ $# == 2 ]] || { echo "Usage: $0 TOOL_DIRECTORY checks|temporal|kind|helm" >&2; exit 1; }
[[ "$(uname -s)" == Linux && "$(uname -m)" == x86_64 ]] || { echo "CI tool installer requires Linux amd64." >&2; exit 1; }
mkdir -p "$1"
tools=$(cd "$1" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

# Use a single archive member or a standalone binary. Verify before extracting.
install_tool() {
  local name=$1 url=$2 sha=$3 member=${4:-}
  curl --fail --silent --show-error --location --retry 3 "$url" -o "$scratch/download"
  printf '%s  %s\n' "$sha" "$scratch/download" | sha256sum -c -
  if [[ -n "$member" ]]; then
    tar -xzf "$scratch/download" -C "$scratch" "$member"
    install "$scratch/$member" "$tools/$name"
  else
    install "$scratch/download" "$tools/$name"
  fi
}

install_helm() {
  install_tool helm https://get.helm.sh/helm-v4.3.3-linux-amd64.tar.gz \
    6cdf79e68da335e67f615c89c9ff090ff4733dbfef5ee8fd5f93ffbdd7460656 linux-amd64/helm
}

install_temporal() {
  install_tool temporal https://github.com/temporalio/cli/releases/download/v1.10.1/temporal_cli_1.10.1_linux_amd64.tar.gz \
    4c1500e2ce2d4de136e5fe8852d9b7f82eb62f19b6b383b3e0c040519a9d20b1 temporal
}

case "$2" in
  checks)
    version=$(awk '$1 == "GOLANGCI_LINT_VERSION" {print substr($3, 2)}' Makefile)
    install_tool golangci-lint "https://github.com/golangci/golangci-lint/releases/download/v$version/golangci-lint-$version-linux-amd64.tar.gz" \
      9b7fe6a6bf6334b98decf8d86b11415ea7889afdabdd1959fdce23af2a9ebcea "golangci-lint-$version-linux-amd64/golangci-lint"
    install_tool actionlint https://github.com/rhysd/actionlint/releases/download/v1.7.12/actionlint_1.7.12_linux_amd64.tar.gz \
      8aca8db96f1b94770f1b0d72b6dddcb1ebb8123cb3712530b08cc387b349a3d8 actionlint
    install_tool shellcheck https://github.com/koalaman/shellcheck/releases/download/v0.12.0/shellcheck-v0.12.0.linux.x86_64.tar.gz \
      11b3672390576d2dc9d7172d52d51a90f917100b07e0f840a1a96bcc6bc9294e shellcheck-v0.12.0/shellcheck
    ;;
  temporal) install_temporal ;;
  kind)
    install_helm
    install_temporal
    install_tool kind https://github.com/kubernetes-sigs/kind/releases/download/v0.31.0/kind-linux-amd64 \
      eb244cbafcc157dff60cf68693c14c9a75c4e6e6fedaf9cd71c58117cb93e3fa
    install_tool kubectl https://dl.k8s.io/release/v1.35.0/bin/linux/amd64/kubectl \
      a2e984a18a0c063279d692533031c1eff93a262afcc0afdc517375432d060989
    install_tool yq https://github.com/mikefarah/yq/releases/download/v4.52.4/yq_linux_amd64 \
      0c4d965ea944b64b8fddaf7f27779ee3034e5693263786506ccd1c120f184e8c
    ;;
  helm) install_helm ;;
  *) echo "Unknown CI tool selection: $2" >&2; exit 1 ;;
esac
if [[ -n "${GITHUB_PATH:-}" ]]; then
  printf '%s\n' "$tools" >> "$GITHUB_PATH"
fi
