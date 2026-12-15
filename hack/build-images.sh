#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
target_arch="${TARGETARCH:-$(go env GOARCH)}"
case "$target_arch" in
  amd64|arm64) ;;
  *) printf 'Unsupported TARGETARCH: %s\n' "$target_arch" >&2; exit 1 ;;
esac
openai_image="${OPENAI_WORKER_IMAGE:-mao-openai-workspace:local-$target_arch}"
anthropic_image="${ANTHROPIC_WORKER_IMAGE:-mao-anthropic-workspace:local-$target_arch}"

context="$(mktemp -d "${TMPDIR:-/tmp}/mao-images.XXXXXX")"
trap 'find "$context" -depth -delete' EXIT
CGO_ENABLED=0 GOOS=linux GOARCH="$target_arch" go build -trimpath -buildvcs=false \
  -o "$context/mao-workspace" ./cmd/mao-workspace
license_tool="$PWD/bin/go-licenses-v2.0.1"
if [[ ! -x "$license_tool" ]]; then
  mkdir -p "$PWD/bin"
  GOBIN="$PWD/bin" go install github.com/google/go-licenses/v2@v2.0.1
  mv "$PWD/bin/go-licenses" "$license_tool"
fi
GOOS=linux GOARCH="$target_arch" GO_LICENSES="$license_tool" \
  hack/collect-go-licenses.sh "$context/helper-notices" "$context/mao-workspace" ./cmd/mao-workspace
cp config/workspace/{Dockerfile,start-connector} LICENSE hack/collect-debian-licenses.sh "$context/"
cp -R third_party/codex "$context/codex-notices"
cp -R third_party/anthropic-cli "$context/anthropic-notices"

docker build --platform "linux/$target_arch" --target openai -t "$openai_image" "$context"
docker build --platform "linux/$target_arch" --target anthropic -t "$anthropic_image" "$context"
