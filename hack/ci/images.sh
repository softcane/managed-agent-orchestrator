#!/usr/bin/env bash
# Run the same image checks for pull requests and tagged releases.
set -euo pipefail
: "${TARGETARCH:?}" "${GITHUB_SHA:?}" "${SERVICE_IMAGE:?}" "${OPENAI_WORKER_IMAGE:?}" "${ANTHROPIC_WORKER_IMAGE:?}"

hack/build-images.sh
hack/test-images.sh
docker build --platform "linux/$TARGETARCH" --build-arg "BUILD_VERSION=$GITHUB_SHA" -t "$SERVICE_IMAGE" .
version=$(docker run --rm --network none "$SERVICE_IMAGE" --version)
[[ "$version" == "$GITHUB_SHA" ]] || { echo "Service image revision mismatch" >&2; exit 1; }
hack/test-image-licenses.sh "$SERVICE_IMAGE" service
