#!/usr/bin/env bash
# Release-only operations. CI builds and tests the same images without registry access.
set -euo pipefail

[[ "$GITHUB_REF" == "refs/tags/$GITHUB_REF_NAME" && "$GITHUB_REF_NAME" == v* ]] || {
  echo "Expected a release tag" >&2
  exit 1
}
version=$(python3 hack/release-version.py "$GITHUB_REF_NAME")
namespace="ghcr.io/$(printf '%s' "$GITHUB_REPOSITORY" | tr '[:upper:]' '[:lower:]')"
receipts="$RUNNER_TEMP/image-receipts"
images=(orchestrator)
if [[ "${PUBLISH_PROVIDER_WORKERS:-}" == true ]]; then
  images+=(openai-workspace anthropic-workspace)
fi

check_release() {
  local draft
  if draft=$(gh api "repos/$GITHUB_REPOSITORY/releases/tags/$GITHUB_REF_NAME" --jq '.draft' 2>"$RUNNER_TEMP/release-error"); then
    [[ "$draft" == true ]] || { echo "Refusing to overwrite a published release" >&2; exit 1; }
  else
    grep -q '(HTTP 404)' "$RUNNER_TEMP/release-error"
  fi
}

login() {
  printf '%s\n' "$GH_TOKEN" | docker login ghcr.io --username "$GITHUB_ACTOR" --password-stdin
}

push_images() {
  local image source remote ref output digest result='{}'
  login
  unset GH_TOKEN
  for image in "${images[@]}"; do
    case "$image" in
      orchestrator) source=$SERVICE_IMAGE ;;
      openai-workspace) source=$OPENAI_WORKER_IMAGE ;;
      anthropic-workspace) source=$ANTHROPIC_WORKER_IMAGE ;;
    esac
    remote="$namespace/$image"
    ref="$remote:sha-${GITHUB_SHA:0:12}-$TARGETARCH-$GITHUB_RUN_ID-$GITHUB_RUN_ATTEMPT"
    docker tag "$source" "$ref"
    output=$(docker push "$ref")
    digest=$(awk '/digest: sha256:/{ print $3 }' <<< "$output")
    [[ "$digest" =~ ^sha256:[a-f0-9]{64}$ ]]
    result=$(jq -c --arg image "$image" --arg source "$remote@$digest" '. + {($image): $source}' <<< "$result")
  done
  mkdir -p "$receipts"
  printf '%s\n' "$result" > "$receipts/$TARGETARCH.json"
}

verify_receipts() {
  local arch expected
  expected=$(printf '%s\n' "${images[@]}" | jq -Rsc 'split("\n") | map(select(length > 0)) | sort')
  for arch in amd64 arm64; do
    jq -e --argjson expected "$expected" --arg namespace "$namespace" '
      keys == $expected and all(to_entries[];
        ($namespace + "/" + .key + "@sha256:") as $prefix |
        (.value | startswith($prefix) and (ltrimstr($prefix) | test("^[a-f0-9]{64}\\z"))))
    ' "$receipts/$arch.json" >/dev/null
  done
}

publish_indexes() {
  local image amd64 arm64 tag digest result='{}'
  for image in "${images[@]}"; do
    amd64=$(jq -er --arg image "$image" '.[$image]' "$receipts/amd64.json")
    arm64=$(jq -er --arg image "$image" '.[$image]' "$receipts/arm64.json")
    tag="$namespace/$image:$GITHUB_REF_NAME"
    docker buildx imagetools create --tag "$tag" "$amd64" "$arm64"
    docker buildx imagetools inspect --raw "$tag" | jq -e '
      [.manifests[] | select(.platform.os == "linux") | .platform.architecture] | sort == ["amd64", "arm64"]' >/dev/null
    digest=$(docker buildx imagetools inspect "$tag" | awk '/^Digest:/{ print $2 }')
    [[ "$digest" =~ ^sha256:[a-f0-9]{64}$ ]]
    result=$(jq -c --arg image "$image" --arg ref "$namespace/$image@$digest" '. + {($image): $ref}' <<< "$result")
  done
  printf '%s\n' "$result" > dist/images.json
}

publish_draft() {
  {
    printf '# Experimental release %s\n\nSource: %s\n\n' "$GITHUB_REF_NAME" "$GITHUB_SHA"
    printf 'Install using the bundled Helm guide. This is not a production-readiness claim.\n\n'
    jq -r 'to_entries[] | "- " + .key + ": `" + .value + "`"' dist/images.json
    printf '\nProvider worker images are included only when their redistribution review has been explicitly enabled.\n'
  } > dist/RELEASE-NOTES.md
  (cd dist && sha256sum ./*.tgz ./*-install.tar.gz SOURCE.txt images.json chart-receipt.txt RELEASE-NOTES.md > SHA256SUMS)
  python3 hack/check-release.py dist
  local draft
  if draft=$(gh release view "$GITHUB_REF_NAME" --repo "$GITHUB_REPOSITORY" --json isDraft --jq '.isDraft' 2>/dev/null); then
    [[ "$draft" == true ]]
    gh release upload "$GITHUB_REF_NAME" dist/* --clobber
    gh release edit "$GITHUB_REF_NAME" --notes-file dist/RELEASE-NOTES.md
  else
    gh release create "$GITHUB_REF_NAME" dist/* --verify-tag --draft --prerelease --title "$GITHUB_REF_NAME" --notes-file dist/RELEASE-NOTES.md
  fi
}

case "${1:-}" in
  check) check_release ;;
  images) push_images ;;
  publish)
    check_release
    verify_receipts
    hack/package-release.sh "$GITHUB_REF_NAME" dist
    grep -qx 'working_tree_dirty=false' dist/SOURCE.txt
    python3 hack/check-release.py dist
    login
    printf '%s\n' "$GH_TOKEN" | helm registry login ghcr.io --username "$GITHUB_ACTOR" --password-stdin
    publish_indexes
    helm push "dist/managed-agent-orchestrator-$version.tgz" "oci://$namespace/charts" 2>&1 | tee dist/chart-receipt.txt
    publish_draft
    ;;
  *) echo "Usage: $0 check|images|publish" >&2; exit 1 ;;
esac
