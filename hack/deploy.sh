#!/usr/bin/env bash
set -euo pipefail

die() { printf '%s\n' "$*" >&2; exit 1; }

if [[ $# -lt 5 || $# -gt 7 || ( $1 != render && $1 != apply ) ]]; then
  die "Usage: $0 (render|apply) CONTEXT NAMESPACE BUILD IMAGE [STORAGE_CLASS] [ReadWriteMany|ReadWriteOnce]"
fi
operation=$1 context=$2 namespace=$3 build=$4 image=$5
storage_class=${6:-} access_mode=${7:-ReadWriteMany}
[[ -n "$context" ]] || die "Specify an explicit Kubernetes context."
[[ "$namespace" =~ ^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$ ]] || die "Invalid Kubernetes namespace."
[[ "$build" =~ ^[a-z0-9]([-a-z0-9]{0,38}[a-z0-9])?$ ]] || die "Use a lowercase release Build ID of up to 40 characters."
[[ "$image" =~ ^[a-zA-Z0-9][a-zA-Z0-9._/@:-]*$ ]] || die "Invalid orchestrator image reference."
[[ -z "$storage_class" || "$storage_class" =~ ^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$ ]] || die "Invalid StorageClass name."
[[ "$access_mode" == ReadWriteMany || "$access_mode" == ReadWriteOnce ]] || die "Unsupported storage access mode."

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
cp "$root"/config/deploy/*.yaml "$scratch/"
kube=(kubectl --context "$context" --namespace "$namespace")

# Kustomize validates and combines the checked-in resources plus release values.
render() {
  local resources=("$@")
  {
    printf 'apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\nnamespace: "%s"\nresources:\n' "$namespace"
    printf '  - %s\n' "${resources[@]}"
  } > "$scratch/kustomization.yaml"
  kubectl kustomize "$scratch"
}

rewrite() {
  local file=$1
  shift
  sed "$@" "$scratch/$file" > "$scratch/rendered.yaml"
  mv "$scratch/rendered.yaml" "$scratch/$file"
}

rewrite deployment.yaml \
  -e "s/name: mao-build$/name: mao-$build/" \
  -e "s|image: orchestrator:unconfigured$|image: \"$image\"|" \
  -e "s/orchestration.softcane.io\/build: build$/orchestration.softcane.io\/build: \"$build\"/"
rewrite service.yaml -e "s/orchestration.softcane.io\/build: build$/orchestration.softcane.io\/build: \"$build\"/"
rewrite storage.yaml -e "s/ReadWriteMany/$access_mode/"
if [[ -n "$storage_class" ]]; then
  rewrite storage.yaml -e "/^spec:$/a\\
  storageClassName: \"$storage_class\"
"
fi
if [[ -n "${MAO_DEPLOY_PATCH:-}" ]]; then
  command -v yq >/dev/null && command -v jq >/dev/null || die "MAO_DEPLOY_PATCH requires yq v4 and jq."
  cp "$MAO_DEPLOY_PATCH" "$scratch/workload-patch.json"
  # Apply fixture-specific settings to the versioned Pod template only.
  render deployment.yaml >/dev/null
  cat >>"$scratch/kustomization.yaml" <<EOF_PATCH
patches:
  - path: workload-patch.json
    target:
      kind: Deployment
      name: mao-$build
EOF_PATCH
  kubectl kustomize "$scratch" > "$scratch/rendered.yaml"
  # Check the actual result so even array replacements or moves in a fixture
  # patch cannot alter the identity used for API and Temporal routing.
  if ! yq -o=json '.' "$scratch/rendered.yaml" | jq -e \
    --arg name "mao-$build" --arg namespace "$namespace" --arg build "$build" --arg image "$image" '
      def expected_labels:
        .["app.kubernetes.io/name"] == "managed-agent-orchestrator"
        and .["orchestration.softcane.io/build"] == $build;
      def env_source($name; $valueFrom):
        [.env[]? | select(.name == $name)] == [{name: $name, valueFrom: $valueFrom}];
      def expected_flag($flag; $env):
        [.args[] | select(test("^--?" + $flag + "(=|$)"))] == ["--" + $flag + "=$(" + $env + ")"];
      .apiVersion == "apps/v1" and .kind == "Deployment"
      and .metadata.name == $name and .metadata.namespace == $namespace
      and (.metadata.labels | expected_labels)
      and (.spec.selector.matchLabels | expected_labels)
      and (.spec.template.metadata.labels | expected_labels)
      and ([.spec.template.spec.containers[] | select(.name == "orchestrator")] |
        length == 1 and (.[0] |
          .image == $image and (.command // []) == []
          and env_source("MAO_BUILD"; {fieldRef: {fieldPath: "metadata.labels[\u0027orchestration.softcane.io/build\u0027]"}})
          and env_source("MAO_NAMESPACE"; {fieldRef: {fieldPath: "metadata.namespace"}})
          and env_source("MAO_TEMPORAL_ADDRESS"; {configMapKeyRef: {name: "mao-config", key: "temporal-address"}})
          and env_source("MAO_TEMPORAL_NAMESPACE"; {configMapKeyRef: {name: "mao-config", key: "temporal-namespace"}})
          and expected_flag("temporal-build"; "MAO_BUILD")
          and expected_flag("namespace"; "MAO_NAMESPACE")
          and expected_flag("temporal-address"; "MAO_TEMPORAL_ADDRESS")
          and expected_flag("temporal-namespace"; "MAO_TEMPORAL_NAMESPACE")))
    ' >/dev/null; then
    die "The Deployment patch changed the release image, Build ID or namespace contract."
  fi
  mv "$scratch/rendered.yaml" "$scratch/deployment.yaml"
fi

if [[ "$operation" == render ]]; then
  render deployment.yaml service.yaml storage.yaml network-policy.yaml
  exit
fi

existing=$("${kube[@]}" get deployment "mao-$build" --ignore-not-found -o jsonpath='{.spec.template.spec.containers[?(@.name=="orchestrator")].image}')
[[ -z "$existing" || "$existing" == "$image" ]] || die "This Build ID already belongs to a different image. Choose a fresh Build ID."

# Create the shared PVC and Service once. Subsequent builds preserve existing
# storage and leave the Service selector under the operator's rollout control.
claim=$("${kube[@]}" get pvc mao-data --ignore-not-found -o jsonpath='{.spec.storageClassName}{"|"}{.spec.accessModes[*]}')
if [[ -z "$claim" ]]; then
  render storage.yaml | "${kube[@]}" create -f -
else
  [[ " ${claim#*|} " == *" $access_mode "* ]] || die "Existing mao-data PVC uses a different access mode."
  [[ -z "$storage_class" || "${claim%%|*}" == "$storage_class" ]] || die "Existing mao-data PVC uses a different StorageClass."
fi
render network-policy.yaml | "${kube[@]}" apply -f -
render deployment.yaml | "${kube[@]}" apply -f -
if [[ -z $("${kube[@]}" get service mao-http --ignore-not-found -o name) ]]; then
  render service.yaml | "${kube[@]}" create -f -
fi
