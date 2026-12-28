#!/usr/bin/env bash
set -euo pipefail

die() { printf '%s\n' "$*" >&2; exit 1; }

usage() {
  die "Usage: $0 (render|apply) [--enable-sandbox] [--external-worker-url HTTPS_URL] CONTEXT NAMESPACE BUILD IMAGE [STORAGE_CLASS] [ReadWriteMany|ReadWriteOnce]"
}
[[ $# -gt 0 && ( $1 == render || $1 == apply ) ]] || usage
operation=$1
shift
enable_sandbox=false
external_worker_url=
while [[ ${1:-} == --* ]]; do
  case "$1" in
    --enable-sandbox) enable_sandbox=true; shift ;;
    --external-worker-url)
      [[ $# -ge 2 && "$2" =~ ^https://([a-zA-Z0-9.-]+|\[[0-9a-fA-F:]+\])(:[0-9]+)?(/[a-zA-Z0-9._~/-]*)?$ ]] || die "Invalid external worker HTTPS URL."
      external_worker_url=$2
      shift 2 ;;
    *) usage ;;
  esac
done
[[ $# -ge 4 && $# -le 6 ]] || usage
context=$1 namespace=$2 build=$3 image=$4
storage_class=${5:-} access_mode=${6:-ReadWriteMany}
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
if [[ "$enable_sandbox" == true ]]; then
  rewrite deployment.yaml -e '/--enable-provider-execution$/a\
            - --enable-sandbox
'
fi
if [[ -n "$external_worker_url" ]]; then
  rewrite deployment.yaml -e "/--enable-provider-execution$/a\\
            - \"--external-worker-url=$external_worker_url\"
"
fi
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
    --argjson sandbox "$enable_sandbox" --arg endpoint "$external_worker_url" \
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
          and ([.args[] | select(test("^--?enable-sandbox(=|$)"))] ==
               (if $sandbox then ["--enable-sandbox"] else [] end))
          and ([.args[] | select(test("^--?external-worker-url(=|$)"))] ==
               (if $endpoint == "" then [] else ["--external-worker-url=" + $endpoint] end))
          and expected_flag("temporal-build"; "MAO_BUILD")
          and expected_flag("namespace"; "MAO_NAMESPACE")
          and expected_flag("temporal-address"; "MAO_TEMPORAL_ADDRESS")
          and expected_flag("temporal-namespace"; "MAO_TEMPORAL_NAMESPACE")))
    ' >/dev/null; then
    die "The Deployment patch changed the release image, Build ID, namespace or compute ownership."
  fi
  mv "$scratch/rendered.yaml" "$scratch/deployment.yaml"
fi

if [[ "$operation" == render ]]; then
  render deployment.yaml service.yaml storage.yaml network-policy.yaml
  exit
fi

# A second build must never adopt an existing installation or its data.
existing=$("${kube[@]}" get service/mao-http pvc/mao-data networkpolicy/mao-http --ignore-not-found -o name)
workers=$("${kube[@]}" get deployments -l app.kubernetes.io/name=managed-agent-orchestrator -o name)
[[ -z "$existing" && -z "$workers" ]] || die "This alpha requires a fresh installation. See docs/deployment.md."
render storage.yaml network-policy.yaml service.yaml | "${kube[@]}" create -f -
render deployment.yaml | "${kube[@]}" create -f -
