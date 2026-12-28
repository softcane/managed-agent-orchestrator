#!/usr/bin/env bash
set -euo pipefail

die() { printf '%s\n' "$*" >&2; exit 1; }

if [[ $# -lt 3 ]]; then
  die "Usage: $0 CONTEXT NAMESPACE STORAGE_CLASS [--enable-sandbox] [SANDBOX_TEMPLATE ...]"
fi
context=$1 namespace=$2 storage_class=$3
shift 3
enable_sandbox=false
if [[ ${1:-} == --enable-sandbox ]]; then
  enable_sandbox=true
  shift
fi
if [[ $# -gt 0 ]]; then enable_sandbox=true; fi
[[ -n "$context" && -n "$namespace" && -n "$storage_class" ]] ||
  die "Specify an explicit Kubernetes context, namespace, and StorageClass."
kube=(kubectl --context "$context" --namespace "$namespace" --request-timeout=15s)

"${kube[@]}" get namespace "$namespace" >/dev/null 2>&1 || die "Task namespace unavailable."
"${kube[@]}" get storageclass "$storage_class" >/dev/null 2>&1 || die "StorageClass unavailable."
"${kube[@]}" get serviceaccount managed-agent-orchestrator >/dev/null 2>&1 || die "ServiceAccount unavailable."
source_config=$("${kube[@]}" get configmap mao-config -o json 2>/dev/null) || die "ConfigMap mao-config unavailable."
secret_refs=$(jq -er '
  .data["providers.json"] | fromjson
  | .accounts | select(type == "array" and length > 0)
  | [.[] | .apiKeyEnv, ((.environmentKeys // {}) | .[])]
  | select(all(.[]; type == "string" and test("^[A-Z_][A-Z0-9_]{0,127}$")))
  | unique
' <<<"$source_config" 2>/dev/null) || die "Invalid provider account configuration or credential references."
if ! "${kube[@]}" get secret mao-secrets -o json 2>/dev/null | jq -e --argjson refs "$secret_refs" '
  .data as $data
  | (($data.ORCHESTRATOR_ENCRYPTION_KEY // "") | @base64d | test("^[a-zA-Z0-9+/]{43}=$"))
    and all($refs[]; ($data[.] // "" | length > 0))
' >/dev/null 2>&1; then
  die "Secret mao-secrets is missing a referenced key or a base64-encoded 32-byte encryption key."
fi

temporal_ns=$(jq -er '.data["temporal-namespace"] | strings | select(length > 0)' <<<"$source_config") ||
  die "Missing Temporal namespace in mao-config."
temporal_addr=$(jq -er '.data["temporal-address"] | strings | select(length > 0)' <<<"$source_config") ||
  die "Missing Temporal address in mao-config."
temporal_cli=(temporal --address "${MAO_TEMPORAL_CLI_ADDRESS:-$temporal_addr}" --namespace "$temporal_ns" --command-timeout 15s)
"${temporal_cli[@]}" operator namespace describe >/dev/null 2>&1 || die "Temporal namespace unavailable from this CLI."
"${temporal_cli[@]}" worker deployment list >/dev/null 2>&1 || die "Temporal Worker Deployments unavailable."

account="system:serviceaccount:$namespace:managed-agent-orchestrator"
check_access() {
  "${kube[@]}" auth can-i "$1" "$2" --as "$account" --quiet 2>/dev/null ||
    die "ServiceAccount permission could not be confirmed for $1 $2. Check the Role, binding and preflight caller impersonation access."
}

for resource in {profiles,workflowtemplates}.orchestration.softcane.io; do
  "${kube[@]}" get "$resource" --chunk-size=1 -o name >/dev/null 2>&1 || die "Cannot list $resource. Check the required API and preflight caller access."
  check_access get "$resource"
done
if [[ "$enable_sandbox" == true ]]; then
  for resource in sandboxtemplates.extensions.agents.x-k8s.io sandboxes.agents.x-k8s.io; do
    "${kube[@]}" get "$resource" --chunk-size=1 -o name >/dev/null 2>&1 || die "Cannot list $resource. Check the required API and preflight caller access."
    check_access get "$resource"
  done
  for verb in create delete; do
    for resource in sandboxes.agents.x-k8s.io networkpolicies.networking.k8s.io secrets; do
      check_access "$verb" "$resource"
    done
  done
  for resource in pods secrets persistentvolumeclaims networkpolicies.networking.k8s.io; do
    check_access get "$resource"
  done
  check_access list pods
  check_access delete pods
  "${kube[@]}" auth can-i create pods --subresource exec --as "$account" --quiet 2>/dev/null ||
    die "ServiceAccount pods/exec permission could not be confirmed."
fi

for template in "$@"; do
  image=$("${kube[@]}" get sandboxtemplates.extensions.agents.x-k8s.io "$template" -o json 2>/dev/null | jq -er '
    .spec | select(.networkPolicyManagement == "Managed")
    | .podTemplate.spec | select(.automountServiceAccountToken == false and (.containers | length == 1))
    | .containers[0] | select(any(.env[]?; .name == "MAO_POD_UID" and .valueFrom.fieldRef.fieldPath == "metadata.uid"))
    | .image | strings | select(length > 0)
  ') || die "SandboxTemplate $template is missing an expected managed template field."
  if [[ "${MAO_PREFLIGHT_LOCAL_IMAGES:-0}" == 1 ]]; then
    docker run --rm --pull=never --network none --cap-drop ALL --security-opt no-new-privileges \
      --entrypoint /bin/sh "$image" -ec '
        test "$(id -u)" != 0
        export MAO_POD_UID=preflight
        test -x /usr/local/bin/mao-workspace
        printf "%s\n" "{\"operation\":\"status\"}" |
          /usr/local/bin/mao-workspace --root /tmp --pod-uid "$MAO_POD_UID"
      ' >/dev/null 2>&1 || die "Workspace helper did not run offline in the locally loaded image for $template."
  fi
done

claim=$("${kube[@]}" get pvc mao-data --ignore-not-found -o json 2>/dev/null) || die "Cannot read mao-data PVC."
if [[ -n "$claim" ]]; then
  jq -e --arg storage "$storage_class" '.spec.storageClassName == $storage' <<<"$claim" >/dev/null ||
    die "Existing mao-data PVC uses a different StorageClass."
fi
if [[ -n "${MAO_PREFLIGHT_BUILD:-}" ]]; then
  build=$MAO_PREFLIGHT_BUILD
  [[ "$build" =~ ^[a-z0-9]([-a-z0-9]{0,38}[a-z0-9])?$ ]] || die "Invalid Build ID."
  "${kube[@]}" rollout status "deployment/mao-$build" --timeout=15s >/dev/null 2>&1 ||
    die "Deployment is not ready."
  jq -e '.status.phase == "Bound"' <<<"$claim" >/dev/null || die "mao-data PVC is not Bound."
  # The worker readiness probe performs the artifact write, hard-link and read
  # using its own process identity. Checking rollout needs no Pod exec access.
  if ! "${kube[@]}" get "deployment/mao-$build" -o json | jq -e --argjson enabled "$enable_sandbox" '
    any(.spec.template.spec.containers[] | select(.name == "orchestrator") | .args[]?;
      . == "--enable-sandbox" or . == "--enable-sandbox=true") == $enabled
  ' >/dev/null; then
    die "Deployment Sandbox flag differs from the preflight mode."
  fi
fi

printf '%s\n' "Preflight checks passed for namespace $namespace."
