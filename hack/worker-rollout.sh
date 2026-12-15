#!/usr/bin/env bash
set -euo pipefail

die() { printf '%s\n' "$*" >&2; exit 1; }

if [[ $# -ne 4 || ( $1 != promote && $1 != retire ) ]]; then
  die "Usage: $0 (promote|retire) CONTEXT NAMESPACE BUILD"
fi
operation=$1 context=$2 namespace=$3 build=$4
[[ -n "$context" && -n "$namespace" ]] || die "Specify an explicit Kubernetes context and namespace."
[[ "$build" =~ ^[a-z0-9]([-a-z0-9]{0,38}[a-z0-9])?$ ]] || die "Invalid Build ID."
deployment="mao-$build"
temporal_deployment="mao-$namespace"
kube=(kubectl --context "$context" --namespace "$namespace" --request-timeout=30s)
temporal_settings=$("${kube[@]}" get configmap mao-config -o json 2>/dev/null) || die "ConfigMap mao-config unavailable."
temporal_namespace=$(jq -er '.data["temporal-namespace"] | strings | select(length > 0)' <<<"$temporal_settings") ||
  die "Missing Temporal namespace in mao-config."
temporal_address=$(jq -er '.data["temporal-address"] | strings | select(length > 0)' <<<"$temporal_settings") ||
  die "Missing Temporal address in mao-config."
temporal_cli=(temporal --address "${MAO_TEMPORAL_CLI_ADDRESS:-$temporal_address}" --namespace "$temporal_namespace" --command-timeout 15s)
get_routing() {
  "${temporal_cli[@]}" worker deployment describe --name "$temporal_deployment" --output json 2>/dev/null ||
    die "Temporal Worker Deployment could not be described."
}
service=$("${kube[@]}" get service mao-http -o json 2>/dev/null) || die "Service mao-http unavailable."
service_build=$(jq -er '.spec.selector["orchestration.softcane.io/build"] | strings | select(length > 0)' <<<"$service") ||
  die "Service build selector unavailable."
routing=$(get_routing)
current=$(jq -er '.routingConfig.currentVersionBuildID | strings | select(length > 0)' <<<"$routing") ||
  die "Temporal has no current build."
ramping=$(jq -er '.routingConfig.rampingVersionBuildID | strings' <<<"$routing") ||
  die "Temporal ramping configuration unavailable."

if [[ "$operation" == promote ]]; then
  "${kube[@]}" rollout status "deployment/$deployment" --timeout=15s ||
    die "Target deployment has no completed rollout."
  # A zero-replica Deployment can have a completed rollout.
  "${kube[@]}" get "deployment/$deployment" -o json | jq -e --arg build "$build" '
    (.status.readyReplicas // 0) > 0 and .spec.template.metadata.labels["orchestration.softcane.io/build"] == $build
  ' >/dev/null || die "Target deployment has no Ready replicas with this Build ID."
  [[ -z "$ramping" ]] || die "Clear Temporal ramping before promoting a build."
  version=$("${temporal_cli[@]}" worker deployment describe-version --deployment-name "$temporal_deployment" \
    --build-id "$build" --output json 2>/dev/null) || die "Target Temporal version unavailable."
  jq -e --arg queue "$temporal_deployment" '
    any(.taskQueuesInfos[]?; .name == $queue and .type == "workflow") and
    any(.taskQueuesInfos[]?; .name == ($queue + "-activities") and .type == "activity")
  ' <<<"$version" >/dev/null || die "Target build has not registered both expected queues."
  if [[ "$current" != "$build" ]]; then
    "${temporal_cli[@]}" worker deployment set-current-version --deployment-name "$temporal_deployment" \
      --build-id "$build" --yes >/dev/null 2>&1 || die "Promotion could not be confirmed. Inspect Temporal routing and rerun this command to reconcile."
  fi
  routing=$(get_routing)
  jq -e --arg build "$build" '.routingConfig.currentVersionBuildID == $build and
    .routingConfig.rampingVersionBuildID == ""' <<<"$routing" >/dev/null ||
    die "Temporal did not confirm the requested routing."
  if [[ "$service_build" != "$build" ]]; then
    patch=$(jq -c --arg build "$build" '
      {metadata: {resourceVersion: .metadata.resourceVersion},
       spec: {selector: {"orchestration.softcane.io/build": $build}}}
    ' <<<"$service")
    "${kube[@]}" patch service mao-http --type merge --patch "$patch" >/dev/null ||
      die "Temporal has promoted the build. Rerun promote to reconcile the Service selector."
  fi
  printf '%s\n' "Promoted $build in Temporal and selected it on mao-http."
  exit
fi

[[ "$service_build" != "$build" && "$current" != "$build" && "$ramping" != "$build" ]] ||
  die "This build still receives new work through Temporal or mao-http."
jq -e --arg build "$build" 'any(.versionSummaries[]?; .BuildID == $build and .drainageStatus == "drained")' \
  <<<"$routing" >/dev/null || die "Temporal has not reported this Worker Deployment Version as drained."
"${kube[@]}" scale "deployment/$deployment" --replicas=0
