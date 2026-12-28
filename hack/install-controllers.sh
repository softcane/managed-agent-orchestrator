#!/usr/bin/env bash
# Cluster-admin operation. Optional network-policy enforcement is for fresh Kind.
set -euo pipefail
usage() {
  echo "Usage: $0 CONTEXT [--agent-sandbox] [--development-network-policy]" >&2
  exit 1
}
[[ $# -ge 1 ]] || usage
context=$1
shift
[[ -n "$context" ]] || { echo 'Specify a Kubernetes context.' >&2; exit 1; }
agent_sandbox=false
development_network_policy=false
for flag in "$@"; do
  case "$flag" in
    --agent-sandbox) agent_sandbox=true ;;
    --development-network-policy) development_network_policy=true ;;
    *) usage ;;
  esac
done
root=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
python3 - "$root" "$scratch" "$agent_sandbox" "$development_network_policy" <<'PY'
import hashlib
import json
from pathlib import Path
import sys
import urllib.request

root, output = map(Path, sys.argv[1:3])
lock = json.loads((root / "config/dependencies/controllers.json").read_text())
names = [name for name, enabled in zip(("agent-sandbox", "development-network-policy"), sys.argv[3:])
         if enabled == 'true']
for name in names:
    dependency = lock[name]
    with urllib.request.urlopen(dependency["url"], timeout=60) as response:
        data = response.read()
    if hashlib.sha256(data).hexdigest() != dependency["sha256"]:
        raise SystemExit("Controller manifest checksum mismatch: " + name)
    (output / (name + ".yaml")).write_bytes(data)
PY
k() { kubectl --context "$context" --request-timeout=30s "$@"; }
if [[ "$development_network_policy" == true ]]; then
  k apply --server-side --field-manager=mao-controller-installer -f "$scratch/development-network-policy.yaml"
  k -n kube-system rollout status daemonset/kube-network-policies --timeout=180s
fi
# No --force-conflicts: another manager's conflicting configuration must be reviewed.
if [[ "$agent_sandbox" == true ]]; then
  k apply --server-side --field-manager=mao-controller-installer -f "$scratch/agent-sandbox.yaml"
  k -n agent-sandbox-system rollout status deployment/agent-sandbox-controller --timeout=180s
  k wait --for=condition=Established crd/sandboxes.agents.x-k8s.io \
    crd/sandboxtemplates.extensions.agents.x-k8s.io --timeout=60s
fi
k apply --server-side --field-manager=mao-controller-installer -f "$root/config/crd/bases"
for crd in profiles workflowtemplates; do
  k wait --for=condition=Established "crd/$crd.orchestration.softcane.io" --timeout=60s
done
printf '%s\n' 'Catalog CRDs and any selected controllers are ready.'
