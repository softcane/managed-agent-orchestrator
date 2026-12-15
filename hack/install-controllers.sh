#!/usr/bin/env bash
# Cluster-admin operation; networking is opt-in and intended only for fresh Kind.
set -euo pipefail
if [[ $# -lt 1 || $# -gt 2 || ( $# == 2 && $2 != --development-network-policy ) ]]; then
  echo "Usage: $0 CONTEXT [--development-network-policy]" >&2
  exit 1
fi
context=$1
[[ -n "$context" ]] || { echo 'Specify a Kubernetes context.' >&2; exit 1; }
root=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
python3 - "$root" "$scratch" "${2:-}" <<'PY'
import hashlib
import json
from pathlib import Path
import sys
import urllib.request

root, output = map(Path, sys.argv[1:3])
lock = json.loads((root / "config/dependencies/controllers.json").read_text())
names = ["agent-sandbox"]
if sys.argv[3]:
    names.insert(0, "development-network-policy")
for name in names:
    dependency = lock[name]
    with urllib.request.urlopen(dependency["url"], timeout=60) as response:
        data = response.read()
    if hashlib.sha256(data).hexdigest() != dependency["sha256"]:
        raise SystemExit("Controller manifest checksum mismatch: " + name)
    (output / (name + ".yaml")).write_bytes(data)
PY
k() { kubectl --context "$context" --request-timeout=30s "$@"; }
if [[ $# == 2 ]]; then
  k apply --server-side --field-manager=mao-controller-installer -f "$scratch/development-network-policy.yaml"
  k -n kube-system rollout status daemonset/kube-network-policies --timeout=180s
fi
# No --force-conflicts: another manager's conflicting configuration must be reviewed.
k apply --server-side --field-manager=mao-controller-installer -f "$scratch/agent-sandbox.yaml"
k -n agent-sandbox-system rollout status deployment/agent-sandbox-controller --timeout=180s
k apply --server-side --field-manager=mao-controller-installer -f "$root/config/crd/bases"
for crd in agents environments profiles workflowtemplates; do
  k wait --for=condition=Established "crd/$crd.orchestration.softcane.io" --timeout=60s
done
k wait --for=condition=Established crd/sandboxes.agents.x-k8s.io \
  crd/sandboxtemplates.extensions.agents.x-k8s.io --timeout=60s
printf '%s\n' 'Controllers and catalog CRDs are ready. Existing production network-policy enforcement is still required.'
