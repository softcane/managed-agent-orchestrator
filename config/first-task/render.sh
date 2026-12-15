#!/usr/bin/env bash
# Render the non-secret catalog for a namespace chosen by kubectl.
set -euo pipefail
: "${OPENAI_AGENT_ID:?Set the saved OpenAI agent ID}"
: "${OPENAI_WORKER_IMAGE:?Set the image available to the Sandbox}"
: "${EGRESS_CIDRS:?Set comma-separated HTTPS destination CIDRs}"
python3 - <<'PY'
import ipaddress
import os

for value in os.environ['EGRESS_CIDRS'].split(','):
    network = ipaddress.ip_network(value)
    if not network.prefixlen:
        raise SystemExit('Specify scoped HTTPS destinations.')
PY
yq '
  with(select(.kind == "Agent"); .spec.source.id = strenv(OPENAI_AGENT_ID)) |
  with(select(.kind == "SandboxTemplate");
    .spec.podTemplate.spec.containers[0].image = strenv(OPENAI_WORKER_IMAGE) |
    .spec.networkPolicy.egress[1].to = (strenv(EGRESS_CIDRS) | split(",") | map({"ipBlock": {"cidr": .}}))
  )
' "$(dirname "$0")/catalog.yaml"
