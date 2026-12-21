#!/usr/bin/env bash
# Render non-secret configuration only. No cluster or provider requests.
set -euo pipefail
dir=$(cd "$(dirname "$0")" && pwd)
: "${ANTHROPIC_ENVIRONMENT_ID:?Set the self-hosted Claude environment ID}"

case "${1:-}" in
  providers)
    jq --arg id "$ANTHROPIC_ENVIRONMENT_ID" '
      (.accounts[] | select(.provider == "anthropic").environmentKeys) =
        {($id): "ANTHROPIC_ENVIRONMENT_KEY"}
    ' "$dir/providers.json"
    ;;
  catalog)
    : "${OPENAI_AGENT_ID:?Set the saved OpenAI agent ID}"
    : "${ANTHROPIC_AGENT_ID:?Set the saved Claude agent ID}"
    : "${OPENAI_WORKER_IMAGE:?Set the OpenAI worker image}"
    : "${ANTHROPIC_WORKER_IMAGE:?Set the Claude worker image}"
    : "${OPENAI_EGRESS_CIDRS:?Set approved OpenAI and Git HTTPS destinations}"
    : "${ANTHROPIC_EGRESS_CIDRS:?Set approved Claude and Git HTTPS destinations}"

    # Reuse the single-agent example's hardened worker layout and CIDR validation.
    sandbox() {
      EGRESS_CIDRS="$2" OPENAI_WORKER_IMAGE="$3" bash "$dir/../first-task/render.sh" |
        NAME="$1" yq 'select(.kind == "SandboxTemplate") | .metadata.name = strenv(NAME)'
    }
    yq '
      with(select(.kind == "Agent" and .spec.provider == "OpenAI");
        .spec.source.id = strenv(OPENAI_AGENT_ID)) |
      with(select(.kind == "Agent" and .spec.provider == "Anthropic");
        .spec.source.id = strenv(ANTHROPIC_AGENT_ID)) |
      with(select(.kind == "Environment" and .spec.provider == "Anthropic");
        .spec.source.id = strenv(ANTHROPIC_ENVIRONMENT_ID))
    ' "$dir/catalog.yaml"
    printf '%s\n' '---'
    sandbox openai-lead "$OPENAI_EGRESS_CIDRS" "$OPENAI_WORKER_IMAGE"
    printf '%s\n' '---'
    sandbox claude-research "$ANTHROPIC_EGRESS_CIDRS" "$ANTHROPIC_WORKER_IMAGE"
    ;;
  *) echo "Usage: bash $0 providers|catalog" >&2; exit 1 ;;
esac
