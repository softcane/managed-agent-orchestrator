#!/usr/bin/env bash
# The install journey must exercise the archive checked here.
set -euo pipefail
version="0.0.0-ci.${GITHUB_SHA:0:12}"
output="$RUNNER_TEMP/release-files"
hack/package-release.sh "$version" "$output"
python3 hack/check-release.py "$output"
printf 'MAO_CHART_PACKAGE=%s/managed-agent-orchestrator-%s.tgz\n' "$output" "$version" >> "$GITHUB_ENV"
