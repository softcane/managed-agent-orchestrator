#!/usr/bin/env bash
# Reclaim unused SDKs only on disposable GitHub-hosted Linux machines.
set -euo pipefail
if [[ "${GITHUB_ACTIONS:-}" != true || "${RUNNER_ENVIRONMENT:-}" != github-hosted || "${RUNNER_OS:-}" != Linux ]]; then
  echo 'Runner cleanup is restricted to GitHub-hosted Linux Actions jobs.' >&2
  exit 1
fi
printf '%s\n' 'Disk space before removing unused Android, .NET and Haskell SDKs:'
df -h / "$RUNNER_TEMP"
sudo rm -rf -- /usr/local/lib/android /usr/share/dotnet /opt/ghc
printf '%s\n' 'Disk space available for builds, image exports and disposable clusters:'
df -h / "$RUNNER_TEMP"
