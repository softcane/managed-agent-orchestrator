#!/usr/bin/env bash
set -euo pipefail
[[ $# == 2 ]] || { echo 'Usage: test-image-licenses.sh IMAGE service|openai|anthropic' >&2; exit 1; }
root=$(cd "$(dirname "$0")/.." && pwd)
scratch=$(mktemp -d)
container=''
cleanup() {
  [[ -z "$container" ]] || docker rm -f "$container" >/dev/null
  rm -rf "$scratch"
}
trap cleanup EXIT
container=$(docker create --network none "$1")
docker cp "$container:/licenses" "$scratch/licenses"
python3 "$root/hack/check-image-licenses.py" "$scratch/licenses" --provider "$2"
