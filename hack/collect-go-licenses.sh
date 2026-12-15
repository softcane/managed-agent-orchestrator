#!/usr/bin/env bash
# GOOS/GOARCH must match the binary. Run from the module being packaged.
set -euo pipefail
[[ $# -ge 3 ]] || { echo 'Usage: collect-go-licenses.sh OUTPUT BINARY PACKAGE...' >&2; exit 1; }
output=$1 binary=$2
shift 2
[[ ! -e "$output" ]] || { echo 'License output must not already exist.' >&2; exit 1; }
tool=${GO_LICENSES:?Set GO_LICENSES to the pinned go-licenses v2.0.1 binary}
"$tool" save "$@" --save_path="$output/dependencies"
"$tool" report "$@" > "$output/dependencies.csv"
mkdir -p "$output/go"
cp "$(go env GOROOT)/LICENSE" "$(go env GOROOT)/PATENTS" "$output/go/"
go version -m -json "$binary" > "$output/build-info.json"
# Avoid embedding the builder's absolute path in the image manifest.
python3 - "$output/build-info.json" <<'PY'
import json
from pathlib import Path
import sys
p = Path(sys.argv[1])
d = json.loads(p.read_text())
d['Path'] = Path(d.get('Path', 'binary')).name
p.write_text(json.dumps(d, indent=2) + '\n')
PY
