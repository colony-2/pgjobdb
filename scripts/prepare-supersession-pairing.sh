#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 2 ]]; then
  echo 'Usage: prepare-supersession-pairing.sh C2J_SNAPSHOT SCRATCH_MODULE_DIR' >&2
  exit 2
fi
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
python3 - "$1/testdata/pairing/jobdb-postgres/main.go" "$2/main.go" <<'PY'
from pathlib import Path
import sys

source = Path(sys.argv[1]).read_text()
for old, new in (
    ('\n\t"io"', ''),
    ('\n\t"github.com/colony-2/pgjobdb/pkg/pgjobdb/projects"', ''),
    ('if _, err := projects.Initialize(jobdb.WithProjectAdministration(ctx, allow), database, strings.Repeat("1", 64), io.Discard); err != nil {',
     'servingDSN, err := initializePairingDatabase(jobdb.WithProjectAdministration(ctx, allow), database, os.Args[1])\n\tif err != nil {'),
    ('PostgresDSN: os.Args[1]', 'PostgresDSN: servingDSN'),
):
    if source.count(old) != 1:
        raise SystemExit(f'unexpected pairing harness input: {old}')
    source = source.replace(old, new)
Path(sys.argv[2]).write_text(source)
PY
cp -- "$script_dir/testdata/supersession-pairing/setup.go" "$2/setup.go"
