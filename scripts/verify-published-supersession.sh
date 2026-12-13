#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 6 || $4 != host=/tmp/* ]]; then
  echo 'Usage: verify-published-supersession.sh VERSION MERGE_SHA C2J_SNAPSHOT DISPOSABLE_SOCKET_DSN EMPTY_BLOB_DIR EVIDENCE_DIR' >&2
  exit 2
fi
version=$1
merge_sha=$2
c2j=$(cd "$3" && pwd)
dsn=$4
blobs=$(cd "$5" && pwd)
mkdir -p "$6"
evidence=$(cd "$6" && pwd)
scratch=$(mktemp -d)
server=''
cleanup() {
  if [[ -n $server ]]; then kill "$server" 2>/dev/null || true; wait "$server" 2>/dev/null || true; fi
  rm -rf -- "$scratch"
}
trap cleanup EXIT
while IFS='=' read -r name _; do
  case "$name" in C2J_CURRENT_*|C2J_CHILD_*|C2J_TENANT_ID|PULSE_*) unset "$name";; esac
done < <(env)
export GOWORK=off GOFLAGS=
jobdb=v0.0.99-0.20261202035718-c3d4816850a0
provider=github.com/colony-2/pgjobdb
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd "$scratch"
bash "$script_dir/prepare-supersession-pairing.sh" "$c2j" "$scratch"
go mod init supersession-published-consumer
go mod edit -require="$provider@$version" -require="github.com/colony-2/jobdb@$jobdb"
go mod download -json "$provider@$version" > "$evidence/module-download.json"
module_dir=$(python3 - "$evidence/module-download.json" "$merge_sha" "$version" <<'PY'
import json, sys
with open(sys.argv[1]) as evidence:
    module = json.load(evidence)
assert module.get('Origin', {}).get('Hash') == sys.argv[2], module
assert module.get('Version') == sys.argv[3] and module.get('Sum') and module.get('GoModSum'), module
print(module['Dir'])
PY
)
go mod tidy
go list -mod=readonly -m -json all > "$evidence/module-list.jsonl"
test "$(go list -mod=readonly -m -f '{{.Version}}' github.com/colony-2/jobdb)" = "$jobdb"
test "$(go list -mod=readonly -m -f '{{.Version}}' "$provider")" = "$version"
test -z "$(go list -mod=readonly -m -f '{{if .Replace}}{{.Path}}{{end}}' all | tr -d '\n')"
go build -mod=readonly -o "$scratch/server" .
go version -m "$scratch/server" > "$evidence/binary-modules.txt"
"$scratch/server" "$dsn" "$blobs" > "$evidence/postgres-http-server.log" 2>&1 &
server=$!
for ((attempt=0; attempt<100; attempt++)); do
  if IFS= read -r address < "$evidence/postgres-http-server.log" && [[ $address == http://127.0.0.1:* ]]; then break; fi
  kill -0 "$server"
  sleep 0.1
done
[[ $address == http://127.0.0.1:* ]]
cd "$c2j"
export C2J_EXACT_JOB_TEST_URL="$address"
go test -mod=readonly -tags=integration -count=1 -json ./pkg/worker/compiler \
  -run '^TestSupersessionRunAndGetDownstreamResult$/^postgres$' > "$evidence/c2j-recipe-follow.jsonl"
for check in authorized withheld; do
  rg -q '"Action":"pass".*"Test":"TestSupersessionRunAndGetDownstreamResult/postgres/'"$check"'"' "$evidence/c2j-recipe-follow.jsonl"
done
cd "$module_dir"
go test -mod=readonly -tags=integration -count=1 -json ./pkg/pgjobdb/runtime/integration \
  -run '^(TestPostgresSupersessionReplay|TestPostgresSupersessionAtomicity|TestPostgresSupersessionLinkedCancellation)$' \
  > "$evidence/published-http-replay.jsonl"
