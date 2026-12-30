#!/usr/bin/env bash
set -euo pipefail

lab_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Fail on missing cached dependencies instead of downloading modules/toolchains.
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local
export GOCACHE="${GOCACHE:-${TMPDIR:-/tmp}/o11y-day4-go-cache}"

for module_dir in "$lab_dir" "$lab_dir/beam"; do
  echo "Checking $module_dir"
  (
    cd "$module_dir"
    test -z "$(gofmt -l .)"
    go mod verify
    go vet -mod=readonly ./...
    go test -mod=readonly -race -cover ./...
  )
done

assert_contains() {
  if [[ "$1" != *"$2"* ]]; then
    echo "Missing expected output: $2" >&2
    echo "$1" >&2
    exit 1
  fi
}

cd "$lab_dir"
output="$(go run -mod=readonly . -interactive < examples/replay.txt)"
assert_contains "$output" 'LATE UPDATE checkout [0,10) value=325'
assert_contains "$output" 'DROP late event:'
output="$(go run -mod=readonly . -experiment=panes)"
assert_contains "$output" 'Naive pane sum (accumulating): 1200'
assert_contains "$output" 'Revision-aware sink: 500'
assert_contains "$output" 'Deduplicating additive sink: 500'

cd beam
output="$(go run -mod=readonly . --runner=direct --input=events.jsonl 2>&1)"
for expected in \
  'checkout [0,10) count=325' \
  'checkout [10,20) count=50' \
  'payments [0,10) count=300' \
  'payments [10,20) count=100'; do
  assert_contains "$output" "$expected"
done
echo "Day 4 offline checks and executable smoke tests passed."
