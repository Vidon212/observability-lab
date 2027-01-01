#!/usr/bin/env bash
set -euo pipefail

lab_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# Fail on missing dependencies/toolchains; never download them during review.
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local
export GOCACHE="${GOCACHE:-${TMPDIR:-/tmp}/o11y-day5-go-cache}"
build_dir="$(mktemp -d "${TMPDIR:-/tmp}/o11y-day5-build.XXXXXX")"
trap 'rm -rf "$build_dir"' EXIT

for module in app beam; do
  module_dir="$lab_dir"
  if [[ "$module" == beam ]]; then module_dir="$lab_dir/beam"; fi
  echo "Checking $module_dir"
  (
    cd "$module_dir"
    test -z "$(gofmt -l .)"
    go mod verify
    go vet -mod=readonly ./...
    go test -mod=readonly -race -cover ./...
    go build -mod=readonly -o "$build_dir/$module" .
  )
done

assert_contains() {
  if [[ "$1" != *"$2"* ]]; then
    echo "Missing expected output: $2" >&2
    echo "$1" >&2
    exit 1
  fi
}

output="$("$build_dir/app")"
for expected in 'Accepted: 100001' 'Duplicates: 10000' 'Expired: 1' \
  'checkout [0,60) = 90025' 'payments [0,60) = 10000' 'revision=2 count=90025'; do
  assert_contains "$output" "$expected"
done
for shards in 1 32; do
  output="$("$build_dir/app" -shards="$shards")"
  assert_contains "$output" 'checkout [0,60) = 90025'
  assert_contains "$output" 'output keys: 2'
done
for experiment in duplicate-disabled retry-new-id; do
  output="$("$build_dir/app" -experiment="$experiment")"
  assert_contains "$output" 'checkout [0,60) = 99025'
  assert_contains "$output" 'Duplicates: 0'
done
output="$("$build_dir/app" -experiment=unsafe-sink)"
assert_contains "$output" 'revision=1 count=90000'
output="$("$build_dir/app" -experiment=zero-lateness)"
assert_contains "$output" 'Expired: 2'
assert_contains "$output" 'revision=2 count=90000'
output="$("$build_dir/app" -experiment=panes)"
assert_contains "$output" 'Naive accumulating pane sum: 700'
assert_contains "$output" 'Latest shard totals: 400'
output="$("$build_dir/app" -experiment=planning)"
for expected in 'Backlog: 36000000' '12.0 min' '160000/sec' '1.92 GB' '$33.80 per billion'; do
  assert_contains "$output" "$expected"
done
if "$build_dir/app" -shards=0 >/dev/null 2>&1; then
  echo 'Invalid shard count unexpectedly succeeded' >&2; exit 1
fi
for shards in 1 16 32; do
  output="$("$build_dir/beam" --runner=direct --shards="$shards" 2>&1)"
  for expected in 'checkout [0,60) count=650' 'payments [0,60) count=100' 'checkout [60,120) count=7'; do
    assert_contains "$output" "$expected"
  done
done
if "$build_dir/beam" --runner=dataflow >/dev/null 2>&1; then
  echo 'Nonlocal runner unexpectedly accepted' >&2; exit 1
fi
echo 'Day 5 offline builds, vet, race tests, and 14 executable smoke checks passed.'
