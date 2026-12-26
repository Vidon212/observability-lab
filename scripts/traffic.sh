#!/usr/bin/env bash
# A 500 response is intentional lab traffic. Only transport failures fail this script.
set -euo pipefail

total="${1:-1000}"
concurrency="${2:-20}"
url="${LAB_URL:-http://localhost:8080/api}"
for value in "$total" "$concurrency"; do
  if [[ ! "$value" =~ ^[1-9][0-9]*$ ]]; then
    echo "Usage: bash scripts/traffic.sh [positive request count] [positive concurrency]" >&2
    exit 2
  fi
done

pids=()
failures=0
wait_batch() {
  for pid in "${pids[@]}"; do
    if ! wait "$pid"; then
      failures=$((failures + 1))
    fi
  done
  pids=()
}

echo "Sending $total requests to $url in batches of $concurrency..."
for ((i = 1; i <= total; i++)); do
  curl --silent --show-error --max-time 10 --output /dev/null "$url" &
  pids+=("$!")
  if ((i % concurrency == 0)); then
    wait_batch
  fi
done
if ((${#pids[@]})); then
  wait_batch
fi
echo "Completed $total attempts; transport failures: $failures (HTTP 500s are expected)."
if ((failures > 0)); then
  exit 1
fi
