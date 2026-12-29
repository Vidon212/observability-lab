# Day 3 — Distributed Metrics Aggregation & Google Cloud Dataflow

Build on Day 2's telemetry transport by learning how compatible measurements become service-level aggregates. This lab follows the supplied December 28 study outline: a dependency-free Go aggregation engine, a separate Apache Beam pipeline, and a Dataflow architecture deep dive. Both programs run locally and exit. No cloud account, credentials, or running Day 1/2 services are required.

| Study block | Time | Material |
| --- | --- | --- |
| Aggregation theory | 30 min | [Correctness and architecture](docs/aggregation-and-dataflow.md) |
| Standalone Go lab | 45 min | Walkthrough below and [code explanation](docs/code-walkthrough.md) |
| Beam and Dataflow | 60 min | [Beam lab](beam/README.md) and [execution/capacity discussion](docs/aggregation-and-dataflow.md#beam-and-dataflow) |
| Assessment | 15 min | [Questions, answers, and progress checklist](docs/assessment.md) |

## Quick start

From the repository root, with Docker running:

```bash
cd day3
docker compose run --build --rm app
```

Expected summary:

```text
Output groups: 2
Total requests: 210
HTTP 5xx errors: 10
Error rate: 4.76%
Global average: 185.71ms
Global p99: 938.24ms
```

The program also prints each status group's count, average, and p99. Latency units are **milliseconds** in this lab; Day 1/2 recorded seconds. The p99 is an interpolation estimate, not an exact observed request latency.

Watch the inputs become partial aggregates, then final groups:

```bash
docker compose run --rm app -debug -shards=2
```

Run the separate Beam example:

```bash
docker compose --profile beam run --build --rm beam
```

The first Beam build downloads a substantially larger SDK dependency graph. Its four result lines may appear in any order:

```text
checkout|success = 200
checkout|error = 10
payments|success = 300
payments|error = 20
```

Compose profiles keep Beam out of the basic aggregator workflow. Day 3 publishes no ports and starts no background servers, so it can coexist with the earlier days.

With Go 1.26+ installed (Docker and CI use Go 1.27.5), run the same programs without Docker:

```bash
# From day3/
go run .
go run . -debug -shards=2
cd beam
go mod download
go run . --runner=direct
```

Do not run `go mod init` in either checked-in module. `day3/` uses only the standard library and needs no `go.sum`; `day3/beam/` has its own pinned module and checksums.

## The 45-minute Go lab

### 1. Read the data model (5 minutes)

Open [main.go](main.go). Each `Metric` represents a pod's **delta** count, latency sum, and five noncumulative histogram bucket counts. All sample inputs belong to one metric family, environment, and time window, with compatible units and boundaries `[100, 200, 500, 1000]` ms. The final bucket is unbounded.

`Key` retains service, region, and status; pod is normally omitted. `Accumulator` keeps count, sum, and bucket counts, so it preserves enough information to calculate a weighted average and estimate a percentile later. See the [code walkthrough](docs/code-walkthrough.md) for the Go syntax and function order.

### 2. Follow one merge (20 minutes)

```bash
docker compose run --rm app -debug -shards=2
```

For `pod-a`, find `input merged` with `input_count=100`. With two shards, `pod-a` and `pod-b` initially land in different local partitions. Find `partial merged` for the status-200 key: the final count becomes 200. The status-500 group remains separate at 10.

The partitions are a single-process demonstration, not actual distributed workers. Change `-shards=2` to `-shards=3`; the final results remain the same. This is possible because counts, sums, and compatible bucket counts can be combined incrementally. Real floating-point sums can differ slightly with merge order.

### 3. Verify the calculations (5 minutes)

- Count: `100 + 100 + 10 = 210`.
- Errors: `10 / 210 × 100 = 4.7619...%`.
- Latency sum: `15000 + 20000 + 4000 = 39000 ms`.
- Weighted average: `39000 / 210 = 185.714... ms`.
- Merged noncumulative buckets: `[80, 72, 41, 17, 0]`.
- Cumulative representation: `[80, 152, 193, 210, 210]`.
- P99 target: `0.99 × 210 = 207.9`; interpolate in the 500–1000 ms bucket: `500 + (207.9 - 193) / 17 × 500 = 938.235... ms`.

### 4. Explain the merge contract (10 minutes)

Read `merge` and `aggregate`. Each input is checked **before** source dimensions are removed. Compatible partial accumulators can be merged in different orders. `merge(A, B) = merge(B, A)`, while `merge(A, A)` doubles the contribution. Commutativity and associativity do not provide deduplication.

Compare these two pods separately: 900 requests at an average of 100 ms and 100 requests at an average of 500 ms. Their average of averages is 300 ms, while their weighted average is `(90000 + 50000) / 1000 = 140 ms`. The tests check this example as well as partition invariance.

### 5. Run failure experiments (5 minutes)

Run each command from `day3/`. Schema and cumulative experiments deliberately exit with an error.

| Command | Evidence |
| --- | --- |
| `docker compose run --rm app -experiment=duplicate` | 310 requests: the extra Pod A contribution is counted again |
| `docker compose run --rm app -experiment=by-pod` | 3 output groups instead of 2; totals still agree |
| `docker compose run --rm app -experiment=drop-status` | 1 group; error rate is unavailable because status was removed |
| `docker compose run --rm app -experiment=schema` | Rejects a source with different histogram boundaries |
| `docker compose run --rm app -experiment=cumulative` | Rejects cumulative input rather than summing snapshots |
| `docker compose run --rm app -experiment=unbounded-p99` | Prints `Global p99: NaNms`: the desired quantile lies in the final unbounded bucket |

Here `NaN` means a finite interpolated p99 cannot be determined. It does not mean zero latency. The schema and temporality guards are teaching checks; they do not implement re-bucketing or source-specific cumulative-to-delta conversion.

## Verify and clean up

From `day3/`, with Go installed:

```bash
go vet ./...
go test -race -cover ./...
cd beam
go mod verify
go vet ./...
go test -race -cover ./...
```

The modules have separate test runs; `go test ./...` in `day3/` does not include its nested `beam/` module. CI runs both.

The one-shot Compose commands remove their containers with `--rm`. Run `docker compose --profile beam down` from `day3/` to remove the day's Compose network when finished. There are no Day 3 data volumes.

Limits: synthetic, bounded data; fixed units/schema and one shared window/environment; no ingestion adapter, deduplication, persistent state, source reset handling, event-time windows, or production-scale overflow protection. Pub/Sub delivery, watermarks, triggers, and late data belong to Day 4.
