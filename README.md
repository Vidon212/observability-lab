# Observability Lab

Daily hands-on labs, with a separate runnable project for each day.

| Lab | What you build | Start here |
| --- | --- | --- |
| Day 1 | Go HTTP metrics → Prometheus; request rate, errors, latency | [Day 1 guide](day1/README.md) |
| Day 2 | Go OpenTelemetry SDK → OTLP → Collector → Prometheus, plus traces | [Day 2 guide](day2/README.md) |
| Day 3 | Merge distributed metric counts and histograms; run Beam locally; understand Dataflow | [Day 3 guide](day3/README.md) |
| Day 4 | Event-time windows, watermarks, late panes, and bounded Beam windowing | [Day 4 guide](day4/README.md) |
| Day 5 | Retry-safe deltas, sharded aggregation, revision-aware corrections, and production capacity planning | [Day 5 guide](day5/README.md) |

From the repository root:

```bash
# Day 1: application :8080, Prometheus :9090
cd day1
docker compose up --build -d
```

Or, in another terminal from the repository root:

```bash
# Day 2: Collector :4317/:4318, metrics :8889, health :13133, Prometheus :9091
cd day2
docker compose up --build -d
```

Day 2 generates 200 synthetic checkout operations and then exits; the Collector and Prometheus remain running for inspection. Run `docker compose run --rm app` from `day2/` for another batch. Each day has its own Compose project and data volume, so both can run together.

Day 3 runs finite aggregation examples with no published ports or cloud account:

```bash
# From the repository root
cd day3
docker compose run --build --rm app
docker compose run --rm app -debug -shards=2
docker compose --profile beam run --build --rm beam
```

The standalone Go module has no external dependencies. The separate `day3/beam/` module pins Apache Beam and demonstrates `CombinePerKey` with the local Direct Runner.

Day 4 is a local Go streaming simulator plus a separate bounded Beam module. With an existing Go installation:

```bash
cd day4
go run . -debug
go run . -experiment=panes
bash scripts/verify.sh
```

The simulator uses only the standard library. Its verification script runs both modules offline using already cached Beam dependencies, and fails instead of installing software or downloading missing modules. See the [Day 4 guide](day4/README.md) for interactive replay, fixed/sliding windows, and the distinction between manual watermark tests and bounded Beam behavior.

Day 5 adds a production correctness simulator and bounded two-stage Beam aggregation:

```bash
cd day5
GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go run .
GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go run . -experiment=panes
bash scripts/verify.sh
```

See the [Day 5 guide](day5/README.md) for failure injections, backlog/cost calculations, and local verification limits. The verification script builds and tests both modules using existing Go and cached dependencies only.

Run all lab commands from the relevant day's directory. The original Day 1 files and walkthroughs now live in `day1/`.

Day 2 follows [Observability Day 2: From Application to OpenTelemetry Collector](https://vinodloganathanrameshkumar.substack.com/p/observability-day-2-from-application).
