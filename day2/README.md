# Day 2 — Application to OpenTelemetry Collector

A 45-minute lab based on [Observability Day 2: From Application to OpenTelemetry Collector](https://vinodloganathanrameshkumar.substack.com/p/observability-day-2-from-application). Generate synthetic checkout operations, export metrics and traces with OTLP, inspect the Collector, and query metrics with Prometheus.

```mermaid
flowchart LR
    App["Go SDK · checkout-lab"] -->|"OTLP/gRPC :4317 · push"| Collector["Collector · memory limiter → batch"]
    Collector --> Debug["Debug logs · metrics and traces"]
    Prometheus["Prometheus · localhost:9091"] -->|"scrape :8889 · pull"| Collector
```

Unlike [Day 1](../day1/README.md), the application runs a finite workload rather than serving HTTP. The 200 operations carry synthetic HTTP status attributes. The Collector exposes the Prometheus metrics endpoint; the application does not expose `/metrics`.

## Quick start

Requires Docker with Compose and curl. Run from `day2/`:

```bash
cd day2 # if currently at the repository root
# Start receiving and scraping before generating operations.
docker compose up -d collector prometheus
curl --fail http://localhost:13133/
docker compose up --build -d app
docker compose logs -f app
```

If the health curl fails during startup, retry it. The app finishes after approximately 70 seconds; stop following its logs with Ctrl+C. Its providers flush remaining metrics and spans on exit. No host Go installation is needed for this workflow.

In another terminal, from `day2/`:

```bash
docker compose logs --tail=150 collector
curl --silent --fail http://localhost:8889/metrics | grep '^lab_'
```

Open [Prometheus targets](http://localhost:9091/targets), then [the query page](http://localhost:9091/query). The `otel-day2` target should be `UP`. Port 9091 allows Day 1's Prometheus to keep using 9090.

## 45-minute walkthrough

| Step | Time | Evidence |
| --- | --- | --- |
| Configure and start the Collector | 10 min | Health endpoint responds; both pipelines are enabled |
| Read and run the SDK application | 15 min | Completed operations appear in app logs |
| Inspect OTLP and query metrics | 10 min | Resource, cumulative sum, histogram, and spans arrive |
| Stop and recover the Collector | 10 min | Explain failures, recovery, and possible loss |

### 1. Follow the Collector configuration

Open [collector.yaml](collector.yaml). The OTLP receiver accepts gRPC on 4317 and HTTP on 4318; this app uses gRPC. OTLP/HTTP routes are `/v1/metrics`, `/v1/traces`, and `/v1/logs`, although this lab enables only metrics and traces pipelines.

Processors run in listed order: `memory_limiter` can refuse telemetry under memory pressure, then `batch` groups it for export. `send_batch_size: 512` triggers a send; it is not a strict upper bound. Metrics go to both `debug` and `prometheus`. Traces go to `debug`, so inspect spans in logs rather than a trace UI. The health extension checks process health; verify actual data arrival separately.

The Collector image matches the article's `0.120.0` lab pin. The Go SDK is pinned to `v1.35.0`; these are reproducible teaching dependencies. All published ports bind to localhost, and OTLP uses plaintext within the local lab.

### 2. Understand and run the application

Read [main.go](main.go) alongside the [code walkthrough](docs/code-walkthrough.md).

- Resource: `service.name=checkout-lab` identifies the producer.
- Scope: `checkout-lab` names the instrumentation.
- Instruments: `lab.requests` counts completed operations, and `lab.request.duration` records seconds in explicit histogram buckets.
- Data point attributes: `http.response.status_code` has only 200 and 500. Request IDs would create unbounded metric series.
- A periodic reader exports cumulative metrics every five seconds. A batch span processor exports `checkout.process` spans. Failures contribute to both metrics and mark their spans as errors.

For a reproducible successful batch:

```bash
docker compose run --rm app -requests=200 -delay=100ms -pause=100ms -error-percent=0
```

For guaranteed failures, use `-error-percent=100`. Run one app batch at a time: multiple producers with the same resource and metric attributes can collide at the Prometheus exporter. Restarting the app creates a new cumulative stream, so its counters can reset.

### 3. Inspect and query

```bash
docker compose logs --tail=300 collector
curl --silent --fail http://localhost:8889/metrics | grep '^lab_'
```

Find `checkout-lab` in the Collector resource fields, `lab.requests` as a monotonic cumulative Sum, `lab.request.duration` as a Histogram, and spans with trace/span IDs. The SDK aggregates observations locally; it does not send one metric message per operation. Trace IDs stay in spans rather than metric attributes.

The pinned exporter translates the application names to `lab_requests_total` and `lab_request_duration_seconds`. Inspect the endpoint if using other versions, since translation can change names and labels. In Prometheus:

```promql
up{job="otel-day2"}
```

Requests per second:

```promql
sum(rate(lab_requests_total{job="otel-day2"}[1m]))
```

Error percentage:

```promql
100 * sum(rate(lab_requests_total{job="otel-day2",http_response_status_code="500"}[1m]))
/ sum(rate(lab_requests_total{job="otel-day2"}[1m]))
```

Estimated p99 duration in seconds:

```promql
histogram_quantile(0.99,
  sum by (le) (rate(lab_request_duration_seconds_bucket{job="otel-day2"}[1m])))
```

Wait for at least two scrapes and query while a batch is running. A zero-failure run may have no 500 series because the SDK creates attribute streams when recorded. An idle window can produce zero throughput and undefined latency/error ratios. Bucket quantiles are estimates.

After one fresh default run, the sum of `lab_requests_total` across statuses and the histogram counts should both equal 200. About 5% of operations fail, with random variation. Check the raw endpoint soon after completion: the Collector's Prometheus exporter eventually expires inactive metrics.

For temporality practice, compare three cumulative snapshots of 100, 180, and 300. They describe 300 total operations, with interval increments of 100, 80, and 120. Adding snapshots gives an incorrect total of 580. Resets, source identity, ordering, and missing intervals matter when converting temporality.

### 4. Break and recover the pipeline

Keep a longer workload running in terminal 1:

```bash
docker compose run --rm app -requests=1000
```

In terminal 2:

```bash
docker compose stop collector
# Wait 15–20 seconds while watching terminal 1 for export errors.
docker compose start collector
docker compose logs --tail=100 collector
```

Watch the target go down and recover. Inspect export errors, resumed metrics, span gaps, and counter values. SDK retries and queues are bounded; recovery does not prove every span survived. The Collector's exporter state also resets on restart. A cumulative metric snapshot can recover a total that does not imply recovery of every individual trace.

**Completion check:** explain push versus pull, resource versus point attributes, why the memory limiter comes first, and why a health response alone cannot establish pipeline health. Record one request-rate query and one p99 result with units. Describe why temporality conversion needs state and source affinity, and why retries do not promise exactly-once delivery.

## Run Go on the host instead

Requires Go 1.26+ (Docker and CI use 1.27.5). Start only infrastructure, then run the same app locally:

```bash
docker compose up -d collector prometheus
go mod download
go run .
```

Exporters default to `localhost:4317`. Compose sets `OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4317` for its app. Use one app workflow at a time. Do not run `go mod init` in this clone; the module and checksums already exist.

## Verify and clean up

```bash
go mod verify
go vet ./...
go test -race -cover ./...
docker compose config --quiet
docker compose run --rm --no-deps collector validate --config=/etc/otelcol-contrib/config.yaml
docker run --rm --entrypoint promtool -v "$PWD:/work:ro" \
  prom/prometheus:v3.17.0 check config /work/prometheus.yml
```

Stop infrastructure with `docker compose down`. Add `--volumes` only when you want to delete this day's Prometheus history. Detailed debug telemetry is available in container logs while the containers exist.

| Symptom | Check |
| --- | --- |
| App exited successfully | Expected after 200 operations; run `docker compose run --rm app` again. |
| Export connection errors | Check Collector logs and endpoint; a container uses `collector:4317`, a host app uses `localhost:4317`. |
| Health responds but metrics are empty | Generate operations, wait five seconds plus batching, and inspect debug logs. |
| Target is UP but no lab data | UP proves scraping works; inspect the metrics endpoint for application series and generate another batch. |
| Port already allocated | Stop the conflicting service or change the host side of the Compose mapping. |
| Docker unavailable | Start Docker Desktop or your Docker Engine. |

References: [Go instrumentation](https://opentelemetry.io/docs/languages/go/instrumentation/), [Collector configuration](https://opentelemetry.io/docs/collector/configuration/), [metrics data model](https://opentelemetry.io/docs/specs/otel/metrics/data-model/).
