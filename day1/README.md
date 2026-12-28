# Day 1 — From Raw Metrics to Meaningful Signals

Based on [Observability Day 1: From Raw Metrics to Meaningful Signals](https://vinodloganathanrameshkumar.substack.com/p/observability-day-1-from-raw-metrics).

A 45-minute hands-on lab: instrument a Go HTTP service, scrape it with Prometheus, generate synthetic traffic, and use PromQL to investigate request rate, errors, and latency. Everything runs locally; no cloud account or company access is required.

```mermaid
flowchart LR
    Traffic["Synthetic traffic · curl"] -->|"GET /api"| App["Go app · :8080"]
    Prometheus["Prometheus · :9090"] -->|"scrape /metrics every 5s"| App
    Browser["PromQL in your browser"] --> Prometheus
```

**Start learning:** [45-minute lab guide](docs/lab.md). The repository contains the completed application so you can run it immediately and study each piece as you go.

**Understand the code:** [request-by-request walkthrough and debug exercises](docs/code-walkthrough.md). Start debug mode with a fixed delay and guaranteed successful responses:

```bash
LAB_DEBUG=true LAB_DELAY=100ms LAB_ERROR_PERCENT=0 docker compose up --build -d app
curl -i http://localhost:8080/api
docker compose logs --tail=20 app
```

The logs show a request ID, planned work, response status, elapsed duration, and metric updates. With local Go, use `go run . -debug -delay=100ms -error-percent=0` instead.

## Quick start with Docker

Requires Docker Engine or Docker Desktop with Compose, Bash, curl, and Git. Docker downloads the Go toolchain during the image build.

```bash
git clone https://github.com/Vidon212/observability-lab.git
cd observability-lab/day1
docker compose up --build -d
```

Open [application metrics](http://localhost:8080/metrics) and [Prometheus targets](http://localhost:9090/targets). Wait until the target is `UP`, then allow 10 seconds for baseline scrapes before generating traffic:

```bash
bash scripts/traffic.sh
```

Open [Prometheus](http://localhost:9090/query) and run:

```promql
sum(rate(lab_http_requests_total{job="observability-lab"}[1m]))
```

For the original **local Go + Docker Prometheus** workflow, follow [steps 1–2 of the guide](docs/lab.md#step-1--create-and-run-the-go-application-15-minutes). Choose one workflow at a time because both use ports 8080 and 9090.

## What you will learn

- Instrument completed HTTP requests with a counter labeled by status.
- Record duration with a histogram, including failed requests.
- Verify Prometheus scraping before trusting a query.
- Calculate requests per second, error percentage, average latency, and estimated p95 latency.
- Explain counter resets, cumulative buckets, idle periods, and label cardinality.

By default, the API sleeps for 0–499 milliseconds and returns HTTP 500 for approximately 5% of requests. These failures are intentional. `/metrics` and unknown paths do not count toward the API metrics.

## Repository map

| File | Purpose |
| --- | --- |
| [main.go](main.go) | Instrumented `/api` and `/metrics` endpoints |
| [main_test.go](main_test.go) | Success, failure, scrape isolation, and concurrent metrics tests |
| [prometheus.yml](prometheus.yml) | Prometheus scraping Go running on your host |
| [prometheus.docker.yml](prometheus.docker.yml) | Prometheus scraping the Compose app service |
| [compose.yml](compose.yml) | Full pipeline in Docker |
| [scripts/traffic.sh](scripts/traffic.sh) | Bounded concurrent synthetic traffic |
| [docs/lab.md](docs/lab.md) | Timed walkthrough, queries, exercises, and troubleshooting |
| [docs/code-walkthrough.md](docs/code-walkthrough.md) | Code explanation, debug logs, reproducible success/failure exercises |

## Verify and clean up

With Go 1.26 or newer installed (CI and Docker use Go 1.27.5):

```bash
go mod download
go mod verify
go vet ./...
go test -race -cover ./...
bash -n scripts/traffic.sh
```

Stop the Compose lab with `docker compose down`. Metrics remain in its named volume. To discard this lab's stored samples as well, use `docker compose down --volumes`.

References: [Prometheus metric types](https://prometheus.io/docs/concepts/metric_types/), [PromQL functions](https://prometheus.io/docs/prometheus/latest/querying/functions/), [Prometheus Docker installation](https://prometheus.io/docs/prometheus/latest/installation/), and [Go downloads](https://go.dev/dl/).
