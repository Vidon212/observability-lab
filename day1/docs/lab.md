# Part 2 — Hands-on lab: build a local metrics pipeline

**Time:** 45 minutes. **Tools:** Go, Prometheus, Docker, Bash, and curl. No GCP account or internal company access is required.

By the end, you will have a working metrics pipeline and evidence that answers three questions: How much traffic are we serving? How often does it fail? How long does it take?

| Step | Time | Checkpoint |
| --- | --- | --- |
| 1. Create and run the Go application | 15 min | `/api` responds and `/metrics` exposes your instruments |
| 2. Configure Prometheus | 10 min | The application target is `UP` |
| 3. Generate traffic | 5 min | Counters and histogram counts increase |
| 4. Query and investigate | 15 min | You can explain throughput, errors, and latency |

## Before you start

For the host workflow, install **Go 1.26+**, Docker with host-gateway support, Git, Bash, and curl. The checked-in dependencies are pinned in `go.mod` and `go.sum`; the container and CI use Go 1.27.5. Make sure Docker is running and ports 8080 and 9090 are available.

```bash
git clone https://github.com/Vidon212/observability-lab.git
cd observability-lab/day1
go version
docker version
```

If you do not have Go installed, run `docker compose up --build -d` from the `day1/` directory instead. This starts both services using Docker networking. Read steps 1–2 to understand the application and scrape configuration, then continue at step 3. Do not also start the host workflow.

## Step 1 — Create and run the Go application (15 minutes)

### Understand the instruments

Open [main.go](../main.go). It is the completed application for this exercise.

For a slower explanation of the Go syntax and each stage of a request, follow the [code walkthrough and debug exercises](code-walkthrough.md). Debug mode lets you choose a fixed delay and force success or failure while watching the metric updates.

The service exposes:

- `/api`: simulates 0–499 ms of work, then returns `200 OK` or a synthetic `500` with roughly 5% probability.
- `/metrics`: exposes metrics in Prometheus text format.

The two application instruments are:

```go
requests := prometheus.NewCounterVec(prometheus.CounterOpts{
    Name: "lab_http_requests_total",
    Help: "Total completed API requests by HTTP status.",
}, []string{"status"})

latency := prometheus.NewHistogram(prometheus.HistogramOpts{
    Name:    "lab_http_request_duration_seconds",
    Help:    "API handler duration in seconds, including synthetic work.",
    Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2},
})
```

The counter has two bounded label values: `status="200"` and `status="500"`. Both start at zero so queries work even before a failure occurs. Never use request IDs, arbitrary URLs, or user IDs as metric labels: every distinct label combination creates another time series.

The histogram records the handler's elapsed duration in **seconds**. A deferred observation runs on both the success and failure paths. It includes simulated work and writing the response; it does not measure the full client's network round trip. `/metrics` requests do not increment these API instruments.

If building a separate copy from an empty directory, initialize it with `go mod init observability-lab` and install `github.com/prometheus/client_golang@v1.25.0` with `go get`. In this clone, the module already exists; use the checked-in files and `go mod download`.

### Run and inspect

In terminal 1:

```bash
go mod download
go run .
```

Keep it running. In terminal 2:

```bash
curl -i http://localhost:8080/api
curl -s http://localhost:8080/metrics
```

Find these metric names:

```text
lab_http_requests_total{status="200"}
lab_http_requests_total{status="500"}
lab_http_request_duration_seconds_bucket
lab_http_request_duration_seconds_sum
lab_http_request_duration_seconds_count
```

**Checkpoint:** after one completed API call, the sum of the two status counters and the histogram `_count` are both 1. A `500` response is expected occasionally.

## Step 2 — Configure Prometheus (10 minutes)

Inspect [prometheus.yml](../prometheus.yml):

```yaml
global:
  scrape_interval: 5s
  scrape_timeout: 4s

scrape_configs:
  - job_name: observability-lab
    static_configs:
      - targets: ["host.docker.internal:8080"]
```

Prometheus pulls `/metrics` every five seconds. From inside its container, `localhost` refers to the Prometheus container. `host.docker.internal` points to the host running your Go application.

In terminal 2, from the `day1/` directory:

```bash
docker run --rm --name observability-lab-prometheus \
  -p 127.0.0.1:9090:9090 \
  --add-host=host.docker.internal:host-gateway \
  -v "$PWD/prometheus.yml:/etc/prometheus/prometheus.yml:ro" \
  prom/prometheus:v3.17.0
```

Keep it running. Open [Prometheus targets](http://localhost:9090/targets) and wait for `observability-lab` to show `UP`. Open [the query page](http://localhost:9090/query) and execute:

```promql
up{job="observability-lab"}
```

**Checkpoint:** the value is `1`. Wait at least ten seconds for baseline scrapes before generating traffic. A working `/metrics` page alone does not prove Prometheus can reach it.

The Compose workflow uses [prometheus.docker.yml](../prometheus.docker.yml), which targets `app:8080` through the Compose network instead. This avoids host-gateway differences between operating systems.

## Step 3 — Generate traffic (5 minutes)

In terminal 3, from the `day1/` directory:

```bash
bash scripts/traffic.sh 1000 20
```

This sends 1,000 requests in batches of up to 20 concurrent clients. Each batch waits for completion before starting the next. It treats synthetic HTTP 500s as valid lab traffic and reports connection failures separately. To use another local address, set `LAB_URL`:

```bash
LAB_URL=http://localhost:8080/api bash scripts/traffic.sh 200 10
```

The original inline version is also useful for learning; run it in Bash:

```bash
for i in $(seq 1 1000); do
  curl -s http://localhost:8080/api > /dev/null &
  if (( i % 20 == 0 )); then wait; fi
done
wait
```

Inspect [the application metrics](http://localhost:8080/metrics) again. After a fresh app processes 1,000 requests, you should see approximately 950 successes and 50 failures; exact values vary. Earlier manual requests also count. The histogram count should equal the sum of the two status counters once all requests finish.

For longer graphs, keep generating traffic with:

```bash
while true; do bash scripts/traffic.sh 1000 20 || break; done
```

Stop the loop with Ctrl+C when finished.

## Step 4 — Query and investigate (15 minutes)

Use the [Prometheus query page](http://localhost:9090/query). Start with the table view; switch to a graph spanning the last five minutes. Leave traffic running while comparing the queries. At least two scrapes within a query window are needed for `rate()`.

### Request throughput

```promql
sum(rate(lab_http_requests_total{job="observability-lab"}[1m]))
```

This returns requests per second, averaged over the last minute. Split it by status:

```promql
sum by (status) (rate(lab_http_requests_total{job="observability-lab"}[1m]))
```

Use `rate()` before aggregation so it can handle each counter's resets independently. A raw counter reports the total since startup; it does not report requests per second.

### Error percentage

```promql
100 *
sum(rate(lab_http_requests_total{job="observability-lab",status="500"}[1m]))
/
sum(rate(lab_http_requests_total{job="observability-lab"}[1m]))
```

Expect a value around 5 during sustained traffic. Short samples fluctuate. When there are no requests in the window, the denominator is zero and the result is `NaN`: an idle service has no measured error percentage for that window.

### Average latency in seconds

```promql
sum(rate(lab_http_request_duration_seconds_sum{job="observability-lab"}[1m]))
/
sum(rate(lab_http_request_duration_seconds_count{job="observability-lab"}[1m]))
```

Expect roughly 0.25 seconds during traffic. Actual values include scheduling and response-writing overhead. The histogram combines success and failure durations.

### Estimated p95 latency in seconds

```promql
histogram_quantile(
  0.95,
  sum by (le) (
    rate(lab_http_request_duration_seconds_bucket{job="observability-lab"}[1m])
  )
)
```

This estimates the duration below which 95% of observations fall. Keep the `le` label when aggregating classic histogram buckets. Quantiles are estimates interpolated within buckets; finer buckets improve resolution near a boundary. With this workload, p95 will usually be near 0.5 seconds.

### Fraction of requests completed within 250 ms

```promql
100 *
sum(rate(lab_http_request_duration_seconds_bucket{job="observability-lab",le="0.25"}[1m]))
/
sum(rate(lab_http_request_duration_seconds_count{job="observability-lab"}[1m]))
```

Expect around 50% during sustained traffic. Buckets are cumulative: a 40 ms observation increments every finite bucket here, plus `+Inf`. The `+Inf` bucket equals `_count`; adding buckets together would count observations multiple times.

### Three short investigations

1. **Traffic stops:** stop the traffic generator. After one minute without new requests, throughput approaches zero and latency/error ratios become undefined. Explain why a five-minute window takes longer to reflect the stop.
2. **Application stops:** stop the Go process (or run `docker compose stop app`). Within the next failed scrape, `up` becomes `0`. Explain why this is a different signal from zero traffic. Restart the app with `go run .` or `docker compose start app`.
3. **Counter resets:** after restarting the app, generate traffic and inspect the raw counters alongside `rate()`. Counters restart from zero; Prometheus handles resets when calculating their rate. Historical samples remain in Prometheus while the server retains its data.

**Completion check:** write down one throughput result, one error percentage, and one p95 result with units. Explain why the p95 is an estimate, why HTTP 500s belong in the latency histogram, and why request IDs should not be labels.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| `go: command not found` | Install Go from [go.dev](https://go.dev/dl/) or use the Compose workflow. |
| Docker daemon unavailable | Start Docker Desktop or the Docker Engine service. |
| Port already allocated | Stop the service occupying 8080/9090; use only one lab workflow. |
| Target `DOWN` | Read the target's last scrape error; confirm the Go app is running, the mounted file is correct, and host-gateway networking works. VPNs, firewalls, remote Docker daemons, or rootless Docker may change host reachability. Try Compose for service-to-service networking. |
| Missing query result | Confirm `up` is 1, generate traffic, and wait for at least two scrapes. Check the job name and metric spelling. |
| A query returns `NaN` | Keep traffic running; a rate ratio or quantile has no useful value when there are no observations. |
| Roughly 5% HTTP 500s | The application deliberately injects failures. curl without `--fail` still exits successfully for these HTTP responses. |
| P95 is not exact | Classic histograms estimate quantiles using bucket boundaries; the workload and runtime scheduling also vary. |

## Clean up

For the host workflow, stop `go run .` and the foreground Prometheus container with Ctrl+C. `--rm` removes the stopped container; the host example does not configure reusable named storage.

For Compose:

```bash
docker compose down
```

To also delete the lab's stored Prometheus samples:

```bash
docker compose down --volumes
```

## Further reading

- [Prometheus metric types](https://prometheus.io/docs/concepts/metric_types/)
- [PromQL functions: rate and histogram_quantile](https://prometheus.io/docs/prometheus/latest/querying/functions/)
- [Histograms and summaries](https://prometheus.io/docs/practices/histograms/)
- [Running Prometheus with Docker](https://prometheus.io/docs/prometheus/latest/installation/)
