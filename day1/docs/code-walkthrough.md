# Understand the code by following one request

The application has two jobs: respond to `/api` requests and expose measurements at `/metrics`. Prometheus periodically reads those measurements and stores their history. Debug logs let you watch the steps inside the application between two scrapes.

## Start with one predictable request

From the `day1/` directory, with Docker running:

```bash
LAB_DEBUG=true LAB_DELAY=100ms LAB_ERROR_PERCENT=0 docker compose up --build -d
curl -i http://localhost:8080/api
docker compose logs --tail=20 app
```

This also works if the lab is already running: Compose recreates the app when its command changes. Recreating the app resets its in-memory counters; the Prometheus volume retains historical samples.

With local Go, stop any app already using port 8080 and run this instead:

```bash
go run . -debug -delay=100ms -error-percent=0
```

Use a second terminal for curl. You should receive `200 OK`, an `X-Lab-Request-ID` header, and an `OK` body. That header's value connects the response to the log messages. IDs are local to this app process and restart at 1 when the app restarts.

The following illustrates the relevant log fields; timestamps, field order, request IDs, and measured duration will vary:

```text
level=DEBUG msg="api request started" request_id=1 method=GET path=/api
level=DEBUG msg="synthetic work planned" request_id=1 delay_ms=100 will_fail=false
level=DEBUG msg="api request completed" request_id=1 status=200 duration_seconds=0.1004 counter_increment=1 histogram_observations=1
```

The log fields describe updates for **this request**, rather than the current global counter value. Concurrent requests can interleave; follow the same `request_id` to read one request's lifecycle.

## The path through main.go

```mermaid
flowchart TD
    Main["main: parse options and create logger"] --> Registry["Create metrics registry"]
    Registry --> Routes["newHandler: create instruments and routes"]
    Routes --> Listen["Listen on :8080"]
    Listen --> API["GET /api: start timer and assign ID"]
    API --> Plan["Choose delay and failure outcome"]
    Plan --> Work["Sleep to simulate work"]
    Work --> Outcome{"Synthetic failure?"}
    Outcome -->|yes| Error["Write 500 and return"]
    Outcome -->|no| OK["Write 200 OK and return"]
    Error --> Record["defer: increment status counter and observe duration"]
    OK --> Record
    Listen --> Scrape["GET /metrics: expose current measurements"]
```

### 1. main configures the process

Go starts at `func main()`. It reads three command-line flags:

| Go flag | Compose environment variable | Default | Meaning |
| --- | --- | --- | --- |
| `-debug` | `LAB_DEBUG` | `false` in Go; `true` in Compose | Show request steps and scrape debug messages |
| `-delay` | `LAB_DELAY` | `-1ms` | `-1ms` means random 0–499 ms; `0s` through `2s` chooses a fixed delay |
| `-error-percent` | `LAB_ERROR_PERCENT` | `5` | Probability of returning a synthetic 500, from 0 to 100 |

These environment variables are translated into flags by [compose.yml](../compose.yml). For `go run`, use the flags directly. To see their help, run `go run . -help`.

`flag.Bool`, `flag.Duration`, and `flag.Int` return pointers. In `*debug`, the `*` reads the value stored at that pointer. Invalid simulation settings stop the app with an error rather than silently accepting an unexpected workload.

`slog.NewTextHandler` writes structured text logs to standard error. The default level is INFO, so per-request DEBUG messages are hidden until you enable `-debug`. Docker captures standard error, which is why `docker compose logs app` shows these messages.

### 2. The registry holds the instruments

`prometheus.NewRegistry()` creates a collection of metrics in this Go process. `MustRegister` adds collectors to it; registration mistakes, such as duplicate incompatible metric names, cause a panic so they are visible during startup.

`main` registers Go runtime and process collectors. These explain the extra `go_...` and `process_...` metrics on `/metrics`.

Then `newHandler` registers your two custom instruments:

- `requests`: a **counter vector**, with separate counters for status 200 and status 500. `.WithLabelValues("200")` selects one counter; `.Inc()` adds one to it.
- `latency`: a **histogram**. `.Observe(duration)` records one elapsed duration and updates its cumulative buckets, sum, and count.

Calling `WithLabelValues` once for each status at startup exposes both counters at zero. It does not increment them.

The registry holds current measurements in memory. Prometheus is a separate process that stores the samples it collects; the Go app does not send metrics to Prometheus.

### 3. newHandler connects URLs to functions

`http.NewServeMux()` creates a router. `HandleFunc("/api", ...)` connects that path to a Go function. `w http.ResponseWriter` is how the function writes a response, and `r *http.Request` contains the incoming request.

`HandleFunc("/metrics", ...)` delegates to `promhttp.HandlerFor`, which reads the registry and formats its metrics for Prometheus. In debug mode it also logs `metrics scraped`. Opening `/metrics` manually produces the same message; the message alone does not identify who requested it.

`newHandler` returns an `http.Handler`: something the HTTP server can call for each incoming request. Passing the registry, simulation function, and logger into it lets tests substitute predictable behavior without starting a real server.

### 4. Each API call starts a timer and gets an ID

```go
start := time.Now()
requestID := requestIDs.Add(1)
```

Go's HTTP server can handle multiple requests concurrently. `atomic.Uint64` safely assigns each request a unique increasing ID within this process. A normal shared integer increment would need synchronization.

The app returns the ID in a response header and uses `logger.With("request_id", requestID)` to add it to every debug message for that request. The ID is deliberately absent from the metrics: adding one series per request would make the number of series grow without bound.

### 5. defer schedules the measurements for the end

```go
status := http.StatusOK
defer func() {
    duration := time.Since(start).Seconds()
    requests.WithLabelValues(fmt.Sprint(status)).Inc()
    latency.Observe(duration)
    // Log the completed request after the metric updates.
}()
```

`defer` schedules the function to run as this handler exits. It runs after either response branch. This keeps the counter and histogram updates in one place so the 500 path is measured too.

This anonymous function is a **closure**: it can read variables from the surrounding handler. It reads `status` when it runs, so if the error branch changes status to 500, the correct counter is incremented. `fmt.Sprint(status)` turns the integer status into the string label value.

The duration includes the handler's simulated work, response writing, and earlier debug logging. It excludes the final completion log, which runs after the duration is captured. It measures server handler time rather than the full client round trip. Logging can affect timing, so disable debug mode when comparing performance.

### 6. The simulation chooses what happens

`simulate()` returns two values: a `time.Duration` and a `bool` indicating failure. The function supplied by `main` either picks a random delay or uses your fixed delay. It compares `rand.Intn(100)` (an integer from 0 to 99) against the chosen error percentage.

- At 0%, no value is less than 0: every response succeeds.
- At 5%, values 0–4 fail: roughly one in twenty responses fails.
- At 100%, all values are less than 100: every response fails.

`time.Sleep(delay)` then simulates work. This is deliberately artificial: it adds latency without doing equivalent CPU work. A histogram observation is added only when the handler finishes, so requests still sleeping are not yet counted.

### 7. The response selects the status

For failure, the handler sets `status = http.StatusInternalServerError`, calls `http.Error` to write HTTP 500, and returns. For success, `w.Write` writes `OK`; Go implicitly sends HTTP 200 when no other status has been written.

The deferred function then increments exactly one status counter and adds exactly one histogram observation. A completed HTTP 500 is still a completed request and has latency worth measuring.

## Compare one success with one failure

With the success settings above, request `/api` once and inspect:

```bash
curl -s http://localhost:8080/metrics
```

After a fresh app has processed exactly one successful request, the relevant values are:

| Measurement | Expected value |
| --- | --- |
| `lab_http_requests_total{status="200"}` | 1 |
| `lab_http_requests_total{status="500"}` | 0 |
| `lab_http_request_duration_seconds_count` | 1 |
| `lab_http_request_duration_seconds_sum` | About 0.1 seconds |

Now recreate just the app with guaranteed failures:

```bash
LAB_DEBUG=true LAB_DELAY=100ms LAB_ERROR_PERCENT=100 docker compose up -d app
curl -i http://localhost:8080/api
docker compose logs --tail=20 app
curl -s http://localhost:8080/metrics
```

With local Go, stop and restart it as `go run . -debug -delay=100ms -error-percent=100`.

The response is now HTTP 500. The log shows `will_fail=true`, then `status=500`. Since recreating the app resets its metrics, one request now leaves the success counter at 0, the failure counter at 1, and the histogram count at 1.

The chosen 100 ms sleep usually takes slightly more than 0.1 seconds once runtime overhead is included. That observation therefore usually falls above the `le="0.1"` bucket and increments the `0.25`, `0.5`, `1`, `2`, and `+Inf` buckets. All buckets whose boundary is at least the measured duration include the observation. The `_sum` and `_count` also update once.

Refresh `/metrics` repeatedly. Its values stay unchanged unless another `/api` request finishes. Debug logs show the scrapes, but those scrapes are not API requests.

## How Prometheus uses these measurements

Every five seconds, Prometheus requests `/metrics`. Its `job` and `instance` labels are added during scraping; they do not appear on the raw app counters as application labels.

For a short request, you can see its completion log immediately, while the Prometheus UI may not show its counter increase until the next scrape. Many requests can finish between scrapes. Metrics aggregate their outcomes; the debug logs show individual requests.

`rate(counter[1m])` uses samples from the last minute to calculate requests per second. Dividing the 500 rate by the total rate produces the error fraction. The histogram sum rate divided by its count rate gives average latency; `histogram_quantile` estimates percentiles from the bucket rates. The [lab guide](lab.md#step-4--query-and-investigate-15-minutes) contains the full queries.

## Read the tests as worked examples

Run `go test -v ./...` with Go installed. See [main_test.go](../main_test.go):

- `TestAPIRecordsSuccessAndFailure` supplies known success/failure outcomes and checks both metrics. It also checks that scrapes and unknown routes do not change the API totals.
- `TestConcurrentRequests` sends 100 requests through the handler concurrently and checks that the histogram records all of them. Run with `-race` to detect unsafe shared-memory access.
- `TestDebugRequestLifecycle` captures structured logs and checks the event order, shared request ID, chosen outcome, and metric-update fields for both response paths.
- `TestDebugDisabledByDefault` checks that normal requests and scrapes do not emit debug logs at the default level.

`httptest.NewRequest` creates an in-memory HTTP request. `httptest.NewRecorder` captures the response. These tests call the real router and instrumentation without binding port 8080. They replace the simulation with a function returning a zero delay, so they are fast and repeatable.

## Return to the original random workload

```bash
LAB_DEBUG=false LAB_DELAY=-1ms LAB_ERROR_PERCENT=5 docker compose up -d app
bash scripts/traffic.sh 1000 20
```

With local Go, restart using `go run .`. Debug is off, the delay is random again, and approximately 5% of requests fail. Keep this workload running when practicing the PromQL queries.
