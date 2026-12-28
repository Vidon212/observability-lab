# Day 2 code walkthrough

Read [main.go](../main.go) in this order: `main`, `run`, then `generate`.

`main` parses the simulation flags and rejects invalid settings. Its signal context is canceled by Ctrl+C or Docker's SIGTERM, allowing work to stop promptly.

`run` creates a resource that identifies `checkout-lab`. The OTLP metric exporter reads its destination from the standard environment variables. The periodic reader collects SDK aggregations every five seconds and passes them to the exporter. A separate tracer provider batches ended spans for its OTLP exporter. Both providers share the resource.

Providers are passed directly to the generator, so this application does not need global provider registration. For applications that use globally instrumented libraries, configure the appropriate global providers too.

`generate` creates the counter and histogram once, before the loop. Each iteration starts a span and simulates work with an interruptible timer. A completed operation records its status on the span and on both metric instruments. Histogram seconds are measured with `time.Since(start).Seconds()`. Successes and failures both count; canceled work is not counted as completed.

The counter aggregates increments by status. The histogram aggregates observations into the configured duration buckets by status. With cumulative temporality, repeated exports carry totals since that SDK stream started. `main_test.go` uses an SDK manual reader and span recorder to verify counts, bucket boundaries, attributes, temporality, and error span status without a network service.

After the workload finishes, the deferred shutdowns flush pending spans and metrics. They use fresh, bounded contexts so an already canceled workload context does not prevent flushing. Each shutdown has a ten-second limit. Export failures are logged, and the Collector outage exercise demonstrates that a finished app alone does not establish successful delivery.

Follow one observation through the files:

1. `generate` records `lab.request.duration` with seconds and status.
2. The SDK aggregates it locally; the periodic reader exports an OTLP histogram.
3. `collector.yaml` receives it over gRPC, applies memory protection, and batches it.
4. The debug exporter logs the OTLP data; the Prometheus exporter serves translated series on 8889.
5. `prometheus.yml` scrapes `collector:8889`. Prometheus stores samples, and PromQL computes rate or estimated quantiles.

To make the code easy to inspect, run `go run . -requests=10 -delay=100ms -pause=100ms -error-percent=100` while the Collector is running. Expect ten failed-operation spans, ten counter increments, and ten duration observations. Run a fresh Collector first if you want to compare against an empty exporter state.
