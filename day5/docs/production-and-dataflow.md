# Production observability, streaming aggregation, and Dataflow

The lesson's incident, traffic, cost, and architecture examples are synthetic. This guide connects them to the local [Go simulator](../README.md) and [bounded Beam graph](../beam/README.md). Selected public Dataflow and Beam pages were consulted while writing this guide. The links provide further reading, not a claim that every reference, API, or runner behavior was independently verified. No cloud integration or production measurements were obtained.

## Internal parallelism and external cardinality

Removing pod labels from 10,000 pod-specific request series can reduce storage cardinality while concentrating aggregation by service. Use a richer internal processing key such as `(metric identity, service, window, shard)` and merge to the desired external series identity afterward. Internal shard count and stored series count serve different purposes. Hash by event identity or a suitable source identity; hashing only the already-hot service will leave all its events on one shard.

Two-stage counts are mergeable: sum nonoverlapping partial contributions, then merge by the original key/window. It still leaves a final-stage key per output; the final stage must have enough capacity, and intermediate compaction must reduce its work. More shards add state, shuffle, small bundles, and final-stage overhead. This program's maps do not run in parallel.

Starting estimate: `ceil(peak hot-key rate / target rate per shard)`. The lesson's 90,000/sec divided by 7,500/sec gives **12 shards**. At the architecture challenge's 300,000/sec peak and 90% skew, the hot key is **270,000/sec**, giving **36 shards** at the same assumed per-shard target. Twelve shards only sizes that target for the normal workload. Neither value is a measured recommendation.

For the lesson's simple sizing example, 10 shards, 16 slots, and 10,000/sec/slot give at most 100,000/sec ideal capacity; a 90,000/sec workload therefore processes at 90,000/sec with no backlog. The average is 9,000/sec/shard. A rough capacity bound is `min(shards, slots) * slot capacity`, then throughput is capped by input and every other pipeline stage. It assumes balanced load, usable slots, no serial work, no final-stage/sink limit, and negligible overhead. Real sizing needs per-key distribution and stage load tests.

## Three duplicate boundaries

| Boundary | Example | Required reasoning |
| --- | --- | --- |
| Message delivery | Broker redelivers after an acknowledgment failure | Inspect the source connector and runner's delivery/dedup contract |
| Logical event | Producer publishes the same delta under a fresh transport message ID | Preserve an application identity across retries; define source/metric/interval/sequence scope |
| Destination | Write succeeds, response is lost, caller retries | Use idempotent output identity and an ordered revision/update protocol supported by the destination |

Dataflow processing guarantees do not automatically extend to arbitrary external side effects, and exactly-once processing does not ensure completeness when late records are discarded. See [Dataflow exactly-once semantics](https://docs.cloud.google.com/dataflow/docs/concepts/exactly-once). A logical measurement retried as a distinct source record still needs an application identity policy. Define guarantees at each boundary rather than calling the entire architecture exactly-once.

This lab sums **delta** counts. Summing cumulative counter samples from the same source would double-count history even with perfectly unique IDs. A production design must handle temporality, resets, resource dimensions, units, and aggregation compatibility before reducing cardinality.

## Corrections, revisions, and pane semantics

The lesson's 100 + 200 + 300 on-time contributions yield 600. A late eligible 50 yields an accumulating correction of 650. The main simulator uses a separate 100,000-event fixture, yielding checkout 90,000 then 90,025; the Beam fixture checks the 650 arithmetic without proving late arrival.

Revisions identify replacement versions per output key. The destination must distinguish a replay of the same version from an older version arriving after a newer one. The lab additionally rejects conflicting values at one revision. Persist the revision sequence and enforce the compare/update atomically in production. A restart or concurrent writer must not invent competing version orders.

Intermediate accumulating panes are replacements, not independent deltas. For A: 100 then 150 and B: 200 then 250, adding history gives **700**, while current totals give **400**. Revision-aware replacement state can model the latter, but needs stable shard/window identity, per-shard version ordering, retention, and recovery. The Beam lab safely sums final bounded partials only. Beam's [programming guide](https://beam.apache.org/documentation/programming-guide/) describes windowing, triggers, accumulation, and state/timers; production behavior also depends on runner capabilities.

Allowed lateness expresses correction eligibility relative to event-time progress. Data outside that horizon can be dropped with diagnostics, retained raw for offline reconciliation, or routed through a separately designed historical correction pipeline. It does not guarantee every delayed event will be corrected. The simulator intentionally retains maps even after eligibility expires; a real system must bound state and coordinate cleanup with replay horizons.

Dedup retention is a separate design choice from allowed lateness. At 100,000 unique events/sec for five minutes, retain **30 million identities**. At an assumed 64 bytes/identity, logical state is **1.92 GB decimal** (about 1.79 GiB), excluding map/index/serialization/replication/checkpoint overhead. The simulator stores whole payloads to detect identity conflicts and is not a measurement of 64-byte entries. Expiring IDs too early permits accepted replays to inflate totals; retaining them forever grows without bound. Route stable IDs consistently before shard-local deduplication, or dedup at an earlier identity boundary. Resharding must preserve that protection.

## Backlog and recovery capacity

Run `go run . -experiment=planning` from `day5/` with offline settings from the guide. All rates below are **equivalent input points/sec**, not raw aggregated sink record rates.

| Calculation | Result |
| --- | --- |
| `(100000 - 60000) * (15 * 60)` | 36,000,000 backlogged points |
| `36000000 / (150000 - 100000)` | 720 seconds, or 12 minutes to recover |
| `100000 + 36000000 / 600` | 160,000/sec total to recover within ten minutes |
| Recovery capacity equals continuing input | Backlog stays constant |
| Recovery capacity below continuing input | Backlog continues growing |

Assumptions: constant input, immediate capacity changes, no data loss, no other bottleneck, and enough buffer retention. Restoring capacity to 100,000/sec stops growth but cannot clear that backlog. Production recovery also needs spare capacity in the source, shuffle/state, and sink paths.

Backpressure propagates from a constrained downstream queue and can make upstream stages look unhealthy. Google's [bottleneck detector overview](https://docs.cloud.google.com/dataflow/docs/concepts/about-bottleneck-detector) explains this propagation. Check the original constrained stage before scaling unrelated workers. The [bottleneck investigation guide](https://docs.cloud.google.com/dataflow/docs/guides/detect-resolve-bottlenecks) requires a running streaming job using Streaming Engine; the detector is not available to this bounded local lab.

## Investigate the synthetic incident

Input stays constant, average worker CPU is 35%, maximum worker CPU is 99%, and backlog reaches 36 million. This suggests uneven work, but does not prove a hot key. It could also involve stalled state, serial work, retries, or an external dependency.

1. Confirm impact: inspect data age, missing dashboard intervals, backlog volume and growth, output error rates, and watermark progress.
2. Locate the stage: compare execution-graph stages, busy workers, processing rates, state commit latency, and stuck-operation/error logs.
3. Measure skew: inspect key-frequency distribution, usable parallelism, and hot-key diagnostics. Low average CPU can conceal one saturated task.
4. Inspect dependencies: check destination throttling, quotas, request latency, failed batches/retries, source constraints, and poison messages.
5. Mitigate the observed constraint: rekey/fan out hot work, scale CPU-bound parallel work, batch or isolate sink delivery, compact before shuffle, or repair invalid input handling.
6. Verify recovery: require backlog to drain at the calculated spare-capacity rate, watermarks to progress, freshness to recover, and aggregate/revision correctness to hold during retries.

The [slow-streaming troubleshooting guide](https://docs.cloud.google.com/dataflow/docs/guides/troubleshoot-slow-streaming-jobs) covers freshness, backlog, parallelism, logs, and hot keys. Google's [autoscaling tuning guide](https://docs.cloud.google.com/dataflow/docs/guides/tune-horizontal-autoscaling) describes controls for balancing workload, latency, and cost. More workers help only when the constrained work has usable parallelism; a serial hot key or throttled destination can remain limiting.

## Cost per unit of telemetry

The lesson omits visible worker-rate and other-cost inputs from its pasted calculator. This lab makes them explicit as **hypothetical** assumptions: 20 average workers at an effective $0.40/worker-hour plus $100/day other infrastructure. They reproduce the lesson's totals; they are not current Google Cloud prices.

| Model | Calculation/result |
| --- | --- |
| Input at 100,000/sec | 8.64 billion points/day |
| 100:1 input/output ratio | 86.4 million output points/day |
| Daily infrastructure | `20 * $0.40 * 24 + $100 = $292` |
| Thirty-day infrastructure | `$292 * 30 = $8,760` |
| Cost per billion inputs | `$292 / 8.64 = $33.80` rounded |

Changing the aggregation ratio changes output volume, not the fixed assumed bill. It changes modeled cost only when worker, ingestion, storage, or other cost assumptions are also adjusted. A real bill includes the applicable compute, Streaming Engine, state/shuffle, messaging, destination, and retention components; consult [actual Dataflow billing components](https://cloud.google.com/dataflow/pricing), then the chosen region/services and measured usage.

Evaluate compaction, label reduction, internal sharding, destination batching, allowed lateness, trigger frequency, and filtering against freshness, completeness, and reliability SLOs. Lower write frequency may save ingestion costs while making dashboards stale. Record cost per billion **incoming** points with those SLOs and the measurement period, so volume changes do not obscure efficiency.

## Staff Engineer architecture challenge

Targets: normal 100,000/sec, peak 300,000/sec, up to 90% one service, 60-second windows, 15-second dashboard freshness, corrections for two minutes after window end, multiple vendors, and ten-minute recovery from the specified 15-minute degradation.

```mermaid
flowchart LR
    Producers["Producers: stable logical IDs + delta semantics"] --> Input["Durable input log / messaging"]
    Input --> Validate["Validate + isolate malformed records"]
    Validate --> Identity["Identity protection + deterministic routing"]
    Identity --> Partial["Windowed sharded partial aggregation"]
    Partial --> Final["Pane-safe final aggregation + durable revisions"]
    Final --> Output["Durable correction/output log"]
    Output --> SubA["Independent vendor A subscription"]
    Output --> SubB["Independent vendor B subscription"]
    SubA --> VendorA["Vendor A delivery adapter"]
    SubB --> VendorB["Vendor B delivery adapter"]
    Input --> Raw["Optional raw retention / reconciliation"]
```

This is a design discussion, not deployed infrastructure. Independent output subscriptions can isolate destination retries, provided buffering, retention, quotas, and monitoring cover each outage. They do not provide infinite isolation if buffers fill. Specify whether a destination supports historical upsert/revision comparison; an append-only metrics API may need an adapter or separate correction representation and may be unable to replace history directly.

Fifteen-second freshness cannot rely solely on final output from a 60-second window. Design preliminary results, such as processing-time early panes, and include source/queue/compute/delivery latency in the 15-second budget. Early accumulation requires the pane-safe protocol above. Final completeness remains watermark/lateness dependent.

For the stated incident, sustained 160,000 equivalent input points/sec is the minimum recovery target under normal input. This is distinct from sustaining the 300,000/sec peak. If the same 36-million backlog must drain while input is at peak, capacity must be at least 360,000/sec. If input were 300,000/sec throughout the 15-minute incident at 60,000/sec processing, the backlog would instead be 216 million, requiring 660,000/sec to clear within ten minutes. State the workload behind every capacity claim and include final-stage/destination limits.

Acceptance criteria should include crash/replay, conflicting revisions, dedup expiry, late-data correction, resharding, one-vendor outage, peak skew, poison-message isolation, stalled watermarks, and backlog recovery. These tests are proposed production work; the local simulator does not establish these distributed properties.

## Questions for an approved internal environment

Use the following only inside your approved internal environment. Keep internal source, configurations, measurements, and proprietary responses there; this lab uses public/synthetic material.

| Area | Question |
| --- | --- |
| Hot keys | How does the implementation detect and mitigate skew? |
| Sharding | Are counts fixed/adaptive, and how are topology changes tested? |
| Cardinality | How is storage cardinality balanced against processing parallelism? |
| Deduplication | What precisely identifies a logical telemetry event? |
| Delivery | Which source/runner/sink boundaries provide which guarantees? |
| Late data | How are historical corrections represented and ordered? |
| State | What bounds aggregation and identity retention? |
| Backpressure | How is destination throttling isolated from ingestion? |
| Autoscaling | Which measurements show when added workers help? |
| Cost | How is cost per unit of incoming telemetry measured? |
| Reliability | Which runbooks address stalled watermarks and backlog? |
| Vendor neutrality | How long can one vendor remain down without affecting others? |
| Testing | How are retry, crash/recovery, and update correctness validated? |
