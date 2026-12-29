# Aggregation correctness, Beam, and Dataflow

Use this as the 30-minute theory block and the architecture portion of the 60-minute Beam/Dataflow deep dive. The runnable exercises are in the [Day 3 guide](../README.md) and [Beam guide](../beam/README.md).

## Where aggregation fits

```mermaid
flowchart LR
    SDK["Application / OpenTelemetry"] --> Collector["Collector"]
    Collector --> Adapter["Appropriate exporter or adapter"]
    Adapter --> Queue["Pub/Sub or another ingestion queue"]
    Queue --> Normalize["Validate and normalize"]
    Normalize --> State["Source-specific temporality / reset state"]
    State --> Combine["Keyed aggregation in compatible windows"]
    Combine --> Backend["Metrics backend"]
    Backend --> View["Queries, dashboards, alerts"]
```

This is a representative architecture, not a pipeline configured by this repository. The lab does not connect its Day 2 Collector to Pub/Sub. A Collector needs an appropriate exporter or adapter, and downstream consumers need compatible telemetry encoding and semantics.

Correctness, scalability, and freshness must all hold. An ingestion queue can decouple producers from processors, but queueing delay still makes a dashboard stale.

## Spatial versus temporal aggregation

**Spatial aggregation** combines compatible sources across selected dimensions, such as pods within a service/region/status group. **Temporal aggregation** combines compatible contributions across time intervals. The root lab performs spatial aggregation in one assumed shared window.

For real inputs, compatibility includes metric identity, units, metric type, temporality, environment, selected resource/point attributes, time intervals, and histogram schema where applicable. Two records sharing only a service name are not necessarily compatible.

Keep two identities distinct:

| Identity | Example | Purpose |
| --- | --- | --- |
| Original stream | metric + resource/instance/pod + point attributes | Track per-source state, start times, counter resets, and temporality |
| Output aggregation key | metric + service + environment + region + status + window | Combine compatible source contributions while reducing dimensions |

If the same source reports cumulative snapshots 100, 180, and 300, the interval contributions are 100, 80, and 120 **only when the initial baseline/reset assumptions justify the first 100**. Their final total is 300; summing snapshots gives 580. Real conversion needs stream identity, timestamps/start time, ordering, reset handling, and policies for missing data. Dropping pod/instance before conversion can mix unrelated source state.

## Choose operators by metric type

| Input | Useful operation | Requirement |
| --- | --- | --- |
| Delta request/error counts | Sum | Distinct compatible contributions; duplicate delivery must be handled separately |
| CPU utilization | Mean, max, or weighted mean | Define whether cores/resources need weighting and what the percentage represents |
| Memory bytes | Sum across resources | Resources must be distinct and measured compatibly |
| Latency sum and count | Sum each, then divide | Never average source means without weighting |
| Explicit histogram | Merge matching bucket counts, sum, and count | Compatible boundaries, units, time intervals, and temporality |
| Percentile | Recalculate from merged distributions | Source percentile values alone are insufficient |
| Error percentage | Total errors / total requests | Preserve the needed outcome information |

900 requests at 100 ms average and 100 requests at 500 ms average give `(900×100 + 100×500)/1000 = 140 ms`, not 300 ms. The standalone module's tests check this example.

## Histograms: two kinds of accumulation

The theory example below is separate from the runnable 210-request dataset:

| Noncumulative latency bucket (ms) | Pod A | Pod B | Merged |
| --- | --- | --- | --- |
| Up to 100 | 50 | 30 | 80 |
| Over 100 to 200 | 30 | 40 | 70 |
| Over 200 to 500 | 15 | 20 | 35 |
| Over 500 to 1000 | 4 | 8 | 12 |
| Over 1000 | 1 | 2 | 3 |
| Total | 100 | 100 | 200 |

The corresponding cumulative bucket counts are `[80, 150, 185, 197, 200]`. With 197 of 200 requests at or below 1000 ms, the p99 target of 198 falls in the unbounded final bucket. These buckets cannot provide a finite interpolated p99.

OTel explicit histograms use noncumulative counts **across bucket boundaries**, while Prometheus classic histograms expose cumulative `le` buckets. Separately, a histogram can have delta or cumulative **temporality across exports**. A prefix sum across buckets changes representation only; it does not handle temporality across time.

## Cardinality reduction and its cost

With every combination present, `50 services × 3 regions × 2 environments × 20 pods × 5 statuses × 10 metric families = 300,000` combinations before histogram expansion. Removing pod from this aggregate leaves 15,000: a 20× reduction, or 95%.

Actual series counts depend on observed combinations and metric types; histogram buckets/sum/count add series. Removing pod also removes pod-specific diagnosis from that aggregate. A platform can retain detailed short-lived series alongside longer-lived aggregates when those debugging and retention needs justify it.

## Beam and Dataflow

Beam describes processing logic. Dataflow is a managed Google Cloud execution service that can execute compatible Beam pipelines. The [local Beam lab](../beam/README.md) uses the Direct Runner and a bounded in-memory dataset, so it does not demonstrate distributed throughput, streaming recovery, or autoscaling.

| Beam concept | Meaning in the local pipeline |
| --- | --- |
| Pipeline | The full processing graph |
| PCollection | Logical collection produced by `CreateList` or another transform |
| PTransform | An operation producing a new logical collection |
| ParDo / DoFn | Per-element function, such as creating a key/value pair |
| GroupByKey | Group values by key and window for downstream processing |
| CombinePerKey | Express a mergeable per-key/window aggregate |
| Window | Defines which time grouping elements belong to; the bounded example uses the global window |
| Runner | Executes the graph; this lab registers only Direct |

For a mergeable aggregate, `CombinePerKey` allows a runner to combine partial results before moving them across the network. `GroupByKey` exposes individual grouped values when the computation needs them. Exact fusion, shuffle placement, and optimizations depend on the runner; the graph is not a promise of one machine or stage per transform.

| Execution concept | Why it matters |
| --- | --- |
| Worker | Executes assigned processing work |
| Stage | Execution work grouped by the runner |
| Fusion | Can run compatible operations together to avoid intermediate movement |
| Shuffle | Redistributes data for keyed processing |
| Streaming Engine | Can move portions of streaming processing/state management out of worker VMs |
| Autoscaling | Adjusts resources within workload constraints; it cannot create unlimited key parallelism |
| Recovery / checkpoints | Recover pipeline progress/state under the selected runner's semantics |

A dominant aggregation key can constrain progress despite more workers. Partial aggregation and carefully designed keying can help, but changing the key or adding a second aggregation level must preserve the metric semantics. A runner's processing guarantees do not remove the need to reason about upstream duplicate events and output sink behavior.

The local example rejects `--runner=dataflow`. A real deployment requires a Dataflow-compatible program and SDK setup, runner registration, enabled services, project/region, staging/temp resources, appropriate access, and an explicit deployment decision. This lab configures none of those resources.

## Capacity and outage recovery

Use the supplied illustrative assumptions: 100,000 points/s, 200 bytes/point, 10× reduction in output point rate, 10,000 points/s capacity per worker, 70% target steady-state utilization, and a ten-minute complete processing outage.

| Quantity | Calculation | Result |
| --- | --- | --- |
| Raw points/day | `100000 × 86400` | 8.64 billion |
| Raw bytes/day | `8.64e9 × 200` | 1.728 TB (decimal) |
| Output points/s | `100000 / 10` | 10,000 |
| Worker count at target utilization | `ceil(100000 / (10000 × 0.70))` | 15 |
| Backlog after ten-minute outage | `100000 × 600` | 60 million points |
| Raw backlog bytes | `60e6 × 200` | 12 GB (decimal) |
| Net drain at 150,000 points/s capacity | `150000 - 100000` | 50,000 points/s |
| Recovery time after processing resumes | `60e6 / 50000` | 1200 s = 20 minutes |

At 100,000 points/s processing capacity, the backlog does not shrink while arrivals continue at that same rate. Below the arrival rate it grows. The recovery calculation assumes constant arrivals, sufficient capacity throughout recovery, and no additional bottlenecks.

This is an arithmetic sizing exercise, not a Dataflow performance benchmark or a pricing estimate. Real bytes/point, worker capacity, skew, batching, state, shuffle, and downstream limits require measurement. A 10× output reduction is an assumption here, not an automatic consequence of removing one label.

## References

- [OpenTelemetry metrics data model](https://opentelemetry.io/docs/specs/otel/metrics/data-model/)
- [Prometheus histogram and summary guidance](https://prometheus.io/docs/practices/histograms/)
- [Beam programming guide](https://beam.apache.org/documentation/programming-guide/)
- [Beam execution model](https://beam.apache.org/documentation/runtime/model/)
- [Beam Go quickstart](https://beam.apache.org/get-started/quickstart/go/)
- [Dataflow programming model](https://docs.cloud.google.com/dataflow/docs/concepts/beam-programming-model)
- [Dataflow parallelism](https://docs.cloud.google.com/dataflow/docs/concepts/parallelism)
- [Dataflow horizontal autoscaling](https://docs.cloud.google.com/dataflow/docs/horizontal-autoscaling)
- [Dataflow Streaming Engine](https://docs.cloud.google.com/dataflow/docs/streaming-engine)
