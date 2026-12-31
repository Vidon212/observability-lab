# Streaming, Pub/Sub, and Dataflow

Use this for the lesson's theory and architecture blocks. The runnable exercises use synthetic local data; this diagram describes a possible production design rather than deployed infrastructure.

```mermaid
flowchart LR
    Telemetry["OpenTelemetry producers / Collector"] --> Adapter["Compatible exporter or adapter"]
    Adapter --> Topic["Pub/Sub topic and subscription"]
    Topic --> Decode["Decode, validate, source event time"]
    Decode --> Windows["Key and window"]
    Windows --> Panes["Triggers emit panes"]
    Panes --> Sink["Revision-aware or deduplicated sink"]
    Sink --> Queries["Time series and dashboards"]
```

## Pub/Sub boundaries

A publisher sends to a topic. Each subscription provides an independent delivery stream; subscribers sharing a subscription generally distribute its processing workload. Acknowledgments and their deadlines determine which messages remain outstanding. A growing backlog indicates that delivery/processing/acknowledgment is falling behind.

Default delivery is at least once. Exactly-once delivery has supported configuration and regional/pull-subscription constraints; it is not a blanket guarantee for arbitrary subscription types. Successful message delivery/acknowledgment is a different boundary from publication, processing state, and destination writes. Design the complete path before claiming exactly-once effects. See [Pub/Sub delivery guarantees](https://docs.cloud.google.com/pubsub/docs/exactly-once-delivery).

The local examples do not use a topic, subscription, emulator, acknowledgment loop, credentials, or network subscriber. Their payload decoder models a validation boundary, not the messaging protocol itself. The [Beam guide](../beam/README.md#corrected-pubsub-api--documentation-only) records the corrected pinned connector API and its runner restriction.

## Event time, windows, and watermarks

An event generated at 10:00:05 but processed at 10:00:25 has event time 10:00:05 and processing time 10:00:25. Using arrival time instead can distort historical request counts and incident timelines.

| Window type | Grouping | Example |
| --- | --- | --- |
| Fixed / tumbling | Nonoverlapping intervals | Requests in each minute |
| Sliding | Overlapping intervals | Rolling five-minute view updated every minute |
| Session | Activity separated by an inactivity gap | User activity sessions |
| Global | Entire collection with appropriate firing policy | A bounded collection or explicitly triggered continuous aggregate |

A five-minute sliding window advancing every minute can include one event in five windows. The local Beam exercise uses a smaller 10-second width/5-second period and tests two memberships for one event. Session/global streaming behavior is conceptual here, not a separate runnable scenario.

A watermark estimates progress through **event time**; it is not simply the greatest timestamp observed and does not prove every older event arrived. Source and runner progress estimation matter. Assigning old event timestamps downstream does not automatically revise a source watermark or guarantee correctness for delayed measurements.

`CombinePerKey` groups by both key and window. Checkout in `[0,10)`, checkout in `[10,20)`, and payments in `[0,10)` are three separate logical aggregates. `CreateList` contains all its finite elements; out-of-order timestamps alone do not prove true lateness. The manual simulator is what demonstrates watermark-relative acceptance and expiration.

## Triggers, panes, and retention

Windowing determines membership. A trigger determines emission. Each emitted result is a pane: an early preliminary result, an on-time result around watermark passage, or an eligible late correction.

| Contribution | Accumulating pane | Discarding pane |
| --- | --- | --- |
| Early: 250 | 250 | 250 |
| Additional on-time: 200 | 450 | 200 |
| Additional late: 50 | 500 | 50 |

The final count is 500. Accumulating panes need replacement/version semantics; discarding panes need additive handling with duplicate protection. A count can be wrong even when the input delivery layer behaves as configured.

Allowed lateness extends the correction/retention horizon. It is not an instruction to emit every result that many wall-clock seconds later, and it does not estimate watermark progress. In the simulator a window ending at 60 with lateness 120 accepts a late contribution at watermark 100 and drops it at watermark 180.

The cached Go SDK exposes `AllowedLateness`, `PanesAccumulate`, `PanesDiscard`, and trigger APIs. The illustrative policy in `policyExample` is graph-tested. Its successful construction is not evidence of processing-time firing support in the local Direct Runner; actual runner capabilities need separate validation. See [Beam windows and triggers](https://beam.apache.org/documentation/programming-guide/).

## State-sizing exercise

Use the lesson's assumptions: 100,000 input points/s, 100,000 active aggregation keys, fixed 60-second windows, 120 seconds lateness, and 256 bytes per accumulator.

| Estimate | Arithmetic | Result |
| --- | --- | --- |
| Points per window interval | `100000 × 60` | 6,000,000 |
| Retained windows/key | `1 + ceil(120 / 60)` | 3 |
| Logical accumulators | `100000 × 3` | 300,000 |
| Accumulator payload bytes | `300000 × 256` | 76,800,000 bytes = 76.8 MB decimal |

This idealized fixed-window estimate assumes every key is active in each retained interval and negligible watermark lag. It excludes object/index/timer overhead, buffering, checkpointing, pane-ID/sink state, and the effect of skew or overlapping windows. It is not a Dataflow memory or billing measurement. A stalled watermark can retain more intervals, even when configured allowed lateness stays constant.

## Freshness, incidents, and the architecture exercise

The lesson targets 15-second preliminary freshness, normally under 90 seconds final aggregation delay, and corrections for two minutes after the window end. A candidate policy is one-minute fixed windows, early results approximately every ten seconds for active windows, on-time firing from watermark progress, 120-second lateness, and revision-aware accumulating writes.

Those settings alone do not guarantee the freshness targets. Ingestion delay, watermark lag, source timestamp quality, trigger scheduling, state/shuffle work, and sink backpressure must fit within the budget. State and write volume grow as completeness and early-firing requirements increase. Increasing workers may not fix a hot key or a throttled sink.

| Signal | Investigation |
| --- | --- |
| Backlog and oldest unacknowledged age | Arrivals versus processing/ack progress |
| Watermark lag / data freshness | Delayed event-time progress and timestamp quality |
| System latency | Time spent inside the processing path |
| Worker CPU | Compute saturation versus idle/backpressured work |
| Key parallelism | A dominant key limiting useful parallelism |
| Destination write latency | Sink throttling and write/revision behavior |
| Late/expired event rate | Timestamp quality, delivery delay, retention policy |

During a real review, define how the sink identifies metric identity plus window boundaries, rejects older revisions, and recovers its version state after restarts. Define which dropped/expired inputs are counted, observable, or recoverable elsewhere. These local in-memory examples are not checkpointed or restart-safe protocols.

## Further reading

- [Pub/Sub overview](https://docs.cloud.google.com/pubsub/docs/overview)
- [Exactly-once delivery](https://docs.cloud.google.com/pubsub/docs/exactly-once-delivery)
- [Beam programming guide](https://beam.apache.org/documentation/programming-guide/)
- [Dataflow streaming pipelines](https://docs.cloud.google.com/dataflow/docs/concepts/streaming-pipelines)
- [Dataflow Streaming Engine](https://docs.cloud.google.com/dataflow/docs/streaming-engine)
- [Dataflow monitoring](https://docs.cloud.google.com/dataflow/docs/guides/using-monitoring-intf)
