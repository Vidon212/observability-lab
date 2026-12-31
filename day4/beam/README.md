# Beam event-time windows — bounded local exercise

This module pins Apache Beam Go **v2.79.0**. Its local Direct Runner graph assigns timestamps, windows six synthetic payloads, and combines counts by **service and window**. The input is bounded; it is not a Pub/Sub streaming test.

With existing Go and cached modules, from `day4/beam/`:

```bash
GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go run . --runner=direct
GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go run . --runner=direct --input=events.jsonl
GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go run . --runner=direct --window=sliding
```

The default fixed-window results, in no guaranteed order:

```text
checkout [0,10) count=325
checkout [10,20) count=50
payments [0,10) count=300
payments [10,20) count=100
```

Sliding windows are ten seconds wide and advance every five seconds. A timestamp-7 event contributes to `[0,10)` and `[5,15)`, illustrating why overlapping windows add work and state. Session windows are discussed in the theory, not implemented in this executable.

## Follow the code

```mermaid
flowchart LR
    Source["Bounded payload list / local JSONL"] --> Decode["Decode and validate"]
    Decode --> Time["Assign event timestamps"]
    Time --> Windows["Fixed or sliding windows"]
    Windows --> Keys["Service key"]
    Keys --> Combine["CombinePerKey"]
    Combine --> Print["ParDo0 logging sink"]
```

Read [main.go](main.go):

1. `decodeMetric` accepts one JSON object per payload. It rejects malformed data, missing/unknown fields, negative counts, and unrepresentable timestamps. Zero seconds and zero counts are valid; pointer fields distinguish zero from missing.
2. `assignTimestamp` returns `beam.EventTime`, the metric, and an error. Timestamp seconds become Beam milliseconds; out-of-range values fail instead of silently clamping.
3. `aggregate` applies fixed 10-second windows by default. The service is the data key; the window is also part of the grouping semantics.
4. `add` combines counts and rejects signed integer overflow.
5. `formatResult` includes interval boundaries, so identical service keys in different windows remain distinguishable.
6. `printResult` is a side-effect-only function, so the corrected logging transform is `beam.ParDo0`, not the lesson's `ParDo`.

The Direct Runner is retained to match the lesson and the existing cached SDK. That runner is deprecated in this SDK. These tests establish the bounded behaviors actually exercised here, not general streaming conformance or production suitability. No other runner or software is installed for this lab. `--runner=dataflow` is rejected before pipeline execution.

## What the tests establish

```bash
GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go test -race -cover ./...
```

[main_test.go](main_test.go) executes the real graph and checks all four lesson aggregates, exact fixed-window boundaries, duplicate contribution inflation, sliding membership, decoding failures, and count overflow. Results are formatted with their windows **before** being rewindowed globally for `passert.Equals`. This lets the assertion compare the complete set of window/service/count outputs without mismatching expected global-window values against actual fixed-window values.

`TestTriggerPolicyGraphOnly` builds and inspects a separate one-minute accumulating policy with 120 seconds allowed lateness, early processing-time firing, and count-based late firing. The APIs compile and the graph has the expected settings. The test deliberately does not run that policy: successful graph construction is not evidence that the Direct Runner executes those timer and lateness semantics.

A timestamp-5 record occurring after a timestamp-12 record in a `CreateList` is merely out of order. Calling it late requires evidence of watermark progression. The [standalone simulator](../README.md) explicitly provides that progression.

## Corrected Pub/Sub API — documentation only

The cached v2.79.0 source defines `Read(s beam.Scope, project string, opts ReadOptions)`. The lesson's four-argument call with a pointer does not match that version. The corrected shape is:

```go
// Reference only: not connected, compiled as a connector, or run by this lab.
input := pubsubio.Read(s, projectID, pubsubio.ReadOptions{
    Subscription: subscriptionID,
    TimestampAttribute: "event_time",
})
```

The package is `github.com/apache/beam/sdks/v2/go/pkg/beam/io/pubsubio`. Set exactly one of `Topic` and `Subscription`. Without `WithAttributes`, the output payload type is `[]byte`, matching `decodeMetric`. This SDK's Pub/Sub package documents Dataflow-only execution; changing the bounded source would not make it runnable through this Direct Runner lab.

A real integration also needs timestamp-attribute format/source-watermark handling, validation/dead-letter policy, delivery semantics, credentials, subscription resources, and a compatible runner. Assigning old payload timestamps downstream does not by itself make the source watermark correct. Those cloud operations are outside this local exercise.

References: [Beam Go SDK v2.79.0](https://github.com/apache/beam/tree/v2.79.0/sdks/go/pkg/beam), [pinned Pub/Sub API source](https://github.com/apache/beam/blob/v2.79.0/sdks/go/pkg/beam/io/pubsubio/pubsubio.go), [Beam programming guide](https://beam.apache.org/documentation/programming-guide/).
