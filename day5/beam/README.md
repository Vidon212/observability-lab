# Two-stage sharded Beam aggregation — bounded local exercise

This separate Go module pins Apache Beam **v2.79.0** and uses the existing local Direct Runner. With existing Go and cached modules, from `day5/beam/`:

```bash
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local
export GOCACHE="${TMPDIR:-/tmp}/o11y-day5-go-cache"
go run . --runner=direct --shards=16
go run . --runner=direct --shards=1
go run . --runner=direct --shards=32
```

All three runs produce these aggregates in any order, mixed with runner diagnostics:

```text
checkout [0,60) count=650
payments [0,60) count=100
checkout [60,120) count=7
```

The six generated records include checkout contributions of 100, 200, 300, and 50 in the first minute, payments 100 in that minute, and checkout 7 exactly at the next minute boundary. The timestamp-30 contribution is out of arrival order. It is **not proven late**: this bounded source does not demonstrate a watermark passing the first window end before arrival.

## Follow the executable graph

```mermaid
flowchart LR
    Input["Bounded synthetic events"] --> Timestamp["Assign event timestamps"]
    Timestamp --> Window["60-second fixed windows"]
    Window --> Shard["Key by service + hash ID modulo N"]
    Shard --> Partial["CombinePerKey: partial counts"]
    Partial --> Rekey["Remove internal shard"]
    Rekey --> Final["CombinePerKey: final service total"]
    Final --> Print["ParDo0: print service, window, total"]
```

[main.go](main.go) registers the custom metric/key/DoFn types and functions, assigns validated timestamps, applies minute windows, and implements both combine stages. The window remains part of grouping identity through both combines; it is not encoded into a string key. Addition rejects negative inputs and overflow, including when separate shard partials overflow at the final stage. The logging sink uses `ParDo0` because it has no output collection.

The input fixture contains unique logical events. **This Beam graph does not deduplicate.** Stable hashing places duplicate IDs in the same shard but does not remove their contributions. Source semantics or an independently designed stateful identity layer must handle duplicates before aggregation. The standalone [Go engine](../engine.go) tests that separate concern. ID uniqueness here is scoped to a synthetic metric family; a production identity must define source/metric/interval/sequence boundaries.

## Why this pane merge is safe only in its tested scope

Bounded input and default final panes yield one final count per shard/window in the exercised runner. Summing those independent partials is valid. Streaming accumulating early/late panes would repeatedly include earlier contributions. Merely attaching triggers to this graph would make that summation unsafe.

From `day5/`, `go run . -experiment=panes` reproduces the lesson: shard A emits 100 then 150, B emits 200 then 250. Adding history gives 700; replacing each shard's prior value and summing the latest gives 400. The example also retries stale and duplicate revisions. A distributed implementation would need durable per-shard replacement state, consistent shard topology, an ordered revision source, and correct expiration/recovery behavior. Alternatively, design intermediate outputs as uniquely identified independent deltas with the appropriate replay handling. The lab implements neither streaming alternative in Beam.

## What is verified

```bash
go test -race -cover ./...
```

[main_test.go](main_test.go) executes real Direct Runner graphs, checking the complete output set across 1/16/32 shards, 90% service skew, exact 60-second boundaries, duplicate inflation, invalid identity/count/timestamp handling, zero shard rejection, and aggregate overflow. Formatted window identities are preserved before rewindowing globally for `passert.Equals`; otherwise assertion windows would not match the actual results. [The shared verification script](../scripts/verify.sh) also builds and executes this binary for all three shard counts and checks that `--runner=dataflow` fails before pipeline execution.

The Direct Runner is deprecated in the pinned SDK. It is used to preserve the existing cached lab workflow; its successful local execution provides no distributed throughput evidence or production runner conformance. No streaming source, stateful deduplication, early/late trigger, checkpoint, sink connector, or Dataflow job is run here. No external runner is enabled.

API references: [pinned Beam SDK source](https://github.com/apache/beam/tree/v2.79.0/sdks/go/pkg/beam), [combine implementation](https://github.com/apache/beam/blob/v2.79.0/sdks/go/pkg/beam/combine.go), and [Direct Runner deprecation](https://github.com/apache/beam/blob/v2.79.0/sdks/go/pkg/beam/runners/direct/direct.go). These APIs were also inspected in the existing local module cache.
