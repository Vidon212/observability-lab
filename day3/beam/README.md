# Beam metrics aggregation — local Direct Runner

This second Day 3 module turns five synthetic delta count records into keyed totals using Apache Beam Go SDK **v2.79.0**. It is independent of the standalone histogram aggregator, which uses only the standard library.

From `day3/beam/`, with Go 1.26+:

```bash
go mod download
go run . --runner=direct
```

Or, from `day3/`, with Docker:

```bash
docker compose --profile beam run --build --rm beam
```

Expect these result lines, mixed with runner diagnostics and with no guaranteed order:

```text
checkout|success = 200
checkout|error = 10
payments|success = 300
payments|error = 20
```

## Follow the graph

```mermaid
flowchart LR
    Input["CreateList: 5 delta records"] --> Key["ParDo: toKV"]
    Key --> Combine["CombinePerKey: add"]
    Combine --> Log["ParDo0: printResult"]
```

Read [main.go](main.go) in this order:

1. `Metric` contains service, synthetic HTTP status, and delta count. These examples use only 200 and 500; `success` here labels the non-5xx branch of this simplified data model.
2. `init` registers the element type and functions so Beam can represent them in a pipeline graph. The Direct Runner registers itself through its blank import.
3. `main` parses `--runner`, initializes Beam, and creates the pipeline and root scope. This executable enables only the local Direct Runner.
4. `beam.CreateList` builds a bounded `PCollection` from five records. A PCollection is a logical dataset, not a shared mutable Go slice across workers.
5. `toKV` produces keys such as `checkout|success` and values such as `100`. Different services and outcome classes remain distinct.
6. `CombinePerKey` uses `add` to combine values within each key/window. The bounded example uses the default global window. A runner may use partial combination before shuffle.
7. `ParDo0` prints results and produces no output collection. A side-effect-only function uses `ParDo0`; ordinary `ParDo` expects one output.
8. `beam.Run` executes the graph locally. No Dataflow jobs or cloud resources are created.

The root aggregator's count/sum/histogram accumulator illustrates a richer mergeable state. This Beam example intentionally aggregates **counts only**, preserving the small pipeline from the supplied outline.

## Test the actual pipeline

```bash
go mod verify
go vet ./...
go test -race -cover ./...
```

[main_test.go](main_test.go) constructs the real graph, applies `passert.Equals` to all formatted key/value results, and runs it using the Direct Runner. It checks keys as well as totals, without relying on output ordering. A second pipeline demonstrates that duplicate contributions are summed again.

The printing sink is for inspection, not an exactly-once output protocol. Production runners can retry work, and correct sink/deduplication semantics require separate design.

## GroupByKey, CombinePerKey, and Dataflow

`GroupByKey` presents the values for a key/window to downstream processing. `CombinePerKey` describes a mergeable aggregate and allows partial combination to reduce intermediate data. Neither transform inherently repairs bad stream identities, mismatched windows, duplicated delta contributions, or cumulative snapshots.

Beam defines the processing graph; Dataflow is one possible execution service. The small Go Direct Runner lab is for local learning, not a throughput benchmark or a test of Dataflow worker autoscaling. See [the architecture deep dive](../docs/aggregation-and-dataflow.md#beam-and-dataflow).

Cloud deployment would require a compatible Dataflow-enabled program, runner registration, project/region, staging and temporary storage, enabled services, and appropriate access. Switching this executable to `--runner=dataflow` deliberately fails instead of attempting a deployment.

References: [Beam Go quickstart](https://beam.apache.org/get-started/quickstart/go/), [Beam programming guide](https://beam.apache.org/documentation/programming-guide/), [Beam v2.79.0](https://github.com/apache/beam/releases/tag/v2.79.0), [Dataflow programming model](https://docs.cloud.google.com/dataflow/docs/concepts/beam-programming-model).
