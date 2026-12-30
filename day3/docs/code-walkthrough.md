# Day 3 code walkthrough

Read [main.go](../main.go) in this order: `sampleMetrics`, the three types, `validate`, `merge`, `aggregate`, then the reporting helpers and `run`.

## 1. Inputs and keys describe different identities

`sampleMetrics` contains three pod-level records. The first two share service, region, and status 200; the third has status 500. Their `Count` values are **increments within one shared window**, not successively sampled counter totals.

`Metric` retains the original pod and the histogram/temporality metadata. `Key` describes the output group. Pod is normally an empty string in the key, so Pod A and Pod B combine. `-experiment=by-pod` fills it in; `-experiment=drop-status` replaces status with zero.

An empty output pod does not mean the input pod was unknown. We intentionally remove that dimension only after validation. In a system receiving cumulative metrics, original source identity must also be kept for stateful delta conversion before this step.

## 2. Accumulator keeps sufficient statistics

```go
type Accumulator struct {
    Count      int64
    LatencySum float64
    Buckets    [5]int64
}
```

`[5]int64` is a fixed-length array of five bucket counts. `LatencySum` is the sum of all request latencies in milliseconds; it is not an average. The five buckets correspond to `≤100`, `>100..200`, `>200..500`, `>500..1000`, and `>1000` ms for nonnegative latency observations.

The zero value is a useful identity: zero observations, zero latency sum, and zero in every bucket. A new map lookup returns this zero value when no group exists yet.

## 3. validate rejects inputs that would invalidate the merge

Before dropping any source dimensions, `validate` checks the delta temporality marker, the exact boundaries, required source fields, status range, nonnegative finite statistics, and agreement between bucket total and count.

These checks cover the teaching dataset's contract. They do not prove that windows are nonoverlapping or that every record is unique. There are no timestamps, event IDs, persistent stream state, general histogram normalization, or overflow protection in this example.

If one input is rejected, `aggregate` returns an error and no result map. It does not publish a partially calculated summary.

## 4. merge adds distributions rather than averages

`merge` adds counts, latency sums, and each corresponding bucket. Arrays and structs are passed by value here: changing the local accumulator does not mutate either caller's input.

For exact integer arithmetic within range, these additions are associative and commutative. Floating-point summation can introduce small order-dependent rounding differences. Neither property makes addition idempotent: adding the same contribution again doubles it.

This is the idea behind a distributed combine: each worker can emit an accumulator instead of every original measurement. Another merge can then combine those accumulators.

## 5. aggregate partitions, groups, and combines

```bash
# From day3/
docker compose run --rm app -debug -shards=2
```

`partials` is a slice of maps, one per local partition. `i % shards` assigns each input to one map. `map[Key]Accumulator` groups compatible records using comparable struct keys.

This assignment:

```go
partials[shard][key] = merge(partials[shard][key], input)
```

reads the current accumulator (or its zero value), merges the input, and writes back the result. A second loop merges each partition's groups into the final map.

Example debug events, with timestamps omitted:

```text
msg="input merged" pod=pod-a shard=0 input_count=100 partial_count=100
msg="input merged" pod=pod-b shard=1 input_count=100 partial_count=100
msg="partial merged" shard=1 group_count=200
```

Actual logs also contain the output key. Map iteration order can change the order of debug messages, so follow the key and counts. These are local partitions executed sequentially; no goroutines or distributed machines are started by `-shards`.

## 6. Reporting happens after all partials merge

Go map iteration has no stable order. `run` sorts output keys by service, region, status, then pod before printing the result groups. It then merges the compatible groups to calculate the global summary. This cross-status merge is appropriate because all samples describe the same metric family, environment, window, units, and schema.

`average` divides total sum by total count. It returns `NaN` for no observations.

`quantile` scans the noncumulative counts while maintaining a cumulative total. Once it reaches `q × Count`, it interpolates between that bucket's lower and upper boundaries, assuming a uniform distribution within the bucket. This approximation cannot recover the original individual durations.

For the baseline, the p99 lies in the 500–1000 ms bucket. If it instead lies in the `>1000` bucket, this teaching function returns `NaN` because that bucket has no finite upper bound. This deliberately differs from some backends' reporting conventions, including Prometheus's classic-histogram handling of the highest bucket.

`cumulativeBuckets` applies a prefix sum. `[80, 72, 41, 17, 0]` becomes `[80, 152, 193, 210, 210]`. This changes the **bucket representation**, not the temporal meaning of the measurements. It does not convert delta-temporality data into a cumulative-temporality stream.

`run` parses flags and selects the experiment. In the dropped-status experiment, the program explicitly reports that error classification is unavailable. It does not infer errors from a source dimension that the aggregate no longer retains.

## 7. Read the tests as executable examples

From `day3/`, run `go test -v ./...` or `go test -race -cover ./...`:

- `TestExpectedAggregatesAndPartitions` checks the exact totals, buckets, mean, p99, representation conversion, and equality across one, two, and three partitions.
- `TestMergeAlgebraAndWeightedAverage` checks the empty identity, associative/commutative example, duplicate inflation, and the 140 ms weighted-average example.
- `TestRejectedInputs` verifies schema, temporality, identity, and malformed-statistic guards.
- `TestQuantileLimits` checks invalid probabilities, empty data, bucket boundaries, and an unbounded p99.
- `TestExperimentsAndDebugOutput` exercises the command behavior, output cardinality, failure experiments, and opt-in debug logs.

The separate [Beam module](../beam/README.md) replaces the explicit local map loops with `ParDo` and `CombinePerKey`. Its tests execute the real pipeline and assert every resulting key/value pair.
