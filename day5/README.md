# Day 5 — Production-Grade Observability & Streaming Aggregation

Turn the supplied December 30 lesson into executable correctness experiments: stable event identity, duplicate handling, internal sharding, late corrections, and revision-aware writes. Then use bounded Beam aggregation and capacity calculations to reason about a production design. All inputs and incident figures are synthetic.

| Study block | Time | Material |
| --- | --- | --- |
| Production theory | 30 min | [Production pipeline and incident investigation](docs/production-and-dataflow.md) |
| Hands-on Go | 45 min | Walkthrough below and [code explanation](docs/code-walkthrough.md) |
| Beam and Dataflow deep dive | 60 min | [Two-stage Beam exercise](beam/README.md), pane demo, capacity/state/cost exercises |
| Knowledge assessment | 15 min | [12 questions, answer key, architecture challenge, and tracker](docs/assessment.md) |

## Run with existing Go

Requires an existing Go 1.26+ installation; verified with Go 1.27.5. The simulator uses only the standard library. The separate Beam module pins v2.79.0, matching Days 3 and 4, and needs its dependencies already cached. There is no root Go module: run commands from the indicated directory.

From the repository root:

```bash
cd day5
export GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local
export GOCACHE="${TMPDIR:-/tmp}/o11y-day5-go-cache"
go run .
go run . -debug
bash scripts/verify.sh
```

The default output is deterministic:

```text
Out-of-order retry: stale
Accepted: 100001
Duplicates: 10000
Expired: 1
checkout [0,60) = 90025
payments [0,60) = 10000
Stored checkout: revision=2 count=90025
Internal shards: 16; occupied partial keys: 32; output keys: 2
```

Offline settings fail on missing modules or toolchains instead of downloading them. These are existing modules; do not run `go mod init`. The simulator needs no `go.sum`.

## The 45-minute Go walkthrough

### 1. Inspect identity and keys (5 minutes)

Read [engine.go](engine.go). `Event` contains a stable logical ID, service, event time in integer seconds, and a nonnegative **delta** count. The ID is globally unique across this synthetic metric family and must survive producer retries. The same ID with a different payload is an error while its window remains eligible. The engine accepts nonnegative timestamps only; zero seconds and zero counts are valid.

Internal identity is `(service, window start, hash(event ID) % shards)`. Output identity is `(service, window start)`. Removing a pod label need not force every contribution through one internal key. This fixture assumes one metric family, environment, and schema. A real output key must also include the relevant metric/resource dimensions and interval/schema identity.

### 2. Follow acceptance and corrections (20 minutes)

Run `go run . -debug`. It prints sorted partial counts after the normal summary. The simulator processes 100,000 logical events, 90% for checkout and 10% for payments. It redelivers every tenth event with the same ID, producing exactly 10,000 duplicates. Shards change map distribution; this sequential program creates no workers and measures no distributed throughput.

For `[0,60)` with allowed lateness 120 seconds:

| Watermark | Behavior |
| --- | --- |
| Unset (`-1`) or below 60 | Accept eligible contributions |
| 60 through 179 | Accept late corrections |
| 180 or greater | Drop events for this window |

The watermark is explicit simulated event-time progress, independent of wall-clock time. `AdvanceWatermark` rejects negative/backward movement and permits repeats. It changes eligibility; it neither fires timers nor collects state. Snapshot calls are explicit accumulating totals, including before window close if the caller requests them.

At watermark 60, the first checkout snapshot is revision 1, count 90,000. A timestamp-30 contribution of 25 is still eligible. Revision 2 contains 90,025. The sink ignores a subsequent revision-1 retry. At watermark 180, a timestamp-20 event is expired and dropped. Expiry is checked before deduplication, so even a previously seen ID replayed after expiry counts as a late drop.

### 3. Validate the result (5 minutes)

Match the transcript above. Explain why accepted plus duplicate plus expired arrivals is 110,002. Explain why an identity conflict fails rather than silently changing the historical total. The sink detects different values sharing the same revision, and the engine checks window-expiry arithmetic and the final total for integer overflow before mutating event state.

### 4. Inject failures (10 minutes)

Run each command from `day5/` using the offline environment above:

| Command | Expected observation |
| --- | --- |
| `go run . -experiment=duplicate-disabled` | Accepted 110,001; duplicates 0; checkout 99,025; payments 11,000 |
| `go run . -experiment=retry-new-id` | Same inflated totals: stable-ID dedup cannot recognize retries given new identities |
| `go run . -shards=1 -debug` | Two occupied partial keys, one per service; checkout remains 90,025 |
| `go run . -shards=32 -debug` | 64 occupied partial keys for this fixture; still two output keys and the same totals |
| `go run . -experiment=unsafe-sink` | Aggregate is 90,025 but the destination regresses to revision 1/count 90,000 |
| `go run . -experiment=zero-lateness` | Late 25 and expired 50 both drop; accepted 100,000; expired 2; stored count 90,000 |
| `go run . -experiment=panes` | Naive accumulating pane sum 700; latest shard totals 400, despite stale/duplicate replay |
| `go run . -experiment=planning` | Backlog/recovery, shard, dedup-state, and hypothetical cost calculations |

The zero-lateness preset overrides `-allowed-lateness`. Revision 2 still exists in that run because the demo explicitly takes a second snapshot, even though no correction was accepted. With a custom lateness greater than 120, the event at watermark 180 can remain eligible; the standard expected transcript applies to the defaults.

### 5. Review the limits (5 minutes)

This is an in-memory, single-threaded correctness model. It retains all seen payloads, partials, totals, and revision counters until exit. It has no checkpoint, recovery, state TTL, automatic watermark, source acknowledgment, backpressure implementation, or destination network client. The sink's comparison is atomic only because one goroutine owns the map. Local revisions reset on restart and cannot order multiple writers. A production design needs durable state and revision allocation, transactional destination comparison, retention/cleanup, resharding policy, poison-message isolation, and verified source/runner/sink guarantees.

Dropping data outside allowed lateness trades completeness for bounded correction eligibility; retaining raw data can support a separately designed reconciliation path. The simulator deliberately does not pretend to solve retention by forgetting IDs while their contributions are still replayable.

## Beam and production planning

```bash
# From day5/, with the offline environment above:
cd beam
go run . --runner=direct --shards=16
```

The [Beam guide](beam/README.md) explains the actual two-`CombinePerKey` graph and its tests. It executes bounded inputs with default final panes, without Pub/Sub or cloud access. It does not establish streaming trigger, timer, recovery, distributed performance, or Dataflow behavior. The pane replacement experiment is a separate standard-library model, not a streaming Beam implementation.

Use [production theory](docs/production-and-dataflow.md) for the incident runbook, vendor-isolated architecture, 15-second freshness implications, and the lesson's corrected numerical assumptions. Complete the [assessment](docs/assessment.md) afterward.

## Verification and review record

`bash scripts/verify.sh` checks formatting, module integrity, `go vet`, race-enabled tests with coverage, builds both binaries into a temporary directory, and executes 14 smoke checks including failure presets, shard variants, actual Beam output, invalid configuration, and the nonlocal-runner guard. It sets offline module/toolchain controls and removes temporary binaries on exit. A missing cached dependency is a failure, not an installation request.

See [validation.md](docs/validation.md) for the local branch/base, exact test results, lesson corrections, and untested boundaries. CI adds a separate Day 5 job; CI may populate dependency caches, while the local script stays offline.

Optional [Compose configuration](compose.yml) and Dockerfiles follow the earlier labs: one-shot local services, a separate Beam profile, no published ports or volumes. Configuration can be checked without building or pulling anything:

```bash
# From day5/
docker compose --profile beam config --quiet
```

Images were not built or run in this review. Building them later can download base images and Beam dependencies; it is outside the offline verification script.
