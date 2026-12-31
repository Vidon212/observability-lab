# Day 4 — Streaming, Pub/Sub & Apache Beam Go SDK

Decide which events belong together, when a window emits, and how a late event changes an already emitted result. This lab follows the supplied December 29 lesson with a standalone Go simulator and a separate, bounded Beam windowing exercise.

| Study block | Time | Start here |
| --- | --- | --- |
| Streaming theory | 30 min | [Streaming concepts and architecture](docs/streaming-and-pubsub.md) |
| Go simulator | 45 min | Walkthrough below and [code explanation](docs/code-walkthrough.md) |
| Beam and Dataflow | 60 min | [Beam exercise](beam/README.md) and architecture discussion |
| Assessment | 15 min | [Questions, answers, and progress checklist](docs/assessment.md) |

The simulator has no external dependencies. The Beam module pins v2.79.0, matching the existing Day 3 work. Neither exercise connects to Pub/Sub or creates cloud resources. They run independently of the earlier days.

## Quick start with existing Go

Requires an existing Go 1.26+ installation (verified here with Go 1.27.5). From the repository root:

```bash
cd day4
go run .
go run . -debug
go run . -experiment=panes
```

The default simulator emits these significant results, followed by the retained state:

```text
Watermark advanced to 10
ON-TIME checkout [0,10) value=300 revision=1 mode=accumulating
LATE UPDATE checkout [0,10) value=325 revision=2 mode=accumulating
Watermark advanced to 20
ON-TIME checkout [10,20) value=50 revision=1 mode=accumulating
Watermark advanced to 25
GC window: {Service:checkout Start:0}
DROP late event: {Service:checkout EventTime:8 Count:10}
```

The first window remains correctable until watermark 25. The second window remains in state until watermark 35. Timestamps and window settings in this simulator are integer **seconds**; they are not actual wall-clock sleeps.

Run Beam using an existing dependency cache:

```bash
cd beam
GOPROXY=off GOSUMDB=off GOTOOLCHAIN=local go run . --runner=direct
```

Expected results, in any order and mixed with runner diagnostics:

```text
checkout [0,10) count=325
checkout [10,20) count=50
payments [0,10) count=300
payments [10,20) count=100
```

Offline mode fails explicitly if dependencies are missing; it does not install a toolchain or fetch packages. The Beam dependencies were already cached in the review environment. The two modules have their own `go.mod`; do not initialize them again. The standard-library simulator needs no `go.sum`.

## The 45-minute simulator walkthrough

### 1. Read the model (5 minutes)

Open [engine.go](engine.go). An event has a service, an event timestamp, and a nonnegative **delta** count. Fixed windows are half-open: timestamp 20 belongs in `[20,30)`, not `[10,20)`.

Window identity is `(service, window start)` within one fixed configuration. The examples assume one compatible metric family/environment. A production output identity also needs the appropriate metric/resource dimensions and window end/schema.

### 2. Follow acceptance, firing, and collection (20 minutes)

```bash
go run . -debug
```

Follow `window_start`, `window_end`, `expiry`, and the current watermark in the debug logs. An unset watermark represents no estimated progress yet. The simulator applies these explicit rules:

| Watermark for an event in `[0,10)` | Classification |
| --- | --- |
| Below 10 | Accept into the open window; no automatic firing yet |
| At least 10 but below 25 | Accept and emit a late update |
| At least 25 | Drop; never recreate the expired state |

Advancing the watermark emits one on-time pane per known window and collects expired state. A jump can fire a due on-time pane and collect that window in the same call. Backward watermarks are rejected; repeating a watermark does not repeat on-time panes. Output order is deterministic.

### 3. Execute and inspect (5 minutes)

Run `go run .` and match the transcript above. Explain why the event at timestamp 5 contributes to the first window after watermark 10. Explain why the timestamp-8 event at watermark 25 is dropped even though its timestamp is in that same window.

The retention boundary is a deliberate seconds-based teaching policy. Do not infer exact Beam runner timer boundaries from this simulator; Beam interval windows have millisecond precision and a maximum timestamp just before their exclusive end.

### 4. Control the stream yourself (10 minutes)

```bash
go run . -interactive
```

Commands are `event SERVICE SECOND COUNT`, `watermark SECOND`, `early SERVICE WINDOW_START`, `state`, and `quit`. Input may also be replayed from a file:

```bash
go run . -interactive < examples/replay.txt
go run . -interactive -window-size=60 -allowed-lateness=120 < examples/panes.txt
go run . -interactive -window-size=60 -allowed-lateness=120 -mode=discarding < examples/panes.txt
```

`early` is a manual trigger before the window end, not an automatic processing-time timer. Invalid commands fail with a line number. The engine is single-threaded and in memory; it has no checkpoint or automatic watermark estimator.

### 5. Run the failure experiments (5 minutes)

| Command | Observation |
| --- | --- |
| `go run . -experiment=duplicate` | Initial first-window count becomes 400; the late update becomes 425 |
| `go run . -experiment=zero-lateness` | On-time output and collection occur at the window end; timestamp 5 is dropped at watermark 10 |
| `go run . -experiment=large-window` | The 60-second window stays open at watermark 25, with total 385 |
| `go run . -experiment=stalled-watermark` | No automatic on-time panes; two windows remain in state |
| `go run . -experiment=another-service` | Payments and checkout have independent aggregates |
| `go run . -experiment=panes` | Accumulating panes are 250/450/500; discarding panes are 250/200/50 |

Zero-lateness and large-window presets override the corresponding setting. The pane preset uses a 60-second window and 120-second retention in both modes. Interactive mode accepts configuration flags, but cannot be mixed with preset experiments.

The pane experiment also replays duplicate and stale panes into two [sink examples](sink.go). A revision-aware accumulating sink and a pane-ID-deduplicating additive sink both retain 500. Blindly summing the accumulating panes gives 1200. Pane deduplication does **not** remove duplicated input contributions already included in a pane.

## Verification and review limits

From `day4/`, run all checks and executable smoke tests without downloading anything:

```bash
bash scripts/verify.sh
```

The script checks formatting, existing module checksums, `go vet`, race-enabled tests in both modules, the interactive transcript, the pane/sink demonstration, and the actual Beam executable reading [JSONL payloads](beam/events.jsonl). It uses a temporary Go build cache and sets `GOPROXY=off`, `GOSUMDB=off`, and `GOTOOLCHAIN=local`.

Runtime-tested: manual watermark behavior, early/on-time/late panes, exact retention boundaries, sink replay/revision handling, bounded Beam fixed/sliding windows, payload validation, and overflow rejection. **Graph-tested only:** Beam's illustrative early/late trigger policy. **Source-reviewed only:** the corrected Pub/Sub connector signature; no broker was contacted.

Optional [Compose configuration](compose.yml) and Dockerfiles follow the earlier days' structure, publish no ports, and use one-shot processes. Only Compose configuration is validated during this local review; images are not built or pulled. Building them later can require image/dependency downloads. Example commands, if you choose that workflow later:

```bash
docker compose run --build --rm app
docker compose --profile beam run --build --rm beam
docker compose --profile beam down
```

No software installation, cloud deployment, Git commit, push, or PR is part of this local review.
