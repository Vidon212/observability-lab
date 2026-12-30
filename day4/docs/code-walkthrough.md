# Day 4 code walkthrough and lesson corrections

Read the standalone code in this order: [engine.go](../engine.go), [sink.go](../sink.go), then [main.go](../main.go). The second module is explained in the [Beam guide](../beam/README.md).

## Events, windows, and state

An `Event` has a service, event-time seconds, and a delta count. There is no processing-time field because command arrival order supplies the simulator's arrival sequence. No actual sleep is needed to model a delayed event.

`Key{Service, Start}` separates services and fixed windows. The engine has one immutable window-size/lateness/mode configuration for its lifetime. `Windows` maps each key to `WindowState`:

- `Total`: every accepted contribution to this window.
- `Pending`: contributions since its last pane.
- `OnTimeEmitted`: whether the on-time phase has already been handled.
- `Revision`: a process-local sequence number for emitted panes.

The engine is single-threaded. Its public state fields make the teaching model easy to inspect; callers should use its methods rather than mutate its maps or watermark directly.

## Assigning a fixed window

For positive event times, `timestamp / size * size` finds the window start. Go integer division truncates toward zero, so that expression is wrong for negative times: `-1` would incorrectly map to `[0,10)`. `bounds` uses a floor correction, assigning it to `[-10,0)`.

`bounds` also checks that start, end, and expiry fit in `int64`. A malformed extreme timestamp cannot silently wrap the expiration boundary. Counts must be nonnegative and additions must not overflow.

## Adding an event

`Add` validates first and calculates `[start,end)` and `expiry = end + allowedLateness`.

1. At or beyond expiry, it drops the event without creating state.
2. Otherwise it creates or retrieves the keyed state and adds to `Total` and `Pending`.
3. Before the window end, it holds the contribution without automatic emission.
4. At or beyond the end, it emits a late pane immediately.

A window first seen after its end can produce a late pane even if no on-time pane existed. It does not invent an earlier zero result. Input duplicates are deliberately not identified: repeating the same contribution increments the count again.

## Advancing the watermark

`AdvanceWatermark` rejects backward movement and never derives a watermark from the largest event timestamp. It sorts keys before scanning state, making transcripts reproducible.

For every known window, it first emits its on-time pane if due and not already handled. It then deletes the state if expiry is reached. A large jump can do both in one call; a repeated watermark cannot repeat the on-time pane.

The model uses the simple boundary `watermark >= end + allowedLateness`, as in the lesson. This seconds-based rule should not be treated as a claim about every runner's timer implementation. Beam interval windows have an exclusive end and a maximum timestamp one millisecond before it.

## Panes and sink writes

`emit` increments the revision and selects either `Total` (accumulating) or `Pending` (discarding). It resets `Pending` after each firing. `Early` manually invokes this before the end; there is no processing-time scheduler.

```bash
# From day4/
go run . -experiment=panes
```

The contributions 250, 200, and 50 produce accumulating outputs 250/450/500 and discarding outputs 250/200/50. Summing accumulating panes incorrectly yields 1200.

`RevisionSink` replaces a row keyed by service/start/end only when the incoming accumulating revision is newer. Replays are ignored, older revisions cannot overwrite newer ones, and conflicting values for the same revision are rejected.

`AdditiveSink` adds a discarding pane once per window/revision identity. It accepts distinct panes arriving out of order, ignores replays, and rejects conflicting duplicate identities. Its deduplication map remains in memory for the demo's lifetime.

These mechanisms address **pane delivery**, not duplicate input events. They are not durable exactly-once guarantees. A production design must preserve/recover version and deduplication state and coordinate writes; restarting a producer cannot safely recycle revision numbers against an unrelated persistent sink.

## Command handling

`run` parses settings and chooses an experiment. `console` formats engine results and optional debug logs. `interactive` reads commands from stdin, supporting both terminal exploration and deterministic replay files. Invalid commands report their line number and stop; they do not mutate engine state through a failed operation.

The default transcript uses accumulating panes. In discarding mode, the first window emits 300 on time and then a 25-count late increment, rather than a 325-count replacement.

## Corrections verified against the lesson

| Lesson issue or gap | Implementation / evidence |
| --- | --- |
| Unchecked configuration, negative-time truncation, integer wraparound | Validation and engine boundary/overflow tests |
| Map traversal gives nondeterministic transcripts | Sort by service and window start |
| Backward watermarks silently disappear | Explicit error with unchanged state |
| Pane accumulation described but not exercised | Real early/on-time/late simulator, two modes, replay-safe sink examples |
| Logging function supplied to `beam.ParDo` despite having no collection output | Use `beam.ParDo0`; execute the logging sink in the smoke test |
| Pub/Sub example uses an incompatible function signature | Check v2.79.0 source; document the three-argument, value-options form |
| Bounded order may look like true lateness | Separate manual watermark tests from bounded Beam window tests |
| Window assertions can accidentally ignore or mismatch window identity | Format window bounds before globalizing assertion values |

## What to run

`bash scripts/verify.sh` runs formatting, module verification, analysis, race tests, and entry-point smoke tests offline. The simulator tests exercise normal/late/expired events, exact boundaries, zero lateness, watermark jumps/repetition/regression, negative timestamps, key isolation, pane modes, sink reordering/replays/conflicts, and interactive commands.

Beam tests execute fixed/sliding window graphs and payload/overflow failures. The separate trigger policy is inspected as a graph only. Source-level Pub/Sub API review is not a live connector test. Docker configuration is validated, but images are not built in this review.
