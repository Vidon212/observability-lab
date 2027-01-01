# Day 5 code walkthrough

Read [the lab guide](../README.md) first for runnable commands and expected transcripts.

## Event acceptance and internal sharding

[engine.go](../engine.go) owns all mutable aggregation state. `NewEngine` validates a nonzero shard count and nonnegative allowed lateness, creates maps, and starts with an unset watermark. Configuration is private after construction; changing the shard topology in the middle of a stream is outside this exercise.

`Add` validates fields, derives the fixed window, checks that its end/expiry are representable, rejects expired arrivals, detects seen IDs and payload conflicts, and checks the output's total before updating state. That order prevents invalid/overflowing events from poisoning dedup state. Expired arrivals count as drops even if the ID was seen earlier; all eligible exact retries count as duplicates. A conflicting ID is returned as an error, without incrementing accepted or duplicate counts.

The shard function is FNV-1a over the stable event ID modulo the configured shard count. Hash collisions between different IDs merely share a partial key; deduplication compares full IDs independently of hashing. The engine retains full events to detect ID/payload conflicts, which costs more than an identity-only dedup set. IDs are globally unique in this model, so reuse across different services or windows is also a conflict while eligible.

Partials are stored under `(service, window start, shard)`. `totals` independently tracks the sum per output key to check final-stage overflow before acceptance; `Merge` rebuilds totals from the partials. Counts are nonnegative, so no partial/intermediate sum can exceed a previously validated output total. This duplicates some state for teaching validation, rather than claiming an optimized state layout.

## Watermarks and snapshots

`AdvanceWatermark` enforces monotonic, nonnegative progress. It does not sleep, infer progress from input timestamps, emit panes, or delete maps. For a window starting at zero, end 60 and allowed lateness 120 yield expiry 180. Timestamp 60 belongs to the next window. The simulator's seconds-based `watermark >= end + lateness` cutoff is an explicit teaching policy; do not infer exact Beam millisecond timer boundaries from it.

`Snapshot` returns the current accumulating total and increments a per-output local revision. Unknown outputs and revision exhaustion fail. Snapshots can be requested before close and can repeat the same total at higher revisions. The baseline takes revision 1 after watermark 60, then revision 2 after the late correction. A retry must resend the original revision/value, rather than allocating a new revision from an outdated writer.

## Destination writes

[sink.go](../sink.go) uses three outcomes: `stored`, `stale`, and `duplicate`. A larger revision replaces the prior value; a smaller one is ignored; the same revision/value is an idempotent replay. The same revision with a different value returns an error. A higher revision may contain a lower count: the ordering protocol does not independently guarantee that a writer computed the right total.

The sink validates aligned window keys and nonnegative results. It models compare-and-replace under single-thread ownership, not a distributed atomic operation. A real implementation needs transactional/CAS comparison plus durable per-output revision ordering across restarts, multiple writers, and reconciliation epochs. Arbitrary timestamps or local pane indices from different workers do not supply that ordering by themselves.

## Experiments and planning

[main.go](../main.go) drives the synthetic arrival order and explicit watermarks. Failure presets are opt-in; the normal engine and sink remain guarded. The `unsafe-sink` preset deliberately overwrites the checked result to demonstrate regression. The `panes` preset uses A and B as synthetic shard identities in separate sink keys and reads only their latest totals after replaying revisions.

[planning.go](../planning.go) computes constant-rate backlog and recovery time. It returns positive infinity for a nonzero backlog if recovery capacity is at or below continuing ingestion. It rejects negative/nonfinite inputs and backlog overflow. The planning demo adds transparent fixed arithmetic for shard sizing, logical dedup state, and hypothetical cost; it is not a load generator, billing client, or measured performance model.

The [tests](../main_test.go) check shard-invariant totals, stable-ID retries, conflicting identities, exact lateness and window boundaries, watermark monotonicity, validation/overflow atomicity, revision replay/conflict behavior, all CLI experiments, and recovery with/without spare capacity. Both Go modules are separate executables, so the Beam exercise does not import or silently reuse the simulator's in-memory deduplication.
