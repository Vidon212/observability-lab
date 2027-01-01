# Day 5 assessment — 15 minutes

Answer before opening the key. Explain the evidence or arithmetic, not just the response.

1. A pipeline has 35% average CPU, one worker at 99%, and growing backlog. What should you investigate first, and what would establish a hot key?
2. Why can removing pod labels introduce a hot key even while reducing stored metric cardinality?
3. What does two-stage sharded aggregation improve, and which bottleneck can remain?
4. A publisher retries a logical event with a fresh transport message ID. Is source delivery deduplication sufficient?
5. A destination receives revision 2 followed by revision 1, then revision 2 again. What should it retain? What if the second revision-2 value differs?
6. Input is 100,000/sec and processing is 60,000/sec for 15 minutes. How many points accumulate?
7. What total throughput clears that backlog in ten minutes while new input remains 100,000/sec? What happens at exactly 100,000/sec capacity?
8. Shard A emits accumulating totals 100 then 150; B emits 200 then 250. Why does naive summation fail, and what is the correct total?
9. Why bound deduplication state? Estimate five-minute state at 100,000 unique events/sec and 64 logical bytes per identity.
10. What should you do when the destination is the actual throughput limit? How could independent output subscriptions help?
11. Does increasing allowed lateness always improve the design? Does it automatically define safe deduplication retention?
12. Which cost metric compares efficiency across input volumes? At $292/day and 100,000 inputs/sec, what is its value?

<details>
<summary>Answer key</summary>

1. Locate the constrained stage and inspect skew, usable parallelism, retries, state latency, and destination behavior. Uneven CPU suggests skew; key-distribution and stage evidence are needed to establish a hot key.
2. Contributions from many pod keys collapse into one service aggregation key. Internal sharding can preserve processing parallelism while the output remains service-level.
3. It spreads partial aggregation across independently addressable keys. The final service merge, source, state path, or destination can still limit throughput; this sequential lab does not create workers.
4. No. Preserve a stable application identity across retries and apply protection at that identity boundary. Broker identity alone need not recognize the same logical event in separately published messages.
5. Retain revision 2; ignore revision 1 as stale and an identical revision 2 as a duplicate. Treat differing payloads for revision 2 as a conflict. Distributed comparison and revision issuance must be durable/atomic.
6. `(100000 - 60000) * 900 = 36,000,000` points.
7. `100000 + 36000000 / 600 = 160000/sec`. At 100,000/sec, backlog no longer grows but does not drain.
8. Accumulating totals repeat earlier contributions. Naive history is 700; latest totals are `150 + 250 = 400`. Use independently replay-protected deltas or revision-aware replacement, with compatible window/pane semantics.
9. Unbounded arrival streams require unbounded memory if IDs never expire. `100000 * 300 = 30 million` identities; `30M * 64 = 1.92 GB` decimal logical state. Real state is larger; retention must cover the accepted replay horizon.
10. Measure write latency/throttling/errors, then address capacity, batching, retry behavior, or delivery isolation. Separate subscriptions let one vendor retry independently within finite buffer/retention/quota limits.
11. No. It trades more correction eligibility for state and processing cost, and cannot guarantee complete results. Dedup retention must separately match identity/replay/acceptance semantics.
12. Cost per billion incoming points, reported alongside freshness, completeness, and reliability. Daily input is 8.64B; `$292 / 8.64 = $33.80` rounded. A higher aggregation ratio alone does not reduce fixed assumed infrastructure costs.

</details>

## Architecture follow-up

Sketch the [production challenge](production-and-dataflow.md) and answer:

- How will a 60-second window provide a 15-second freshness target without double-counting accumulating partials?
- How many starting shards does 90% of a 300,000/sec peak imply at an assumed 7,500/sec per shard? Why is this different from the lesson's 12-shard estimate?
- Can each vendor apply corrections atomically, and what is the plan if its API cannot replace history?
- How are event identities, shard topology, dedup retention, and revision ordering preserved over restarts and updates?
- What measurements demonstrate that the 36-million backlog can drain during normal input and during peak input?

Expected numerical checkpoints: peak hot-key 270,000/sec, starting estimate 36 shards; normal-input recovery 160,000/sec; recovery of the same backlog during peak input 360,000/sec. All depend on assumed capacity and absence of other constraints.

## Progress tracker

- [ ] Explain how cardinality reduction can introduce hot keys.
- [ ] Design a two-stage sharded aggregation and identify the final-stage limit.
- [ ] Differentiate transport redelivery and logical event duplication.
- [ ] Explain source, runner, and destination exactly-once boundaries.
- [ ] Explain revision-aware destination writes and conflicting revisions.
- [ ] Calculate backlog growth and recovery throughput.
- [ ] Diagnose backpressure and downstream constraints using evidence.
- [ ] Run the Go simulation and match the expected totals.
- [ ] Run duplicate, late-event, shard, unsafe-sink, and pane experiments.
- [ ] Estimate deduplication state and define safe retention assumptions.
- [ ] Calculate cost per billion incoming telemetry points.
- [ ] Review implementation questions only within the approved internal environment.
- [ ] Complete the assessment and explain which properties still need production validation.
