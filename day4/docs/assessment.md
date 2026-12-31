# Day 4 assessment and progress

Allow 15 minutes. Answer before opening the key, and use the simulator output to explain your reasoning.

1. How do event time and processing time differ?
2. What is Pub/Sub's default delivery model? Which boundaries does it leave outside its guarantee?
3. Which half-open fixed 10-second window contains timestamp 20?
4. What does a watermark estimate, and why is it different from the largest observed timestamp?
5. What does a trigger control, and what is a pane?
6. A window ends at 60 with 120 allowed lateness. An event arrives at watermark 100; is it eligible? What happens at watermark 180 in this simulator?
7. Accumulating outputs are 100, 150, and 200. What is the final count, and what would blind summation report?
8. Why can sliding windows increase resource needs?
9. Does assigning timestamps downstream guarantee a correct source watermark? Does an out-of-order `CreateList` record prove lateness?
10. Does exactly-once Pub/Sub delivery automatically establish exactly-once sink effects? How do the two example sinks handle pane replays?

<details>
<summary>Answer key</summary>

1. Event time is when the measurement occurred; processing time is when it is processed. Delivery delay can separate them.
2. At least once by default. Publication retries, application processing/state, and destination writes need their own correctness design.
3. `[20,30)`.
4. Estimated progress through event time, based on source/runner progress rather than just a maximum timestamp. Older data may still arrive.
5. A trigger controls when a result is emitted. One emitted result is a pane.
6. At 100 the event is late but eligible. This model drops it at 180, the exact `end + lateness` retention boundary.
7. Final count 200; blind summation gives 450. Use replacement/revision semantics for accumulating panes.
8. One event can contribute to multiple overlapping windows, adding aggregation and state work.
9. No to both. Source watermark behavior needs separate reasoning, and true lateness is relative to watermark progress.
10. No. The accumulating sink ignores duplicate/stale revisions and replaces only with newer data. The additive sink tracks pane identities before adding deltas. Neither removes input duplicates already counted inside a pane or provides durable recovery.

</details>

## Progress checklist

- [ ] Explain topics, subscriptions, acknowledgments, and backlog.
- [ ] Explain event time versus processing time.
- [ ] Differentiate fixed, sliding, session, and global windows.
- [ ] Explain estimated watermark progress and lag.
- [ ] Explain early, on-time, and late panes.
- [ ] Demonstrate accumulating versus discarding output and sink behavior.
- [ ] Run the standalone simulator and its failure experiments.
- [ ] Run the bounded Beam windowed graph and verify four results.
- [ ] Explain allowed lateness and state retention limits.
- [ ] Explain streaming freshness and backlog diagnostics.
- [ ] Review architecture questions in an approved workplace environment.
- [ ] Complete the assessment and revisit incorrect answers.

## Architecture discussion prompts

Within an approved workplace environment, identify the topic/subscription organization, supported delivery/processing guarantees, authoritative event timestamp, window/trigger choices, source watermark policy, pane mode, corrected-result storage semantics, late-data policy, freshness SLOs, and tests for replay/recovery. Synthetic local inputs are sufficient for these exercises; no workplace configurations or internal AI responses are needed here.

## Day 5 preview

Production failure scenarios: hot-key sharding, input duplicate detection, late-data correction, backpressure, durable state/recovery, autoscaling, and incident diagnosis. These mechanisms are not claimed by this Day 4 in-memory simulator or bounded Direct Runner tests.
