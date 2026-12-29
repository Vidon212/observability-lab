# Day 3 knowledge assessment

Allow 15 minutes. Answer without looking at the key, then explain the reasoning in your own words.

1. What is spatial aggregation, and how does it differ from temporal aggregation?
2. Pod A serves 900 requests at a 100 ms average and Pod B serves 100 at 500 ms. What is the global average, and which sufficient statistics do you need?
3. How should you calculate a global p99 from multiple pod histograms? What if the target lies in an unbounded bucket?
4. Which identity must survive until cumulative-to-delta conversion is complete, and why?
5. Which Beam transform naturally expresses a mergeable sum per key/window?
6. What is the relationship between Apache Beam, a runner, and Google Cloud Dataflow?
7. Why does duplicate delivery inflate this lab's counts even though merging is associative and commutative?
8. Arrivals are 100,000 points/s and processing capacity is 150,000 points/s. How long does a 60-million-point backlog take to drain while arrivals continue?
9. What does shuffle accomplish? Does every logical transform necessarily become its own worker or execution stage?
10. Will adding workers always fix a hot key? Explain the constraint.

<details>
<summary>Answer key</summary>

1. Spatial aggregation combines compatible sources across selected dimensions. Temporal aggregation combines compatible contributions across time intervals.
2. 140 ms: total latency sum 140,000 ms divided by 1000 requests. Source averages require their counts for correct weighting.
3. Merge compatible distributions and estimate the percentile from the merged buckets. Do not average or sum percentiles. An unbounded final bucket cannot yield a finite interpolated answer in this lab.
4. The original metric stream identity, including source/instance and applicable attributes. Conversion needs per-stream state, ordering, baselines/start times, and reset handling before sources can safely combine.
5. `CombinePerKey`.
6. Beam defines the model/graph. A runner executes it. Dataflow is one managed execution service; this lab uses the local Direct Runner instead.
7. Addition is not idempotent: `A + A` includes the contribution twice. Merge-order independence does not establish input uniqueness.
8. Net drain is 50,000 points/s, so recovery takes 1200 seconds, or 20 minutes after processing resumes.
9. Shuffle redistributes data for keyed work. Runners can fuse and reorganize operations; logical transforms do not directly prescribe physical machine/stage boundaries.
10. No. A dominant key can constrain parallelism. Any sharding or partial-combine approach must preserve the aggregation's semantics.

</details>

## Progress checklist

- [ ] Explain spatial and temporal aggregation.
- [ ] Distinguish original stream identity from output aggregation key.
- [ ] Calculate weighted averages and merge compatible histograms.
- [ ] Explain cardinality reduction and its debugging trade-offs.
- [ ] Run the standalone Go aggregation lab and match the expected summary.
- [ ] Perform duplicate, key-change, schema, and temporality experiments.
- [ ] Run the Beam Go pipeline and verify all four keyed results.
- [ ] Explain `GroupByKey` versus `CombinePerKey`.
- [ ] Explain Dataflow workers, stages, shuffle, fusion, and hot keys.
- [ ] Calculate steady-state throughput and outage recovery headroom.
- [ ] Complete the assessment and revisit incorrect answers.

## Connect the concepts to your own environment

For discussion in an approved workplace environment, identify the supported metric types/temporalities, source and output keys, histogram compatibility policy, deduplication strategy, freshness signals, and recovery design. These local labs use synthetic data; no workplace configuration or confidential implementation details are needed to complete them.

## Day 4 preview

Extend bounded aggregation to continuously arriving telemetry: delivery semantics, event time versus processing time, fixed/sliding windows, watermarks, triggers, and late data. Day 3 deliberately leaves these mechanisms outside its implementation.
