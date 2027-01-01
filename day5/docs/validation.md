# Day 5 local validation record

Review date: December 31, 2026. Platform: macOS arm64, existing Go 1.27.5, existing Docker Compose v2.40.3-desktop.1, cached Beam v2.79.0 dependencies. No software or module dependencies were installed/downloaded during this review.

## Git preflight and preservation

- Initial working tree: clean on `feat/day4-streaming`, commit `2d7a2a016c5b1b2262bc4e38503e22186b00d2e8`.
- Initially cached `origin/main`: `243abf6f3edcbd478b9cdc6c683dceafdd943b40`; read-only remote inspection found current main at `6cf150ad5589703fd20b48a58ced688ebe4f298e`.
- Read-only GitHub metadata confirmed [Day 4 PR #4](https://github.com/Vidon212/observability-lab/pull/4) merged December 31 at 03:13:33 UTC, with that merge commit.
- Refreshed only the local `origin/main` reference without pruning. Created local `feat/day5-production` from current `origin/main`, without upstream tracking. No unmerged Day 4 dependency exists.
- The local Day 4 branch remains at its original commit. Local `main` was not switched to or advanced. Files under Days 1–4 are unchanged from the base.
- At the close of the December 31 local validation, the work was uncommitted and no push, PR creation/update, merge, credential change, cloud resource creation, or deployment had occurred. This describes that validation checkpoint; later commit and PR activity is outside this record.

## Verification

From the repository root, repeat the complete offline build/test workflow:

```bash
bash -n day5/scripts/verify.sh
bash day5/scripts/verify.sh
(cd day5 && docker compose --profile beam config --quiet)
git diff --check
```

| Check | Recorded result |
| --- | --- |
| Simulator race tests | PASS, 87.6% statement coverage |
| Beam race tests executing Direct Runner graphs | PASS, 67.3% statement coverage |
| Complete offline verification script | PASS: formatting, cached module verification, vet, race tests, both binary builds, and all 14 executable smoke checks |
| Shell syntax | PASS |
| Compose configuration, including Beam profile | PASS |
| CI YAML parse | PASS; previous jobs preserved and separate Day 5 job present |
| Local Markdown links | PASS, all 52 links resolve |
| Whitespace/diff checks | PASS, including every new Day 5 file |

The verification script uses `GOPROXY=off`, `GOSUMDB=off`, `GOTOOLCHAIN=local`, and `-mod=readonly`. It checks formatting, verifies cached module checksums, runs `go vet`, runs race tests with coverage, builds both executables in a temporary directory, and checks 14 executable invocations. Missing dependencies fail explicitly. Standalone Go race tests ran successfully before the full-script run as well.

The 14 executable checks are the baseline; simulator shard counts 1 and 32; duplicate-disabled and retry-new-id presets; unsafe-sink, zero-lateness, panes, and planning presets; invalid shard rejection; Beam at 1, 16, and 32 shards; and nonlocal-runner rejection. The script deletes its temporary binaries on exit.

## Lesson verification and corrections

| Lesson example or gap | Verified/corrected behavior |
| --- | --- |
| Main synthetic Go workload | 100,001 accepted; 10,000 duplicates; 1 expired; checkout 90,025; payments 10,000; stored checkout revision 2/count 90,025 |
| Unchecked zero shards | Constructor/CLI reject zero rather than dividing by zero |
| Unvalidated identity/payload | Empty identities/services, negative counts/timestamps, and conflicting ID reuse fail before state mutation |
| Window arithmetic and total overflow | Checked before accepting the event, including overflow across separate partials |
| Mutable watermark | Dedicated API rejects backward/negative movement; exact 60/180 boundaries are tested |
| Caller-supplied revisions | Snapshot API allocates per-output local revisions; restart and multiwriter durability remain explicitly unsolved |
| Sink ignores every equal revision | Identical replay is ignored; same revision with a different value is a conflict |
| Two-stage Beam pseudocode | Complete registered, runnable bounded Go graph with two `CombinePerKey` stages and a `ParDo0` sink |
| Streaming accumulating panes | Separate replacement model verifies 700 is wrong and 400 is correct; the Beam graph uses bounded final partials only |
| Duplicate routing | Tests prove stable hashing does not by itself deduplicate Beam input |
| Late-data arithmetic | Simulator tests 600 → 650 after explicit watermark progression; Beam tests 650 as bounded output without claiming late-data semantics |
| Recovery model | 36M backlog; 12 minutes at 150k/sec; ten-minute objective needs 160k/sec with normal 100k/sec input; no spare capacity means no drain |
| Shard sizing at peak | 12 is the estimate for a 90k/sec key; the challenge's 270k/sec peak key needs an initial estimate of 36 at the same assumed 7.5k/sec/shard |
| Dedup state estimate | 30M identities and 1.92 GB decimal logical state, excluding overhead; this engine actually stores full events |
| Pasted cost calculator lacks visible rates | Explicit hypothetical $0.40/worker-hour and $100/day other cost reproduce $292/day, $8,760/30 days, and $33.80/billion inputs |
| Sixty-second windows vs 15-second freshness | Architecture discussion requires preliminary results and a full latency budget; final-only bounded output does not establish that SLO |

## Tested scope and limitations

The standard-library engine is single-threaded and in memory, with manual watermarks, explicit snapshots, retained state, and local revisions. Race-enabled tests provide useful code checks but do not establish concurrency safety or distributed atomicity. There is no durable checkpoint, TTL cleanup, automatic watermark source, resharding migration, crash-recovery protocol, actual backpressure, or real metrics destination.

Beam tests execute bounded synthetic records through the pinned deprecated Direct Runner. No Pub/Sub, streaming trigger/timer, stateful Beam deduplication, streaming pane merge, distributed runner, or cloud sink is exercised. The executable rejects nonlocal runners. Neither increased shard count nor the synthetic arithmetic is evidence of measured throughput, capacity, state usage, billing, freshness, or recovery performance.

Only Docker Compose configuration is validated. Docker images are not built, pulled, or run; CI configuration is parsed locally but has not run in GitHub Actions. Existing Days 1–4 remain unchanged and were not rerun as part of the Day 5 review. Public cloud guidance was read for documentation; its application to a production environment still needs integration/load/failure testing.

## Changed files

Updated repository integration: [root README](../../README.md), [CI workflow](../../.github/workflows/ci.yml), and [ignore rules](../../.gitignore).

New Day 5 files:

- Simulator: [go.mod](../go.mod), [main.go](../main.go), [engine.go](../engine.go), [sink.go](../sink.go), [planning.go](../planning.go), [main_test.go](../main_test.go).
- Local workflow: [verify.sh](../scripts/verify.sh), [Dockerfile](../Dockerfile), [compose.yml](../compose.yml).
- Beam module: [go.mod](../beam/go.mod), [go.sum](../beam/go.sum), [main.go](../beam/main.go), [main_test.go](../beam/main_test.go), [Dockerfile](../beam/Dockerfile), [README](../beam/README.md).
- Documentation: [lab guide](../README.md), [code walkthrough](code-walkthrough.md), [production/Dataflow guide](production-and-dataflow.md), [assessment](assessment.md), and this validation record.
