---
name: empirical-findings
description: "Key empirical results gathered so far for the thesis — citable findings about autoscaler blind spots, elasticity limits, and reaction timing"
metadata: 
  node_type: memory
  type: project
  originSessionId: 82478b60-b818-490f-af7d-8a00a3b1df43
  modified: 2026-10-28T18:36:34.022Z
---

Findings established so far (as of 2026-07-25), each independently citable:

1. FLIP-27 vs legacy sources determine autoscaler visibility — an autoscaler relying on pendingRecords/busyTimeMsPerSecond is structurally blind to backpressure on pre-FLIP-27 connectors (e.g. socketTextStream), regardless of correct config. See [[flink-autoscaler-gotchas]].
2. Kafka partition count is a hard elasticity ceiling — with EVENLY_SPREAD alignment only divisors of the partition count are reachable parallelism values. Observed: autoscaler wanting 10/15/17/21/34, applying 8 (current topic has 8 partitions). **Experimentally disambiguated 2026-09-03** (git 27d1b8a, Q1, plain `./run.sh`): until then `job.autoscaler.vertex.max-parallelism` and the partition count were BOTH 8, so no run could say which one bound. Raising ONLY the config ceiling to 32, partitions left at 8, produced `ScalingLimited ... (expected parallelism: 15, actual parallelism 8). Scaling limited due to numKeyGroupsOrPartitions: 8, upperBoundForAlignment: 32, parallelismLowerLimit: 1` — the operator names partitions as the cause while reporting the config ceiling as 32. Applied trace 2→8→4, capped at the partition count; both TaskManagers scheduled with zero FailedScheduling events, so the 32 GiB Minikube allocation was not a third confound. **The remedy is repartitioning the topic, not tuning the autoscaler.** Reaching the wall required doubled load (data_rate 30265012 / duration 300 / one burst cycle, ~307k/s peak); at the standard load on a quiet machine the autoscaler only ever wanted 4.
3. Autoscaler reaction time vs burst duration — full cycle ≈ stabilization + metrics.window + scaling.interval + pod recreation ≈ several minutes. Bursts shorter than this can't be reacted to at all — this is the central relationship the whole benchmark is designed to quantify. See [[datagen-burst-semantics]].
4. Rescale ⇒ full job restart — Suspended→Submit→RECONCILING→CREATED→RUNNING is not a failure, it's how Flink applies new parallelism. Under upgradeMode: stateless this also discards all window state (open methodological question: switch to last-state — see [[open-items]]).
5. Measured drain capacity — at parallelism 8, a backlog of ~1.05M records drained to zero in ~5s (≈209k rec/s), closely matching the autoscaler's own reported "Processing capacity ≈ 234,883" — independent empirical confirmation of that metric.
   **SUSPECT (2026-10-12):** that backlog figure came from pendingRecords at source parallelism 8, which the poller summed over only 2 of 8 subtasks ([[pending-records-subtask-cache]]); the real backlog was likely ~4x larger and the drain time/rate needs re-deriving from broker lag before quoting.
6. Semantic non-equivalence between Flink and NebulaStream for per-element window operations — NES lacks CASE WHEN/GROUP BY on computed expressions/per-element window access, so e.g. Flink's per-tuple spike detection becomes "this window contained an anomaly" (HAVING MAX(p2) > 1.5*AVG(p2)) in NES. Documented as a stated methodological limitation, not papered over.
7. Replay benchmarks compress event time — see [[dataset-sps30]].
8. First clean apples-to-apples autoscaler-ON vs autoscaler-OFF pair (post-harness-fix, both
   `DATAGEN_SPREAD_BASELINE=1`, period=300000ms/duration=600s, i.e. 2 full burst cycles), git
   586c61b (OFF) / 4db5004 (ON): OFF (static parallelism 2 the whole run, never rescales) beats
   ON (autoscales up during bursts) on every query, badly on the stateful ones —
   Q1 p50 1953 vs 25395 ms, p99 23313 vs 95184; Q3 p50 504 vs 4695, p99 15486 vs 63514;
   Q4 p50 261 vs 735 but p99 2348 vs **95315**; Q5 p50 275 vs **51453**, p99 3300 vs 98742.
   ON shows 35–130 s of downtime per query (rescale cost, see finding 4) inside a 300 s period —
   the restart cost alone is comparable to or bigger than the burst itself, so the
   autoscaler never nets positive at this period. **Correction (2026-08-03, see [[flink-autoscaler-gotchas]]
   point 4 in the upgradeMode entry): this is NOT primarily a state-loss story** — three separate live
   tests confirmed `upgradeMode: last-state` genuinely restores checkpointed state on rescale (both
   manual and real autoscaler-triggered SCALE events showed `Restoring job ... from Checkpoint` in the
   JobManager log). The dominant cost is the restart/downtime window itself landing inside a 300s burst
   period, not silently-lost window state. Only the stateless, short Q2 stays close
   (172/5116 vs 236/7002). This is the strongest quantified evidence yet for findings 3 & 4 —
   candidate headline comparison for the thesis. Raw analysis:
   `analyze_all_results.py benchmark_results/datarate_15132506_period_300000_duration_600_auto_{off,on}_kafka_8p_DATAGEN_SPREAD_BASELINE=1_20260801_{215720,194510}`.
   **Caveat added 2026-09-03:** the ON half of this pair ran with four MISSPELLED autoscaler
   keys that the operator silently ignored (see [[flink-autoscaler-gotchas]]), so it really used
   ceiling 200 and target 0.7 with no dead band, not the intended 8 / 0.3–0.8. A matched post-fix
   pair now exists on identical code (git c6fe88a ON / cf29e40 OFF):
   `..._auto_on_..._fixedkeys_q3wm_20260828_004129` and `..._auto_off_..._fixedkeys_q3wm_20260902_175109`.
   Sink-count deltas there quantify rescale duplicate cost directly: Q1 +3.8%, Q2 +8.1%,
   Q3 +35.4%, Q4 +2.9%, Q5 +0.8% [**Q3-Q5 deltas INVALID** — both sides dropped late records
   (watermark-after-source bug, [[nes-flink-query-parity]]); after the 2026-10-28 rerun the
   F-Auto/F-Static deltas are Q3 -2.4%, Q4 +7.3%, Q5 +13.6%; Q1/Q2 deltas stand]. Prefer this
   pair for the headline comparison. Note the ON
   suite ran on a contended machine and the OFF suite on a quiet one (load 1.03), and the
   autoscaler sizes on ACHIEVED per-subtask throughput — Q1 needed p=8 contended vs p=4 quiet
   under identical load — so record machine contention alongside any elasticity claim.
   Open follow-ups: (a) sweep period below/above the ~70–130 s rescale cost to find/confirm a
   crossover where the autoscaler starts to net-win — the core RQ relationship; (b) [RESOLVED
   2026-08-03 — see above: last-state restore confirmed working, so this is a pure downtime-cost
   story, not a state-loss one] (c) add a static parallelism=8 baseline (matching the Kafka
   partition ceiling) since the current OFF baseline is fixed at parallelism 2 — worth ruling out
   that the win is just "avoids restarts" vs. also "happens to have enough capacity."

8. **RETRACTED 2026-09-06 — burst 1 vs burst 2 is CONFOUNDED, do not cite as a cold-start result.**
   Originally recorded (same day) as "the first burst of a run measures cold start": four of five
   queries showed much better latency in burst 2 than burst 1, which looked like JVM warm-up, cold
   page cache and consumer catch-up amortising.

   That interpretation does not survive checking. The dataset is replayed SEQUENTIALLY and does not
   wrap (`dataset_wrapped: false`), so the two bursts read different slices of the Luftdaten CSV and
   the queries' selectivity differs sharply between them. Input volume per burst window is
   comparable (9.8M vs 10.0M for Q1), output volume is not:

   | Q | sel. burst 1 | sel. burst 2 | change | latency p50 change |
   |---|---|---|---|---|
   | Q1 | 29.85% | 8.86% | 0.30x | 11.0x better |
   | Q2 | 35.06% | 17.72% | 0.51x | 1.2x better |
   | Q3 | 25.98% | 54.64% | 2.10x | 0.8x WORSE |
   | Q4 | 1.95% | 0.53% | 0.27x | 2.6x better |
   | Q5 | 0.24% | 0.19% | 0.79x | 1.0x same |

   Latency moves in the same direction as selectivity in all five queries, Q3's inversion included.
   Output volume per burst is therefore a sufficient explanation and warm-up is not established;
   the earlier "Q3 is the exception because its state accumulates" story was also just Q3's
   selectivity happening to double in the second slice.

   (Numbers above are under production-time attribution, post-[[benchmark-harness-fixes-2026-07-30]]
   2026-09-06 entry. The original retracted figures used sink-time attribution and fixed wall-clock
   windows, which is a second reason not to reuse them.)

   **To separate warm-up from data slice, a new experiment is needed** — e.g. replay the same
   dataset slice in both bursts, or run the same query twice on an already-warm cluster and compare
   first bursts. Until then, do not claim a cold-start effect, and do not compare burst 1 against
   burst 2 without reporting per-burst selectivity alongside.

**Why:** these are the actual thesis contributions, established through hours of debugging (see [[flink-autoscaler-gotchas]] and [[environment-gotchas]]) — treat as validated, not to be re-derived from scratch.
**How to apply:** when helping write up results or design further experiments, treat findings 1-7 as the current core findings (8 is retracted, see its entry); new experiments should aim to strengthen/extend these rather than duplicate them.
