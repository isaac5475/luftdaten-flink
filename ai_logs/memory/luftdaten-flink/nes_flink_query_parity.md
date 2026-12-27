---
name: nes-flink-query-parity
description: "Which of Q1-Q5 compute the same thing in NebulaStream and Flink — Q2's fix landed on 3 branches separately; Q3/Q4/Q5 gap is FLINK DROPPING LATE RECORDS (watermark assigned after the source), proven vs CSV ground truth 2026-10-28"
metadata:
  node_type: memory
  type: project
  originSessionId: c8062a97-af1a-4563-8c1c-63af5c441f5e
  modified: 2026-10-28T16:36:21.058Z
---

Cross-system comparison is only valid where both implementations compute the
same predicate. Verified 2026-09-09 by reading both implementations and
comparing output counts on identical input (30.26M records).

| Q | status | Flink output | NES output |
|---|---|---|---|
| Q1 | equivalent | 7,341,312 | 7,341,407 |
| Q2 | **fixed 2026-09-09** | 7,034,991 | 7,034,769 (was 26,724,564) |
| Q3 | **Flink loses ~41% of windows** (see 2026-10-28 below) | 16,405,918 | 26,508,780 |
| Q4 | NOT equivalent: Flink -5.6% (same cause, wider window) | 584,724 | 619,432 |
| Q5 | NOT equivalent: Flink -4.1% (same cause, wider window) | 82,883 | 86,434 |

**2026-10-28 — Q3 RESOLVED: NES is right, Flink drops late records.**
Ground truth from `/home/docker/dataset/data.csv` on the minikube node (skip
line 1, which datagen discards; key = sensor_id + floor(last CSV column / 60000)):
**26,512,249** distinct (sensor, minute) keys; 0 rows with empty p2. Instrumented
reruns (sensor_id + window start added to Q3 output, F-Static config / NES-Single
config): NES 26,508,485 keys (-0.014%, = its 0.01% delivery shortfall), Flink
15,609,524 (**-41.1%**). Zero duplicate windows on either side; 15,609,230 of
Flink's keys are also in NES. Scripts/logs: /tmp/claude-q3-{compare,compare-pattern,
groundtruth}.{py,log} (ephemeral, rerun to regenerate).

Mechanism (code-verified, not yet directly measured): Q3/Q4/Q5 call
`env.fromSource(source, WatermarkStrategy.noWatermarks(), ...)` and assign
`forBoundedOutOfOrderness(5s)` AFTER the source, on the parse chain. So the
watermark is NOT per Kafka split (the code comment claiming it is, is wrong): each
of the 2 assigner subtasks sees 4 partitions interleaved. Each partition is
monotone (CSV is time-sorted, datagen produces without a key -> sticky
partitioning), their mix is not. 5s event time = ~48 us wall clock at the 105,120x
replay compression, so a partition lagging by ~1 ms is ~100 s event time behind ->
its records are late; `allowedLateness` is never set (0), no side output -> silently
dropped. Fits every observation: Q1/Q2 (no windows) match NES exactly; loss scales
inversely with window size (Q3 1 min -41%, Q4/Q5 1 h -4..6%); per-sensor coverage
varies with reporting density (a window survives if ANY of its records is on
time; p10 42% / p50 62% / p90 100%); more loss in 2021 (57.8%) than 2022 (35.5%);
and it explains the concurrent-mode undercount ([[flink-multiquery-mode]]) and
run-to-run variance. The old "0 backward steps in the CSV -> no-op" argument
proved the wrong thing (global order, not per-subtask interleaved order). The
`numLateRecordsDropped` window metric would show it directly; nothing polls it.

Consequences: Flink Q3/Q4/Q5 output counts in F-Static/F-Auto are wrong, surviving
windows' averages exclude late records, and Flink's windowed-query latency is
likely biased LOW (the most delayed records are dropped, not measured).
**VERIFIED 2026-10-28 (single run, only change = watermark moved into
`fromSource()`, F-Static config, NES single-worker scaled to 0):** Flink Q3
15,609,524 -> **26,487,911** windows (-0.09% vs ground truth; residual ~21k
windows, clustered in early Jan 2021, not investigated). Zero duplicates, 26,487,431
keys shared with NES. Fix is uncommitted in Q3TumblingWindowMapSPS30.java (with a
`eventTimestamp(String)` helper equal to SensorReadingParser's field; verified
in jshell); Q4/Q5 NOT yet fixed. Run dir /tmp/claude-q3-flink-fixed (ephemeral).

**Latency consequence:** run.sh summary for Flink Q3 went p50 6.2 s / mean 9.6 s
(broken) -> p50 39.1 s / mean 37.5 s (fixed): windows now wait for the slowest
partition instead of dropping its records. Archived Flink Q3 latency (and to a
lesser degree Q4/Q5) is therefore biased LOW. Not yet analysed with
analyze_all_results.py / burst-baseline split; NES-Single Q3 p50 is ~0.3 s for
comparison. Any F-Static/F-Auto Q3-Q5 number in the thesis needs a rerun with
the fix before citing.

**Q2 was wrong on two independent, mutually masking counts.** Flink's
`Q2CoarseParticleDominanceFilterSPS30.java` keeps `P0/P1 < 0.9`; the NES query
kept `p2/p1 > 0.9` — a different numerator column (CSV field 8 vs 9) AND the
complementary comparison. After the fix NES emits 7,034,769 against Flink's
7,034,991 — 0.003% apart. **Every Q2 number describing a run predating the fix
on its own branch (see below) is a different query; do not cite it and do not
compare it.**

**The fix did not land on all three NebulaStreamBenchmarking branches at
once — check the branch, not just the date, before trusting a Q2 number.**
It was applied three separate times, and each one only fixed that branch's own
copy of the query file(s):
- `k8s_multiquery` — commit `0921f48` (2026-09-09 17:33), both `queries/` and
  `queries/multiquery/`. This is the original fix; the commit message's claim
  that "the multiquery copy carried the same predicate and is fixed with it"
  is true only for *this* branch's multiquery copy.
- `k8s_distributed` — commit `f4f221a` (2026-09-10 16:02), "Carry the Q2
  predicate fix into the distributed topology." Independent commit, same
  change, applied a day later.
- `k8s` (single-worker) — was missed by both of the above and ran the broken
  predicate until fixed here in commit `c0f8f75` (2026-09-29), covering both
  `queries/Q2CoarseParticleDominanceFilterSPS30.yaml` and
  `queries/multiquery/Q2CoarseParticleDominanceFilterSPS30.yaml` on that
  branch. Confirmed via `git branch --all --contains <hash>` that neither
  `0921f48` nor `f4f221a` is an ancestor of `k8s` — this was a real gap, not
  a stale check.

Column mapping, confirmed against the dataset header
`sensor_id,sensor_type,location,lat,lon,timestamp,P1,P4,P2,P0,N10,N4,N25,N1,N05,TS`:
Flink's SPS30Parser reads P1 from field 6 and P0 from field 9; the NES logical
schema names those same fields `p1` and `p0`.

**Superseded 2026-10-28:** the older paragraph here called the Q3 gap unexplained and the
late-drop hypothesis "disproven" — both wrong, see the 2026-10-28 section above.

Selectivity of `p0/p1 < 0.9` over the full 2023 dataset (38.8M rows) is 25.84%;
over one month it is 45%. Selectivity varies enough across the dataset that a
single month is a bad reference — see [[empirical-findings]] on Q1's 29.95% ->
8.94% swing between two windows of one run.
