---
name: nes-worker-pod-reuse
description: "NebulaStream suites reused one worker process across queries until 2026-09-09, making per-query memory meaningless"
metadata:
  type: project
---

`RESTART_WORKER_BETWEEN_QUERIES` defaulted to **false**, so a suite ran all its
queries against one long-lived `nebula-worker` Deployment and each query started
on the previous query's heap. rtracker had always been restarted per query (for
a clean latency log); the worker, which holds far more state, was the one left
opt-in.

In suite `datarate_..._DATAGEN_SPREAD_BASELINE=1_20260827_224839` one pod
(`nebula-worker-564559f5c6-gl94p`) served Q1, Q2, Q5, Q3 in that order.
Corrected peaks, from re-runs on fresh pods 2026-09-09:

| Q | warm (wrong) | fresh (correct) |
|---|---|---|
| Q1 | 1,078 | 1,078 (was already fresh) |
| Q2 | 1,063 | 1,080 (coincidentally close) |
| Q3 | 943 | **349** |
| Q4 | 258 | 258 (was already fresh) |
| Q5 | 882 | **256** |

So NES worker memory spreads **4.2x** across queries, not the 329% I first
reported off the contaminated suite. Two clusters: Q1/Q2 ~1,080 Mi and
Q3/Q4/Q5 ~256-349. Q2 and Q3 emit nearly the same volume (26.7M vs 26.5M in the
pre-parity runs) yet differ 3x in memory, so output volume does not explain it.

**CPU is a rate and does not accumulate, so it was never affected** — which is
why this survived several suites unnoticed.

Fixes: NebulaStreamBenchmarking `a66a0cb` (default true; record
`nebula_worker_pod`, `nebula_worker_pod_start`, and the effective flag in
run_metadata) and `a2e6cb5` (`run_all_queries.sh` sourced `.env` over the
caller's exported override, so `RESTART_WORKER_BETWEEN_QUERIES=true ./run_all_queries.sh`
silently did nothing). luftdaten-flink `e2c14fd` makes the analysis refuse to
attribute memory to a query that started warm.

**`nebula_worker_restart_count` cannot detect this** — it stays 0 precisely
because the container never restarted, it just kept running. Compare pod
identity, or the first memory sample against the peak: a fresh process starts
well below its plateau (measured 0.13-0.63), a warm one at it (0.93-1.00).
Flink is NOT affected: its TaskManager name is a stable ordinal that a genuinely
new pod reuses, and 4 of 5 queries demonstrably start fresh.
