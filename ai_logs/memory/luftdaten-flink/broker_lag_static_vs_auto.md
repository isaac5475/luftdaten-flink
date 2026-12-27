---
name: broker-lag-static-vs-auto
description: F-Static broker-lag peaks (2026-11-16) are 2.9-6.1M, mostly the 30s commit sawtooth; like-for-like with F-Auto only above ~4.5M; 20260801 Q1 "burst 3" is a split burst
metadata:
  type: project
---

Computed 2026-11-16 with analyze_all_results functions (load_input_curve full polls, classify_phases/burst_windows, backlog_by_burst); F-Auto numbers reproduce analyze_all_results_report_v2 exactly. Script: scratchpad broker_peaks.py (not in repo).

F-Static broker peak b1/b2: Q1 4.43M/4.36M, Q2 3.21M/3.47M, Q3 6.14M/5.82M, Q4 3.60M/3.80M, Q5 3.72M/2.93M. vs pendingRecords ratio 1.4x (Q3) to 478x (Q4 b2). Checkpoint interval 30s everywhere -> uncommitted records up to ~30s x 100-150k/s = 3-4.5M ride on top of real backlog. So broker lag below ~4.5M during a burst says nothing about backlog. Only F-Static Q3 and F-Auto restart-coincident peaks (Q1 b1, Q3 b1/b2, Q4 b2, Q5 b2) exceed that floor.

Lag polls: 0 NA in all 10 runs, cadence ~8.5s (5s sleep + JVM; TS stamped BEFORE the describe call), not 2s. Lag < pendingRecords only twice in F-Static (Q3, -266k/-158k during drain; pendingRecords refreshes ~10s) = jitter.

20260801 auto_on Q1 "burst 3": a 13.8s poll gap linear-interpolated the rate to 72.7k/s < 1.5x mean for 4s, splitting burst 2 into [300,327]+[331,387]. Job was down 294-389s (rescale), so 11.25M is real committed-lag backlog; 5.31M is partial pendingRecords (~2/4 subtasks) after the restart. See [[pending-records-subtask-cache]], [[thesis-runs]].
