---
name: thesis-runs
description: "The four thesis experiment dirs (F-Static, F-Auto, NES-Single, NES-Dist) after the 2026-10-12 rename, what each was, and which archived runs are junk"
metadata:
  node_type: memory
  type: project
  originSessionId: c8062a97-af1a-4563-8c1c-63af5c441f5e
  modified: 2026-10-28T18:36:27.036Z
---

Renamed 2026-10-12 at the user's request; a symlink with the old name points at each, so old paths and MANIFEST.sha256 still resolve. Full mapping + junk list: `benchmark_results/THESIS_RUNS.md` in both repos.

- `luftdaten-flink/benchmark_results/F-Static` = auto_off fixedkeys_q3wm_20260902_175109
- `luftdaten-flink/benchmark_results/F-Auto` = auto_on fixedkeys_q3wm_20260828_004129
- **2026-10-28: Q3-Q5 in BOTH Flink suites replaced** by reruns with the watermark fix
  (4787c42; F-Static at 65ceaf7, F-Auto at 16a8cf3, configs byte-identical to the
  original snapshots except entryClass). Originals in
  `_superseded/F-{Static,Auto}_Q3-Q5_watermark-after-source_*`. New counts: F-Static
  Q3 26,479,787 / Q4 618,912 / Q5 86,275 (match NES within 0.2%); F-Auto 25,842,190 /
  664,086 / 97,990 (restart reprocessing -> dupes/losses, expected). Q1/Q2 untouched
  (original commits) -> each suite now mixes two commits. figures/ & figures_v2/ in
  both suites are stale for Q3-Q5.
- `NebulaStreamBenchmarking/benchmark_results/NES-Single` = datarate_..._20260827_224839 (Q2/Q3/Q4 are documented reruns); supplement `NES-Single_fresh-worker_Q3-Q5` (= workerrestart_20260909_145115) for Q3/Q5 memory ([[nes-worker-pod-reuse]])
- `NES-Dist` = **replaced 2026-10-13** by a cold-worker full rerun
  (`NES-Dist_cold_worker_rerun_20261013_104038`, same 12 CPU / 3x4000m budget,
  `RESTART_WORKER_BETWEEN_QUERIES=true`). All 5 queries now run natively with
  the correct Q2 predicate -- no swap-in, no warm-heap memory caveat for
  Q4/Q5 (the old fullres run had both: Q2 was swapped in from thirdres, and
  Q4/Q5 memory was warm-heap-contaminated same as NES-Single originally was).
  Record counts/latency agree with the old run within 0.2%. The superseded
  2026-09-05 fullres run is archived at
  `_superseded/NES-Dist_warm_heap_Q4Q5_20260905_205219/`.
  The Q3 "1.62x vs Flink" gap was a FLINK bug (late records dropped), resolved
  2026-10-28 -- NES-Dist Q3 matches the dataset ground truth ([[nes-flink-query-parity]]).
  Per-burst latency: `NES-Dist/latency_per_burst.txt`.

**Why:** the user cites these four by name in the thesis; earlier drafts mixed in invalid runs (wrong-predicate Q2, misspelled-autoscaler-key suite).
**How to apply:** cite only these dirs; render_thesis_figures.py needs `--suite NES-Dist` (its default glob is datarate_*, which reaches the others via the old-name symlinks). Concurrent-mode runs are a separate comparison ([[flink-multiquery-mode]]).
