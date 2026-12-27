---
name: nes-benchmark-results-invalid
description: "All NES results predating 2026-07-30 are invalid (three root causes); the first fully valid suite landed 2026-08-22"
metadata: 
  node_type: memory
  type: project
  originSessionId: 83be4fba-0f3a-417a-84d1-ce90bec05092
  modified: 2026-08-03T13:07:59.139Z
---

Every benchmark run in this repo recorded before 2026-07-30 is unusable for the
thesis, for three independent reasons found on 2026-07-30:

1. **Wrong column parsed.** The analysis scripts read a payload field as the
   latency, so every published mean/percentile was a distribution over sensor
   readings. Real latencies are 3–20x the reported ones and the headline
   conclusion (complex windows cost 14.6x over stateless) inverts — output
   volume, not operator complexity, orders the queries.
2. **`data_rate` was inert.** The generator sets `buckets = data_rate`, making
   per-bucket tuple counts constant in `data_rate`. The "quarter dataset 7.57M"
   and "half dataset 15.57M" suites are replicates of one configuration.
   Separately, `run.sh` never applied `NebulaDatagenConfig.yaml`, so all ten
   recorded runs used a stale in-cluster ConfigMap (`data_rate: 15132506`).
3. **~180s of a 600s window.** The burst schedule emits nothing for the last
   40% of every 300s period: `silent = 1 - distribution - (1 - fraction)`.

Causes 1 and the ConfigMap half of 2 are fixed. Cause 3 and the `buckets`
half of 2 were **deliberately not fixed by patching the generator asymmetrically**:
`infra/datagen_parallel` is shared with `luftdaten-flink` and both checkouts
sit at the same commit, so patching the generator on one side only would
invalidate the Flink-vs-NES comparison. The harness predicted and recorded
the silent tail instead (see [[flink-nes-harness-parity]]).

A real, symmetric fix for cause 3 landed in the submodule itself (commit
`934756f`, `spread_even()`/`spread_baseline_enabled()`, opt-in via
`DATAGEN_SPREAD_BASELINE=1`) — but it only got wired into
`luftdaten-flink/k8s/DatagenJob.yaml`'s env block, not
`k8s/NebulaDatagenJob.yaml`'s, so it silently never activated on the NES side.
Fixed 2026-08-03 by adding the missing env entry. **Every NES run recorded
before this fix, including the whole `..._DATAGEN_SPREAD_BASELINE=1_20260803_115606`
suite analyzed the same day, still has the ~30% silent-tail coverage problem**
— that suite's directory name is just a `--config-name` label and does not
mean the flag was live in the pod. Re-run to get a suite with the real fix
active.

The old `benchmark_results/` was cleared by the user on 2026-08-01. First valid
post-clear suite landed 2026-08-03: `datarate_15132506_period_300000_duration_600_kafka_8p_DATAGEN_SPREAD_BASELINE=1_20260803_115606`
(commit 717b52f, clean). 4/5 queries completed cleanly (Q1, Q3, Q4, Q5 — coverage
26-35%, consistent with the two-period 120s/period silent tail, not a new bug).
Q2CoarseParticleDominanceFilterSPS30 is marked FAILED in SUITE_MANIFEST.md
because `run.sh` exited non-zero during post-run bookkeeping — no
`run_metadata/`, `config_snapshot/`, or `latency_plot_*.png` were written and
`latency_output.log` was never gzipped — but the underlying data collection
finished fine (723MB log, 13.3M samples, 75,787 tuples/s, the suite's highest
throughput). The failure point wasn't isolated past `kubectl cp` of the
latency log (line ~674) and before line ~748 (metadata JSON write) in `run.sh`;
`topic_end_offsets`/`consumer_lag` were ruled out (no `pipefail`, so their
awk pipelines can't trip `set -e`). Q2's latency numbers look usable but its
run is missing the git-commit/drain/final-lag provenance the other four have.

**2026-08-22: the first fully valid suite exists.**
`benchmark_results/nes_3worker_union_sensorsplit_20260822_194820` (commit
`af5d63a`, clean tree) — all 5/5 queries ok, each covering ~590s of the 600s
load, drained, no dataset wrap, 0 worker restarts. This is the first suite
without cause 3: coverage is ~99%, not the 26-35% every earlier suite had. It
is NOT comparable to the archived Kafka-era suites without stating the
topology change and the 99.92% load — see [[nes-3worker-distributed-topology]].
Caveat: run with `--no-pattern`, so it has no `burst_pattern.png`.

**Why:** These are conclusions from a cross-cutting investigation, not visible
from any single file, and the archived result directories still contain the bad
data alongside the corrected reports.

**How to apply:** Never quote a number from a run whose `run_metadata.json` has
`latency_coverage_percent` below 90. Treat `BENCHMARK_ANALYSIS_REPORT.md` (rewritten
2026-07-30) as the record of what was retracted and why.

Related: [[work-autonomously-no-narration]], [[nes-3worker-distributed-topology]]
