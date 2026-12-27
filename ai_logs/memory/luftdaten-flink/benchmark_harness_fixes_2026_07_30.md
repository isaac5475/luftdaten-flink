---
name: benchmark-harness-fixes-2026-07-30
description: "What was found wrong with the Flink benchmark harness on 2026-07-30, what was changed, and which archived results are invalid"
metadata: 
  node_type: memory
  type: project
  modified: 2026-07-30T21:17:31.593Z
  originSessionId: 661bac23-ee13-4a7e-a2ec-8b62aa5f8392
---

Full write-up lives in the repo at `SUPERVISOR_REPORT.md` (keep it as the canonical document).
This note is the index of what changed and what must not be trusted.

**Results that are INVALID and need re-running**
- Every autoscaler-ON run: `upgradeMode: stateless` + `OffsetsInitializer.earliest()` restarted
  the source from offset 0 on every rescale. Q1 ON emitted 11,404,973 sink records vs 7,343,897
  OFF (+55 % duplicates); p50 190,881 ms vs 1,711 ms. Fixed by
  `BenchmarkKafkaSource` (committedOffsets(EARLIEST), env `KAFKA_STARTING_OFFSETS=earliest`
  restores the old behaviour). Window state is still lost on rescale under `stateless`.
- `Q4SlidingWindowFilterSPS30` of the half-rate autoscaler-ON suite: log was 92 % NUL bytes with
  Q3's data after the hole (two rtracker pods sharing a hostPath through a RollingUpdate).
  Quarantined as `.CORRUPT`. Fixed by `strategy: Recreate` + `emptyDir` + a single-pod barrier.
- Anything taken from the old `analyze_all_results.py`: it parsed `parts[2]` as the latency, so
  0 of 29,636,790 lines yielded a value and it printed "No results found". The example latency
  table that used to be in `BENCHMARKING_GUIDE.md` could not have come from the tool.

**Numbers worth quoting (measured, verified)**
- Rescale cost: mean **68.9 s** of job downtime (n=23, 62–75 s); **969 s over 16 rescales** =
  21–33 % of each observation window.
- Autoscaler input metric broken: 15 of 26 ScalingReports report Target data rate ≤ 172 rec/s
  (7 exactly 0.00) against 50–130 k/s of real ingest → it scaled DOWN mid-burst. Report as a
  metric failure, not a policy failure.
- Sink pinned at parallelism 1 in **all 20** archived `parallelism_*.csv` (`writeToSocket`).
- Reported consumer lag is a 30 s checkpoint-commit sawtooth stepping ~4.8 M records; use the
  source's `pendingRecords` (now collected) for real backlog.
- Suite wall clock 4114 s for 3300 s of window, only 2400 s of it carrying data. Flink
  apply→RUNNING = 60.2 s (JM 45.3 + TM 15.3).

**Environment gotchas found**
- `minikube start --cpus=12 --memory=12g` is silently ignored on an existing cluster: the
  container has NO cpu limit, a 32 GiB memory cgroup, and the node advertises 48 CPU / 1.5 TB to
  the scheduler. The "12 CPU / 12 GB node" was never in force. See [[environment-gotchas]].
- **`bc` is not installed on this host** — run.sh used to pipe its metadata arithmetic through
  it, producing invalid JSON. All arithmetic is awk now.
- rtracker round-trips every tuple through a flushed disk write on its single receive thread
  (the spool file is not optional — it feeds the latency queue), and `print_to_terminal: true`
  added 1.3–1.8 GB of container log per query. Now `false`.

**Harness changes (all in the repo, uncommitted as of writing)**
- `run.sh`: window anchored to the first record in Kafka; adaptive stop on latency-log stability;
  parallel prep; `--skip-infra` / `--run-dir`; timeouts on every previously unbounded wait;
  rich metadata + `config_snapshot/`; datagen log captured; delivered-vs-configured reconciliation.
- `run_all_queries.sh`: per-query result dirs (no more `find -newer` sweeps), one-time setup,
  `--isolate` (scales NebulaStream pods to 0), completion gate, suite manifest + sha256, refuses
  a dirty tree without `--allow-dirty`.
- New `utils/flink_metrics_logging.sh` + `utils/flink_metrics_poll.py`: parallelism,
  busy/backpressure/idle, records in/out, pendingRecords, checkpoints — from ONE long-lived
  port-forward. Supersedes `utils/parallelism_logging.sh`.
- `analyze_all_results.py` and `plot_benchmark_timeline.py` rewritten (per-phase latency,
  input-rate curve from Kafka high-watermarks, gz support, gaps drawn as gaps).
- New `tidy_benchmark_results.py`: archive normalised to `<Mrec>_<autoscaler>_<date>` names with
  symlinks at the old names, `MEASURED.md` per run, `INDEX.md`, sha256 manifests, gzip
  (12 GB → 2.5 GB).

**Why:** these are the corrections that make the thesis' Flink numbers defensible; several of
them invalidate results that were already being quoted.
**How to apply:** before quoting any archived Flink number, check the run's `MEASURED.md` and
whether it is autoscaler-ON (invalid). See [[datagen-burst-semantics]], [[empirical-findings]].

## 2026-09-06 — latency phase attribution was wrong (affects EVERY archived report)

`analyze_all_results.py` `latency_by_phase` classified each latency sample by its **sink**
time against the input rate at that wall-clock second, so burst backlog draining out was
labelled `baseline`. Fixed in commit `4e3d998` to classify by **production** time
(`recv - latency`; latency is measured from `datagenTimestamp`).

Effect on the auto_off `..._20260902_175109` suite — baseline p95, ms:

| | Q1 | Q2 | Q3 | Q4 | Q5 |
|---|---|---|---|---|---|
| sink time (old, WRONG) | 20,853 | 105 | 15,694 | 328 | 326 |
| production time (fixed) | 3,100 | 106 | 588 | 327 | 325 |
| production time, 30s recovery excluded | 103 | 103 | 296 | 324 | 323 |

Severity tracked backlog size: Q1 (peak 1.48M) and Q3 (1.33M) were inflated 7x and 27x;
Q2/Q4/Q5 (115k/500k/21k) moved ~1%.

**How to apply:** any `analyze_all_results_report` generated before 2026-09-06 has inflated
baseline percentiles for backlog-building queries — regenerate, never compare old against
new. Three distinct quantities now exist and must be labelled: burst (includes the drain it
caused), baseline (includes records offered at baseline rate that queued behind a burst),
and steady state (baseline with the ~30s post-burst recovery window excluded). The residual
3,100ms for Q1 is a real phenomenon, not leftover error.

Evidence figure: `analysis/plot_baseline_contamination.py` -> `plots/baseline_contamination.pdf`.
See also [[empirical-findings]] finding 8 (burst 1 vs burst 2 cold start), which is a
wall-clock window split and is unaffected by this change.
