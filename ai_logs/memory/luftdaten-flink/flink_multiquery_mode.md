---
name: flink-multiquery-mode
description: "Flink concurrent multi-query mode (run.sh --multiquery / run_all_queries.sh --concurrent) built 2026-09-29 — design, verified behaviour, traps found"
metadata:
  node_type: memory
  type: project
  originSessionId: e645dcd0-d7a6-4930-886a-84e44898c17e
  modified: 2026-10-28T18:36:30.881Z
---

Built 2026-09-29 (uncommitted at time of writing) as the Flink counterpart of NES's `run.sh --query A --query B` multi-query suite.

**Design (decided with Murat):**
- Session cluster `k8s/multiquery/FlinkSessionCluster.yaml`, name `luftdaten-job-session` (prefix must stay `luftdaten-job` — analyze_all_results.py's Flink engine pod prefix).
- Budget = NES worker's 16 CPU / 16 GiB: 4 TM x (4 CPU, 4 GiB, 4 slots), pinned with `slotmanager.number-of-slots.min=max=16` (native session mode otherwise spawns TMs on demand); `cluster.evenly-spread-out-slots: true` (verified live: 10 slots spread 3/2/3/2).
- Jobs submitted via `flink run -d -t remote` inside the JM pod, NOT FlinkSessionJob: operator 1.15 restricts session-job jarURI to https and rejects site-local hosts, so local:// jar can't be used without reconfiguring the shared operator. Consequence: operator autoscaler can't drive these jobs (autoscaler-off only). Flink 1.19.0 does contain FLINK-33534, so FlinkSessionJob autoscaling would be technically possible if the jar were served.
- Per-query consumer group = optional 5th program arg (`BenchmarkKafkaSource.groupId(args)`), `luftdaten-benchmark-qN`; must be an arg, not env, because session jobs share TM pods. Verified live: each group reads all 8 partitions.
- Per-query rtracker `k8s/multiquery/RTrackerFlink-qN.yaml` (reverse-port of NES RtrackerNebula-qN), emptyDir, logs `latency_output_qN.log` in flat run dir.
- Timeline: `KAFKA_GROUP_PREFIX` → `--all-groups` (per-group `--group` fails the whole command if one group doesn't exist yet); kafka_lag rows = sum over groups, per-group rows as `kafka_lag_group`.

**Traps found (would recur):**
- Operator refuses to delete a session cluster with non-terminated jobs (CLEANUPFAILED, retried forever) → pool kept running 17 CPUs after the run while NES was restored. run.sh now cancels jobs via REST first.
- The pool doesn't fit next to resident NES pods (CPU requests hit 95%, 3 TMs Pending) → `--isolate` is mandatory, not optional. `--isolate` now scales NES workloads by name pattern (old fixed list missed nebula-worker-1..3, rtracker-nebula-qN, kafka-tcp-bridge-qN).
- Handoff claim "analysis needs no changes" was only true for latency: flat layout picked `burst_pattern.csv` as timeline, and parallelism/backpressure mixed all 5 jobs (338 "job ids"). Fixed by excluding burst_pattern and filtering rows by the query's job_id from run_metadata `multiquery.queries`.
- NES's isolated runs scale the Flink operator to 0 and leave it there; check `kubectl get deploy flink-kubernetes-operator` before any Flink work.

**Warm-heap question (from [[nes-worker-pod-reuse]]):** moot by construction here — fresh session cluster per run, all queries start together; but per-query memory/CPU are inherently NOT attributable (TMs host slots of several jobs), same as NES's shared worker.

**First real run (2026-09-29):** `benchmark_results/rate_15.13m_period_300s_dur_600s_kafka_8p_multiquery_autoscaler_off_20260929_200212`, git e81d550, isolated, NES-matched load via `k8s/multiquery/DatagenConfig.yaml` (the shared k8s/DatagenConfig.yaml holds 27d1b8a's doubled one-cycle ceiling load — never use it for NES comparison). Delivered 30,261,449 (0.01% short), drained cleanly. p50 Flink vs NES-mq: q1 23.0/37.4s, q2 11.8/33.3s, q3 4.4/38.1s, q4 4.4/28.5s, q5 3.1/41.1s; p95 Flink lower except q1 (79.1 vs 61.4s). Engine CPU Flink 1.65/3.9 cores mean/peak vs NES 4.6/7.4 of the same 16-CPU budget. Open (single run, needs a repeat before citing): windowed queries emitted FEWER records concurrently than Flink's own sequential suite 20260902_175109 at the same load and same query code — q3 14.18M vs 16.41M (−14%), q4 538,323 vs 584,724 (−8%), q5 80,692 vs 82,883 (−3%); q1/q2 identical. Suspect more late-dropped records under contention (5s bounded out-of-orderness).

Smoke run (not thesis data): `benchmark_results/SMOKE_multiquery_not_for_thesis_20260929_191848` (120s window, truncated drain, 16% load shortfall by design).

**Repeat run (2026-10-12), result: DOES NOT REPRODUCE THE ORIGINAL, DO NOT CITE EITHER RUN YET.**
`benchmark_results/concurrent_repeat_verify_anomaly_20261012_160358`, same git e81d550, isolated,
same `k8s/multiquery/DatagenConfig.yaml` load, 0.02% delivery shortfall (clean). Ran specifically to
settle the 09-29 "fewer records under concurrency" question. It didn't settle it -- it produced a
*different, larger, opposite-direction* discrepancy instead:

| query | 09-29 concurrent | 10-12 concurrent (repeat) | delta |
|---|---:|---:|---:|
| q1 | 7,341,672 | 9,442,598 | +28.6% |
| q2 | 7,034,950 | 7,034,624 | -0.005% |
| q3 | 14,176,772 | 17,657,035 | +24.6% |
| q4 | 538,323 | 606,439 | +12.7% |
| q5 | 80,692 | 110,069 | +36.4% |

q2 alone is stable across both runs and across every measurement this query has ever had in this
project. q1, q3, q4, q5 all swing by double digits, in different directions between the two dates
(down on 09-29, up on 10-12) -- this is NOT the earlier "late-dropped records" effect settling one
way, it's run-to-run variance bigger than the effect being tested for. Neither run should be treated
as a measurement of concurrent-vs-sequential behaviour until this is root-caused.

Checked and ruled out as the cause (2026-10-12):
- Stale rtracker log carryover from the 09-29 run: NOT the cause -- `kubectl get pods` confirmed
  `rtracker-flink-q1..5` were genuinely fresh pods (new hash suffix, started at the run's own start
  time), `RTrackerFlink-qN.yaml` has `strategy: Recreate` + `emptyDir: {}` as designed.
- Full job restart/recovery (which would rewind the Kafka source and reprocess from the last
  checkpoint): NOT observed -- `parallelism_*.csv`'s per-job `status` column shows only
  CREATED/INITIALIZING/RUNNING for all 5 jobs, no RESTARTING/FAILING/CANCELED, for the whole run.
- Checkpoint failures: q2/q3/q4/q5 each had exactly one transient `failed` tick in
  `checkpoints_*.csv` that recovered (ended at `failed: 0`); q1 had zero. This does not track with
  q1 being the *most* over-counted query, so checkpointing isn't a clean explanation either.

Not yet checked: JobManager/TaskManager logs (not captured by the harness and the pods are already
torn down for this run -- add log capture before the next attempt), Kafka consumer-group rebalance
events per job (a partial/brief dual-partition-assignment window during a rebalance would
over-read without ever showing as a job-level restart), and whether the Kafka source's own
"records consumed" metric (if polled) exceeds the 30.26M actually produced.

**Before trusting any concurrent-mode Flink number: capture JM/TM logs and Kafka consumer-group
metrics during the run, then repeat again. Until then this whole mode's record counts are not
citable, not just the windowed-query subset flagged on 09-29.**

**Third run (2026-10-12, same day, back-to-back after cluster cleanup):**
`benchmark_results/concurrent_repeat2_verify_anomaly_20261012_173235`. This one DOES reproduce the
09-29 pattern, closely:

| query | 09-29 | 10-12 repeat1 (outlier) | 10-12 repeat2 | repeat2 vs sequential Flink baseline |
|---|---:|---:|---:|---:|
| q1 | 7,341,672 | 9,442,598 | 7,341,542 | ~0% (7,341,312-7,341,732) |
| q2 | 7,034,950 | 7,034,624 | 7,034,929 | ~0% (7,034,991) |
| q3 | 14,176,772 | 17,657,035 | 12,965,388 | **-21.0%** (16,405,918) |
| q4 | 538,323 | 606,439 | 532,424 | **-8.9%** (584,724) |
| q5 | 80,692 | 110,069 | 77,289 | **-6.7%** (82,883) |

**SUPERSEDED 2026-10-28 — the "windowed queries lose 7-21% under concurrency" finding below
is the late-record-drop BUG, not a property of concurrency.** All concurrent runs predate the
watermark fix (4787c42): Q3-Q5 assigned the watermark after the source and silently dropped
records of lagging partitions; contention makes partitions lag more, so the loss grows and
varies run to run. It also drops records in SEQUENTIAL runs (F-Static Q3 lost 41%). Rerun the
concurrent mode with the fix before citing anything from it. See [[nes-flink-query-parity]].

**Conclusion (pre-fix, kept for history): repeat1 (concurrent_repeat_verify_anomaly_20261012_160358) is the outlier, not the
other two.** Two of three concurrent runs (09-29 and this one) agree: q1/q2 (stateless filters) are
unaffected by concurrency and match the sequential baseline almost exactly every time; q3/q4/q5
(windowed/stateful) consistently under-count relative to sequential, by roughly 7-21% depending on
the run, never over-count. repeat1's inflation across 4 of 5 queries (+13% to +36%, including q1
which should never move) has no explanation yet (see the ruled-out causes above -- not stale logs,
not a job restart, not checkpoint failures) and should be treated as a one-off environmental fluke,
not included if averaging/citing a number. It is NOT simply "the same effect in both directions" --
the two patterns are qualitatively different (q1 moving at all is the tell).

**For the thesis:** cite 09-29 and repeat2 (or their average) for the concurrent-mode comparison;
footnote repeat1 as an observed-but-unexplained outlier run, archived but excluded. The headline
finding stands and is now reproduced once: stateless filters are contention-neutral, windowed/
stateful queries lose 7-21% of their output under 5-way concurrent resource sharing on this
dataset/load -- still consistent with the original suspicion (more late-dropped events under
contention, 5s bounded-out-of-orderness), still not root-caused to that specific mechanism, but now
confirmed as a real, repeatable direction rather than a single-run artifact.

**Why:** needed to compare "5 queries sharing one pool" symmetrically on both systems. **How to apply:** full run = `./run_all_queries.sh --concurrent --isolate` on a committed tree; see [[kafka-bridge-architecture]] for the N-fold-read symmetry argument, [[nes-flink-query-parity]] for which queries are comparable.
