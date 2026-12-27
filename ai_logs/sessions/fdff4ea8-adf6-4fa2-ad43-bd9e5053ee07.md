# Claude Code session fdff4ea8-adf6-4fa2-ad43-bd9e5053ee07

2026-11-16T19:48:16.946Z → 2026-11-16T19:51:01.840Z

Rendered from `fdff4ea8-adf6-4fa2-ad43-bd9e5053ee07.jsonl.gz` by render_transcripts.py; tool results cut to 3,000 characters.

## User — 2026-11-16T19:48:16.946Z



<pasted_content id="22c2">
Task: like-for-like peak backlog comparison between F-Static and F-Auto using Kafka broker lag.

Context:
- Each run writes a timeline CSV with rows of event_type=kafka_lag
  (columns: timestamp,event_type,partition,current_offset,log_end_offset,lag,detail),
  polled every ~2 s via kafka-consumer-groups.sh. Rows with NA are gaps (exec timeout).
- F-Auto peak backlog in the thesis is already computed from broker lag
  (summed over partitions per poll), e.g. Q1 burst-1 ≈ 7.11M (suite fixedkeys 20260828).
- F-Static peak backlog in the thesis currently comes from Flink's source pendingRecords metric
  (Q1: 1,483,547 / 551,209; Q2: 26,706 / 115,283; Q3: 4,331,342 / 3,756,398;
   Q4: ≥15,486 / 7,947; Q5: ≥672,480 / 67,198), which is NOT comparable.

Do:
1. Locate the F-Static (autoscaler off) run directories for Q1–Q5 that the thesis uses, and the
   F-Auto runs from suite 20260828. Reuse the existing analysis code (analyze_all_results_report_v2
   and whatever computed the F-Auto broker-lag peaks) rather than writing a new method, so both
   setups use exactly the same computation: sum lag over all partitions per poll timestamp,
   skip polls where any partition is NA, phases assigned the same way as for F-Auto.
2. For each query and each burst, report for F-Static: peak broker lag, time of peak,
   recovery time (to 10% of peak, same definition as elsewhere), and next to it the existing
   pendingRecords peak, plus the ratio broker-lag-peak / pendingRecords-peak.
3. Put the matching F-Auto broker-lag peaks and recovery times in the same table.
4. Sanity checks: verify that in F-Static the broker lag never drops below pendingRecords
   by more than poll jitter (it should be an upper bound); report the number of NA polls per run;
   state the checkpoint interval actually configured.
5. Also explain the odd "burst 3" seen in suite 20260801 Q1 (5.31M → 11.25M): is it a phase
   misclassification, a restart, or real lag?
6. Output: a markdown table (F-Static pendingRecords | F-Static broker lag | F-Auto broker lag,
   per query and burst) plus a short note on any discrepancies. Do not modify thesis text.
</pasted_content id="22c2">


**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/.claude/projects/-home-mzaydullin-luftdaten-flink/memory/ && cat thesis_runs.md pending_records_subtask_cache.md benchmark_harness_fixes_2026_07_30.md datagen_burst_semantics.md | head -200",
 "description": "Read relevant memory notes"
}
```

<details><summary>Tool result</summary>

```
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
---
name: pending-records-subtask-cache
description: F-Auto pendingRecords covers only source subtasks 0-1 after a source scale-up (poller caches metric ids forever) — under-reports backlog
... [11,802 more characters in the JSONL]
```

</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink/benchmark_results; ls -la | head -50; ls -la F-Static/ F-Auto/; cat THESIS_RUNS.md | head -80",
 "description": "List thesis run dirs"
}
```

<details><summary>Tool result</summary>

```
total 12
drwxr-xr-x 1 mzaydullin users 1420 Oct 28 19:34 .
drwxr-xr-x 1 mzaydullin users 1496 Oct 31 15:45 ..
drwxr-xr-x 1 mzaydullin users  648 Oct 31 15:58 F-Auto
drwxr-xr-x 1 mzaydullin users  636 Oct 31 16:19 F-Static
drwxr-xr-x 1 mzaydullin users 1254 Sep 29 19:35 SMOKE_multiquery_not_for_thesis_20260929_191848
-rw-r--r-- 1 mzaydullin users 3232 Oct 28 20:10 THESIS_RUNS.md
drwxr-xr-x 1 mzaydullin users  464 Oct 31 15:54 _superseded
drwxr-xr-x 1 mzaydullin users 1254 Oct 12 17:52 concurrent_repeat2_verify_anomaly_20261012_173235
drwxr-xr-x 1 mzaydullin users 1254 Oct 12 16:27 concurrent_repeat_verify_anomaly_20261012_160358
drwxr-xr-x 1 mzaydullin users  534 Oct 12 21:08 datarate_15132506_period_300000_duration_600_auto_off_kafka_8p_DATAGEN_SPREAD_BASELINE=1_20260801_215720
lrwxrwxrwx 1 mzaydullin users    8 Oct 12 23:02 datarate_15132506_period_300000_duration_600_auto_off_kafka_8p_DATAGEN_SPREAD_BASELINE=1_fixedkeys_q3wm_20260902_175109 -> F-Static
drwxr-xr-x 1 mzaydullin users  646 Oct 12 22:33 datarate_15132506_period_300000_duration_600_auto_on_kafka_8p_DATAGEN_SPREAD_BASELINE=1_20260801_194510
lrwxrwxrwx 1 mzaydullin users    6 Oct 12 23:02 datarate_15132506_period_300000_duration_600_auto_on_kafka_8p_DATAGEN_SPREAD_BASELINE=1_fixedkeys_q3wm_20260828_004129 -> F-Auto
drwxr-xr-x 1 mzaydullin users 1302 Sep 29 20:31 rate_15.13m_period_300s_dur_600s_kafka_8p_multiquery_autoscaler_off_20260929_200212
F-Auto/:
total 5728
drwxr-xr-x 1 mzaydullin users     648 Oct 31 15:58 .
drwxr-xr-x 1 mzaydullin users    1420 Oct 28 19:34 ..
-rw-r--r-- 1 mzaydullin users   14942 Oct 31 15:58 MANIFEST.sha256
drwxr-xr-x 1 mzaydullin users     704 Aug 28 01:00 Q1AQIHazardLevelStatelessFilterSPS30
drwxr-xr-x 1 mzaydullin users     704 Aug 28 01:16 Q2CoarseParticleDominanceFilterSPS30
drwxr-xr-x 1 mzaydullin users     680 Oct 28 19:05 Q3TumblingWindowMapSPS30
drwxr-xr-x 1 mzaydullin users     684 Oct 28 19:19 Q4SlidingWindowFilterSPS30
drwxr-xr-x 1 mzaydullin users     704 Oct 28 19:34 Q5SlidingWindowExtendedAverageFilter
-rw-r--r-- 1 mzaydullin users    3409 Oct 28 20:10 SUITE_MANIFEST.md
-rw-r--r-- 1 mzaydullin users   10443 Oct 31 15:58 analyze_all_results_report_v2
-rw-r--r-- 1 mzaydullin users   56488 Oct 31 15:58 analyze_all_results_v2.json
-rw-r--r-- 1 mzaydullin users 5687863 Aug 28 00:52 burst_pattern.csv
-rw-r--r-- 1 mzaydullin users   82862 Aug 28 00:52 burst_pattern.png
drwxr-xr-x 1 mzaydullin users     350 Oct 12 21:08 figures
drwxr-xr-x 1 mzaydullin users     386 Oct 28 20:09 figures_v2
drwxr-xr-x 1 mzaydullin users     336 Oct 28 23:17 rerun_20261028_watermarkfix

F-Static/:
total 5716
drwxr-xr-x 1 mzaydullin users     636 Oct 31 16:19 .
drwxr-xr-x 1 mzaydullin users    1420 Oct 28 19:34 ..
-rw-r--r-- 1 mzaydullin users   16022 Oct 31 16:19 MANIFEST.sha256
drwxr-xr-x 1 mzaydullin users     704 Sep  2 18:08 Q1AQIHazardLevelStatelessFilterSPS30
drwxr-xr-x 1 mzaydullin users     704 Sep  2 18:24 Q2CoarseParticleDominanceFilterSPS30
drwxr-xr-x 1 mzayd
... [4,012 more characters in the JSONL]
```

</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink/benchmark_results; cat F-Auto/analyze_all_results_report_v2; echo ======; cat F-Static/analyze_all_results_report; ls F-Static/Q1*/ F-Static/rerun_20261028_watermarkfix F-Auto/rerun_20261028_watermarkfix",
 "description": "Read existing analysis reports"
}
```

<details><summary>Tool result</summary>

```
============================================================================================================
RUN: F-Auto
============================================================================================================
  autoscaler=True  entry_parallelism=2  data_rate=15132506/period  period=300000ms  duration=600s  git=c6fe88a3

DATA COVERAGE
  query                                         MB     records   span_s  popul_s  empty_s  largest gap
  Q1AQIHazardLevelStatelessFilterSPS30         101     7617604    599.0      530       69          71s
  Q2CoarseParticleDominanceFilterSPS30          81     7602783    599.0      476      123          63s
  Q3TumblingWindowMapSPS30                     118    25842190    769.3      430      339          92s
  Q4SlidingWindowFilterSPS30                     5      664086    608.1      464      144          66s
  Q5SlidingWindowExtendedAverageFilter           2       97990    607.6      436      172          69s
  rerun_20261028_watermarkfix                                   (no data)

LATENCY over the whole file (ms)
  query                                           p50        p90        p95        p99          max       mean
  Q1AQIHazardLevelStatelessFilterSPS30         5455.0    91280.0    94402.0    99332.0     103453.0    31058.7
  Q2CoarseParticleDominanceFilterSPS30          346.0    60067.0    87936.0    93684.0      94792.0    12665.4
  Q3TumblingWindowMapSPS30                   125729.0   313991.0   351905.0   375333.0     382012.0   146614.3
  Q4SlidingWindowFilterSPS30                   1057.5    77580.0    88368.0    91572.0      91958.0    21487.7
  Q5SlidingWindowExtendedAverageFilter        11193.0    95783.0    97722.0    98511.0      98948.0    40024.1

LATENCY by input phase (ms, p50 / p95) — burst = >=1.5x design mean rate, idle = <0.2x
  phase = the input rate when the record was PRODUCED, so burst-backlog drain
  is charged to the burst that caused it, not to the baseline it drains into.
  query                                                 burst           baseline               idle              drain
  Q1AQIHazardLevelStatelessFilterSPS30            80386/96738           61/63907                  -                  -
  Q2CoarseParticleDominanceFilterSPS30              295/92880          101/79170                  -                  -
  Q3TumblingWindowMapSPS30                      182049/364982      100738/186419                  -                  -
  Q4SlidingWindowFilterSPS30                       1715/91333          479/77167                  -                  -
  Q5SlidingWindowExtendedAverageFilter            82210/98053          579/84738                  -                  -
  rerun_20261028_watermarkfix                               -                  -                  -                  -

STEADY-STATE LATENCY (ms) — baseline-produced records, excluding the first 30s
  after each burst end. Narrower than the 'baseline' column above, which also
  contains recor
... [17,435 more characters in the JSONL]
```

</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink; grep -n \"def \\|broker\\|kafka_lag\\|backlog_by_burst\\|argparse\\|add_argument\" analyze_all_results.py | head -150; git diff --stat analyze_all_results.py",
 "description": "Survey analyze_all_results.py functions"
}
```

<details><summary>Tool result</summary>

```
45:import argparse
64:def open_maybe_gzip(path):
70:def find_latency_log(query_dir):
78:def newest(pattern):
83:def find_timeline_csv(query_dir):
97:def check_nul_corruption(path, probe_bytes=4 * 1024 * 1024):
124:def load_latency(path):
187:def percentile(sorted_values, q):
199:def describe(values):
216:def coverage(recv_ms):
246:def load_input_curve(timeline_csv):
248:    log_end_offset column (the broker high watermark, which is unaffected by the
260:            if row.get("event_type") != "kafka_lag":
293:def parse_iso_epoch(text):
307:def rate_series(samples, window_s=10):
358:def classify_phases(samples, design_mean_rate, window_s=10):
382:def datagen_schedule_phases(design_mean_rate, period_s, duration_s, fraction, distribution, t0):
422:def latency_by_phase(recv_ms, lat_ms, phases):
464:def production_epoch(metadata, samples):
473:def burst_windows(phases, min_seconds=20):
494:def other_job(row, job_id):
502:def load_pending_series(path, job_id=None):
536:def pending_coverage(query_dir, job_id=None):
546:    (checked against the broker on every F-Auto restart: 0.20 for 2->8,
563:    def ratio(text):
612:def backlog_by_burst(series, windows, lead_s=15, recovered_at=0.10):
653:def steady_state_latency(recv_ms, lat_ms, phases, windows, settle_s=30):
687:def latency_recovery(recv_ms, lat_ms, windows, steady_p95, bin_s=5,
739:def load_parallelism(path, job_id=None):
794:def parse_cpu(value):
801:def parse_mem(value):
830:def engine_prefix(metadata):
836:def pod_role(pod):
844:def load_resources(path, prefix=DEFAULT_POD_PREFIX):
873:    def summarise(series):
898:def observed_engine_pods(path, prefix):
916:def load_backpressure(path, job_id=None):
944:def load_metadata(query_dir):
955:def scaling_events(timeline_csv):
974:def query_job_id(metadata, name):
985:def analyse_query(query_dir, pod_prefix=None, latency_path=None, name=None):
1055:        broker = [(s[0], s[2]) for s in samples if s[2] is not None]
1056:        if pending and cover and cover["incomplete"] and broker:
1058:            # under-reports there by an unknown, time-varying factor. The broker
1066:            result["backlog_by_burst_partial_pending"] = backlog_by_burst(pending, windows)
1067:            backlog_series = broker
1074:        result["backlog_by_burst"] = backlog_by_burst(backlog_series, windows)
1110:                "topology has no kafka_lag signal to measure a curve from)"
1141:def infer_design_mean(samples):
1156:def summarise_phase_seconds(phases):
1163:def fmt(value, spec=".1f", dash="-"):
1174:def shared_worker_pods(queries):
1226:def print_run(run_dir, queries):
1282:            print("  note: no kafka_lag signal in this topology to measure phases from — for "
1310:    if any(q.get("backlog_by_burst") for q in queries):
1312:        sources = {q.get("backlog_source") for q in queries if q.get("backlog_by_burst")}
1317:            print("  !! This run has no engine-reported pendingRecords, so the figure is broker")
1325:            print("     committed br
... [894 more characters in the JSONL]
```

</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink; sed -n 240,300p analyze_all_results.py; sed -n 355,500p analyze_all_results.py; sed -n 600,655p analyze_all_results.py; sed -n 985,1080p analyze_all_results.py",
 "description": "Read lag loading, phases, backlog code"
}
```

<details><summary>Tool result</summary>

```
    }


# ------------------------------------------------------------- input rate curve


def load_input_curve(timeline_csv):
    """Reconstruct produced-records-over-time from the per-partition
    log_end_offset column (the broker high watermark, which is unaffected by the
    consumer-commit sawtooth that makes the `lag` column jump in ~4.8M steps).

    Returns (samples, na_rate) with samples = [(epoch_s, total_offset, total_lag)].
    """
    if not timeline_csv or not os.path.exists(timeline_csv):
        return [], None
    per_ts_end = defaultdict(dict)
    per_ts_lag = defaultdict(dict)
    lag_rows = na_rows = 0
    with open(timeline_csv, newline="") as fh:
        for row in csv.DictReader(fh):
            if row.get("event_type") != "kafka_lag":
                continue
            lag_rows += 1
            part = row.get("partition")
            if not part or not part.isdigit():
                na_rows += 1
                continue
            ts = parse_iso_epoch(row.get("timestamp"))
            if ts is None:
                continue
            try:
                per_ts_end[ts][part] = int(row["log_end_offset"])
                per_ts_lag[ts][part] = int(row["lag"])
            except (ValueError, TypeError, KeyError):
                na_rows += 1
    # Only keep polls that reported EVERY partition. A poll that timed out
    # halfway (the 3s timeout was shorter than a JVM `kafka-consumer-groups.sh
    # --describe`, so 8-66% of polls were lost or partial) yields a sum over a
    # subset of partitions, which reads as the topic shrinking and then jumping
    # — and an adjacent-difference rate of hundreds of thousands per second that
    # is pure sampling artifact.
    if not per_ts_end:
        return [], (na_rows / lag_rows) if lag_rows else None
    full = max(len(v) for v in per_ts_end.values())
    samples = [
        (ts, sum(per_ts_end[ts].values()), sum(per_ts_lag.get(ts, {}).values()))
        for ts in sorted(per_ts_end)
        if len(per_ts_end[ts]) == full
    ]
    na_rate = (na_rows / lag_rows) if lag_rows else None
    return samples, na_rate


def parse_iso_epoch(text):
    """'2026-07-24T21:57:04.580Z' -> epoch seconds (float). Hand-rolled to avoid
    a pandas dependency in what is otherwise a stdlib script."""
    if not text:
        return None
    import datetime

    try:
    return out


def classify_phases(samples, design_mean_rate, window_s=10):
    """Label each second of the run by its smoothed production rate:
        burst    >= 1.5x the design mean (data_rate / period)
        baseline 0.2x .. 1.5x
        idle     < 0.2x
    The generator's schedule makes this a real distinction rather than a
    heuristic: it delivers a per-period record quota as ~30s at 3x the mean,
    ~60s at 2x, ~90s at 1x, then produces nothing until the period ends.
    """
    series = rate_series(samples, window_s=window_s)
    if not design_mean_rate or not series:
        return []
    phases = []
    for (t, rate
... [13,020 more characters in the JSONL]
```

</details>

<details><summary>Reasoning</summary>

Both suites and the shared analysis code are located, and I'm now running that same code on F-Static's broker-lag series.



</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink/benchmark_results; head -60 F-Auto/rerun_20261028_watermarkfix/analyze_per_burst_broker.py; diff F-Auto/rerun_20261028_watermarkfix/analyze_per_burst_broker.py F-Static/rerun_20261028_watermarkfix/analyze_per_burst_broker.py && echo same",
 "description": "Inspect per-burst broker analysis script"
}
```

<details><summary>Tool result</summary>

```
#!/usr/bin/env python3
"""Broker-measured burst windows (classify_phases on the Kafka lag curve), ONE pass.
usage: perburst-meas.py LABEL=QUERY_DIR ..."""
import sys, os, bisect
sys.path.insert(0, "/home/mzaydullin/luftdaten-flink")
import analyze_all_results as a
def fmt(v):
    if not v: return "no samples"
    d = a.describe(v); return f"n={d['n']:,} p50={d['p50']:.0f} p95={d['p95']:.0f} p99={d['p99']:.0f} mean={d['mean']:.1f}"
for arg in sys.argv[1:]:
    label, qdir = arg.split("=", 1)
    recv, lat, bad = a.load_latency(a.find_latency_log(qdir))
    meta = a.load_metadata(qdir); dg = meta.get("datagen", {})
    rate = dg.get("data_rate_per_period_total") or dg.get("data_rate_per_period")
    samples, _ = a.load_input_curve(a.find_timeline_csv(qdir))
    phases = a.classify_phases(samples, rate / (dg["period_ms"] / 1000.0))
    t0 = a.production_epoch(meta, samples)
    wins = a.burst_windows(phases)
    pstart = [p[0] for p in phases]; wstart = [w[0] for w in wins]
    bursts = [[] for _ in wins]; base = []
    for ms, l in zip(recv, lat):
        t = (ms - l) / 1000.0
        j = bisect.bisect_right(wstart, t) - 1
        if j >= 0 and t < wins[j][1]:
            bursts[j].append(l); continue
        i = bisect.bisect_right(pstart, t) - 1
        if 0 <= i and t <= phases[i][1] and phases[i][2] == "baseline":
            base.append(l)
    out = [f"### {label}  whole: {fmt(lat)}"]
    for j, (ws, we) in enumerate(wins, 1):
        out.append(f"  burst {j} [{ws-t0:.0f}s,{we-t0:.0f}s): {fmt(bursts[j-1])}")
    out.append(f"  baseline: {fmt(base)}")
    print("\n".join(out), flush=True)
same
```

</details>

**Tool call: Bash**

```
{
 "command": "mkdir -p /tmp/claude-10054/-home-mzaydullin-luftdaten-flink/fdff4ea8-adf6-4fa2-ad43-bd9e5053ee07/scratchpad && cat > /tmp/claude-10054/-home-mzaydullin-luftdaten-flink/fdff4ea8-adf6-4fa2-ad43-bd9e5053ee07/scratchpad/broker_peaks.py <<'EOF'\n#!/usr/bin/env python3\n\"\"\"Same computation analyze_all_results.py uses for F-Auto's [lag] peaks,\napplied to every query of a suite: broker series = summed lag per full poll,\nwindows = burst_windows(classify_phases(log_end_offset curve)), backlog_by_burst.\nAlso emits the pendingRecords peaks, NA counts and a lag-vs-pending check.\"\"\"\nimport sys, os, csv, json, bisect\nsys.path.insert(0, \"/home/mzaydullin/luftdaten-flink\")\nimport analyze_all_results as a\n\ndef na_polls(timeline):\n    ts_all, ts_na, rows, na = set(), set(), 0, 0\n    with open(timeline, newline=\"\") as fh:\n        for r in csv.DictReader(fh):\n            if r.get(\"event_type\") != \"kafka_lag\": continue\n            rows += 1; ts_all.add(r[\"timestamp\"])\n            p = r.get(\"partition\")\n            if not p or not p.isdigit() or r.get(\"lag\") in (\"NA\", \"\", None):\n                na += 1; ts_na.add(r[\"timestamp\"])\n    return rows, na, len(ts_all), len(ts_na)\n\nout = {}\nfor arg in sys.argv[1:]:\n    label, qdir = arg.split(\"=\", 1)\n    meta = a.load_metadata(qdir); dg = meta.get(\"datagen\", {})\n    rate = dg.get(\"data_rate_per_period_total\") or dg.get(\"data_rate_per_period\")\n    tl = a.find_timeline_csv(qdir)\n    samples, na_rate = a.load_input_curve(tl)\n    phases = a.classify_phases(samples, rate / (dg[\"period_ms\"] / 1000.0))\n    wins = a.burst_windows(phases)\n    t0 = a.production_epoch(meta, samples)\n    broker = [(s[0], s[2]) for s in samples if s[2] is not None]\n    job = a.query_job_id(meta, os.path.basename(qdir))\n    pending = a.load_pending_series(a.newest(os.path.join(qdir, \"throughput_*.csv\")), job)\n    bb = a.backlog_by_burst(broker, wins)\n    pb = a.backlog_by_burst(pending, wins) if pending else []\n    # lag - pending at matching times (nearest broker poll within 1.5 s)\n    bts = [t for t, _ in broker]\n    worst = None; diffs = []\n    for t, p in pending or []:\n        i = bisect.bisect_left(bts, t)\n        cand = [j for j in (i - 1, i) if 0 <= j < len(bts) and abs(bts[j] - t) <= 1.5]\n        if not cand: continue\n        j = min(cand, key=lambda j: abs(bts[j] - t))\n        d = broker[j][1] - p\n        diffs.append((d, t - t0, broker[j][1], p))\n    neg = [d for d in diffs if d[0] < 0]\n    rows, na, polls, napolls = na_polls(tl)\n    # biggest single-poll ingest (to scale \"poll jitter\")\n    out[label] = dict(\n        windows=[(round(s - t0), round(e - t0)) for s, e in wins],\n        broker=[None if b is None else dict(peak=b[\"peak\"], peak_at=round(b[\"peak_at_s\"] - t0, 1),\n                 rec=b[\"recovery_s\"] and round(b[\"recovery_s\"], 1)) for b in bb],\n        pending=[None if b is None else dict(peak=b[\"peak\"], peak_at=round(b[\"peak_at_s\"] - t0, 1),\n                 rec=b[\"recovery_s\"] and round(b[\"recovery_s\"], 1)) for b in pb],\n        lag_rows=rows, na_rows=na, polls=polls, na_polls=napolls, full_polls=len(samples),\n        matched=len(diffs), lag_below_pending=len(neg),\n        min_diff=min(diffs)[:4] if diffs else None,\n        neg_examples=sorted(neg)[:5],\n    )\nprint(json.dumps(out, indent=1, default=str))\nEOF\ncd /home/mzaydullin/luftdaten-flink/benchmark_results\nS=/tmp/claude-10054/-home-mzaydullin-luftdaten-flink/fdff4ea8-adf6-4fa2-ad43-bd9e5053ee07/scratchpad\nargs=\"\"; for s in F-Static F-Auto; do for q in $s/Q*; do args=\"$args $s:$(basename $q | cut -c1-2)=$q\"; done; done\npython3 $S/broker_peaks.py $args > $S/peaks.json; python3 - <<EOF\nimport json; d=json.load(open(\"$S/peaks.json\"))\nfor k,v in d.items():\n  print(k, v[\"windows\"], \"NA rows\",v[\"na_rows\"],\"/\",v[\"lag_rows\"],\"polls\",v[\"polls\"],\"napolls\",v[\"na_polls\"],\"full\",v[\"full_polls\"], \"matched\",v[\"matched\"],\"neg\",v[\"lag_below_pending\"],\"min\",v[\"min_diff\"])\n  for i,(b,p) in enumerate(zip(v[\"broker\"], v[\"pending\"] or [None]*9)): print(\"   b%d\"%(i+1), b, \"| pend\", p)\nEOF",
 "description": "Compute broker-lag and pendingRecords peaks per burst"
}
```

<details><summary>Tool result</summary>

```
F-Static:Q1 [[-2, 86], [296, 386]] NA rows 0 / 704 polls 88 napolls 0 full 88 matched 47 neg 0 min [0.0, 605.2149999141693, 0, 0.0]
   b1 {'peak': 4433030, 'peak_at': 22.3, 'rec': 30.9} | pend {'peak': 1483547.0, 'peak_at': 82.0, 'rec': 22.6}
   b2 {'peak': 4364217, 'peak_at': 323.9, 'rec': 6.3} | pend {'peak': 551209.0, 'peak_at': 328.0, 'rec': 5.0}
F-Static:Q2 [[22, 85], [297, 386]] NA rows 0 / 688 polls 86 napolls 0 full 86 matched 49 neg 0 min [0.0, 632.0950000286102, 0, 0.0]
   b1 {'peak': 3206713, 'peak_at': 37.7, 'rec': 20.5} | pend {'peak': 26706.0, 'peak_at': 70.0, 'rec': 5.9}
   b2 {'peak': 3473372, 'peak_at': 342.9, 'rec': 25.0} | pend {'peak': 115283.0, 'peak_at': 330.4, 'rec': 1.8}
F-Static:Q3 [[8, 86], [297, 385]] NA rows 0 / 696 polls 87 napolls 0 full 87 matched 50 neg 2 min [-266353.0, 153.20199990272522, 1538875, 1805228.0]
   b1 {'peak': 6138529, 'peak_at': 84.3, 'rec': 94.3} | pend {'peak': 4331342.0, 'peak_at': 95.3, 'rec': 88.2}
   b2 {'peak': 5820635, 'peak_at': 389.3, 'rec': 99.4} | pend {'peak': 3756398.0, 'peak_at': 390.0, 'rec': 83.7}
F-Static:Q4 [[23, 86], [297, 386]] NA rows 0 / 688 polls 86 napolls 0 full 86 matched 47 neg 0 min [0.0, 634.6170001029968, 0, 0.0]
   b1 {'peak': 3595019, 'peak_at': 47.2, 'rec': 29.5} | pend {'peak': 15486.0, 'peak_at': 44.8, 'rec': 6.5}
   b2 {'peak': 3801976, 'peak_at': 316.8, 'rec': 31.8} | pend {'peak': 7947.0, 'peak_at': 332.3, 'rec': 9.3}
F-Static:Q5 [[24, 86], [297, 385]] NA rows 0 / 688 polls 86 napolls 0 full 86 matched 49 neg 0 min [0.0, 631.7309999465942, 0, 0.0]
   b1 {'peak': 3717840, 'peak_at': 39.6, 'rec': 21.2} | pend {'peak': 672480.0, 'peak_at': 46.5, 'rec': 2.7}
   b2 {'peak': 2934467, 'peak_at': 310.5, 'rec': 26.7} | pend {'peak': 67198.0, 'peak_at': 323.9, 'rec': 1.6}
F-Auto:Q1 [[15, 85], [295, 384]] NA rows 0 / 688 polls 86 napolls 0 full 86 matched 35 neg 1 min [-168872.0, 176.8970000743866, 104568, 273440.0]
   b1 {'peak': 7108902, 'peak_at': 142.9, 'rec': 92.3} | pend {'peak': 1431231.0, 'peak_at': 140.2, 'rec': 97.1}
   b2 {'peak': 4357704, 'peak_at': 323.5, 'rec': 7.1} | pend {'peak': 1401.0, 'peak_at': 308.2, 'rec': 2.6}
F-Auto:Q2 [[16, 87], [298, 386]] NA rows 0 / 696 polls 87 napolls 0 full 87 matched 35 neg 2 min [-303645.0, 588.8650000095367, 1025132, 1328777.0]
   b1 {'peak': 4156809, 'peak_at': 40.3, 'rec': 130.8} | pend {'peak': 1326061.0, 'peak_at': 175.9, 'rec': 0.8}
   b2 {'peak': 3818190, 'peak_at': 336.4, 'rec': 18.2} | pend {'peak': 1328777.0, 'peak_at': 583.6, 'rec': 3.4}
F-Auto:Q3 [[25, 86], [297, 385]] NA rows 0 / 752 polls 94 napolls 0 full 94 matched 25 neg 1 min [-506040.0, 499.6579999923706, 9750390, 10256430.0]
   b1 {'peak': 8475004, 'peak_at': 152.2, 'rec': None} | pend {'peak': 6263857.0, 'peak_at': 168.4, 'rec': 145.6}
   b2 {'peak': 12709096, 'peak_at': 490.2, 'rec': None} | pend {'peak': 12201980.0, 'peak_at': 462.5, 'rec': None}
F-Auto:Q4 [[24, 86], [298, 386]] NA rows 0 / 680 polls 85 napolls 0 full 85 matched 29 neg 1 min [-69632.
... [639 more characters in the JSONL]
```

</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink/benchmark_results/F-Static; ls Q1*/config_snapshot Q3*/config_snapshot; grep -rn -i \"checkpoint\" Q1*/config_snapshot Q3*/config_snapshot ../F-Auto/Q1*/config_snapshot ../F-Auto/Q3*/config_snapshot | grep -v \"^.*#\" | head -30; grep kafka_lag Q1*/2026*.csv | awk -F, '{print $1}' | uniq | head -12",
 "description": "Check checkpoint config and poll cadence"
}
```

<details><summary>Tool result</summary>

```
Q1AQIHazardLevelStatelessFilterSPS30/config_snapshot:
DatagenConfig.yaml
DatagenJob.yaml
FlinkDeployment.yaml
RTrackerConfig.yaml
topic.yaml

Q3TumblingWindowMapSPS30/config_snapshot:
DatagenConfig.yaml
DatagenJob.yaml
FlinkDeployment.yaml
RTrackerConfig.yaml
topic.yaml
Q3TumblingWindowMapSPS30/config_snapshot/FlinkDeployment.yaml:53:        - name: fix-checkpoint-dir-owner
Q3TumblingWindowMapSPS30/config_snapshot/FlinkDeployment.yaml:55:          command: ["sh", "-c", "chown -R 9999:9999 /opt/flink/checkpoints"]
Q3TumblingWindowMapSPS30/config_snapshot/FlinkDeployment.yaml:59:            - name: checkpoints
Q3TumblingWindowMapSPS30/config_snapshot/FlinkDeployment.yaml:60:              mountPath: /opt/flink/checkpoints
Q3TumblingWindowMapSPS30/config_snapshot/FlinkDeployment.yaml:64:            - name: checkpoints
Q3TumblingWindowMapSPS30/config_snapshot/FlinkDeployment.yaml:65:              mountPath: /opt/flink/checkpoints
Q3TumblingWindowMapSPS30/config_snapshot/FlinkDeployment.yaml:67:        - name: checkpoints
Q3TumblingWindowMapSPS30/config_snapshot/FlinkDeployment.yaml:69:            path: /home/docker/flink-checkpoints/
Q3TumblingWindowMapSPS30/config_snapshot/FlinkDeployment.yaml:73:    execution.checkpointing.interval: "30s"
Q3TumblingWindowMapSPS30/config_snapshot/FlinkDeployment.yaml:74:    execution.checkpointing.storage: filesystem
Q3TumblingWindowMapSPS30/config_snapshot/FlinkDeployment.yaml:76:    high-availability.storageDir: file:///opt/flink/checkpoints/ha
Q3TumblingWindowMapSPS30/config_snapshot/FlinkDeployment.yaml:77:    state.checkpoints.dir: file:///opt/flink/checkpoints
Q1AQIHazardLevelStatelessFilterSPS30/config_snapshot/FlinkDeployment.yaml:53:        - name: fix-checkpoint-dir-owner
Q1AQIHazardLevelStatelessFilterSPS30/config_snapshot/FlinkDeployment.yaml:55:          command: ["sh", "-c", "chown -R 9999:9999 /opt/flink/checkpoints"]
Q1AQIHazardLevelStatelessFilterSPS30/config_snapshot/FlinkDeployment.yaml:59:            - name: checkpoints
Q1AQIHazardLevelStatelessFilterSPS30/config_snapshot/FlinkDeployment.yaml:60:              mountPath: /opt/flink/checkpoints
Q1AQIHazardLevelStatelessFilterSPS30/config_snapshot/FlinkDeployment.yaml:64:            - name: checkpoints
Q1AQIHazardLevelStatelessFilterSPS30/config_snapshot/FlinkDeployment.yaml:65:              mountPath: /opt/flink/checkpoints
Q1AQIHazardLevelStatelessFilterSPS30/config_snapshot/FlinkDeployment.yaml:67:        - name: checkpoints
Q1AQIHazardLevelStatelessFilterSPS30/config_snapshot/FlinkDeployment.yaml:69:            path: /home/docker/flink-checkpoints/
Q1AQIHazardLevelStatelessFilterSPS30/config_snapshot/FlinkDeployment.yaml:73:    execution.checkpointing.interval: "30s"
Q1AQIHazardLevelStatelessFilterSPS30/config_snapshot/FlinkDeployment.yaml:74:    execution.checkpointing.storage: filesystem
Q1AQIHazardLevelStatelessFilterSPS30/config_snapshot/FlinkDeployment.yaml:76:    high-availability.storageDir: file:///opt/flink/checkpoints/ha
Q1AQIHazardLeve
... [1,146 more characters in the JSONL]
```

</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink/benchmark_results; grep -h \"checkpointing\\|min-pause\\|commit\" */Q*/config_snapshot/FlinkDeployment.yaml | sort | uniq -c; head -3 F-Static/Q1*/checkpoints_*.csv; for f in F-Static/Q*/checkpoints_*.csv F-Auto/Q*/checkpoints_*.csv; do echo \"$f $(python3 -c \"\nimport csv,sys\nr=list(csv.DictReader(open('$f')))\nprint(len(r), list(r[0].keys()) if r else '')\n\")\"; done 2>&1 | cut -c1-300; grep -n \"kafka_lag\\|consumer-groups\" ../utils/*.sh ../run.sh 2>/dev/null | head",
 "description": "Checkpoint config, checkpoint logs, lag logger"
}
```

<details><summary>Tool result</summary>

```
     30     execution.checkpointing.interval: "30s"
     30     execution.checkpointing.storage: filesystem
timestamp,job_id,completed,failed,in_progress,latest_duration_ms,latest_size_bytes
2026-09-02T15:54:26.907Z,e99a1276ffc3263547dbf4f8110572cd,1,0,0,NA,764
2026-09-02T15:54:32.370Z,e99a1276ffc3263547dbf4f8110572cd,1,0,0,NA,764
F-Static/Q1AQIHazardLevelStatelessFilterSPS30/checkpoints_20260902_175425.csv 148 ['timestamp', 'job_id', 'completed', 'failed', 'in_progress', 'latest_duration_ms', 'latest_size_bytes']
F-Static/Q2CoarseParticleDominanceFilterSPS30/checkpoints_20260902_181000.csv 148 ['timestamp', 'job_id', 'completed', 'failed', 'in_progress', 'latest_duration_ms', 'latest_size_bytes']
F-Static/Q3TumblingWindowMapSPS30/checkpoints_20261028_174839.csv 147 ['timestamp', 'job_id', 'completed', 'failed', 'in_progress', 'latest_duration_ms', 'latest_size_bytes']
F-Static/Q4SlidingWindowFilterSPS30/checkpoints_20261028_180537.csv 148 ['timestamp', 'job_id', 'completed', 'failed', 'in_progress', 'latest_duration_ms', 'latest_size_bytes']
F-Static/Q5SlidingWindowExtendedAverageFilter/checkpoints_20261028_182001.csv 147 ['timestamp', 'job_id', 'completed', 'failed', 'in_progress', 'latest_duration_ms', 'latest_size_bytes']
F-Auto/Q1AQIHazardLevelStatelessFilterSPS30/checkpoints_20260828_004645.csv 143 ['timestamp', 'job_id', 'completed', 'failed', 'in_progress', 'latest_duration_ms', 'latest_size_bytes']
F-Auto/Q2CoarseParticleDominanceFilterSPS30/checkpoints_20260828_010214.csv 140 ['timestamp', 'job_id', 'completed', 'failed', 'in_progress', 'latest_duration_ms', 'latest_size_bytes']
F-Auto/Q3TumblingWindowMapSPS30/checkpoints_20261028_184839.csv 149 ['timestamp', 'job_id', 'completed', 'failed', 'in_progress', 'latest_duration_ms', 'latest_size_bytes']
F-Auto/Q4SlidingWindowFilterSPS30/checkpoints_20261028_190644.csv 140 ['timestamp', 'job_id', 'completed', 'failed', 'in_progress', 'latest_duration_ms', 'latest_size_bytes']
F-Auto/Q5SlidingWindowExtendedAverageFilter/checkpoints_20261028_192110.csv 140 ['timestamp', 'job_id', 'completed', 'failed', 'in_progress', 'latest_duration_ms', 'latest_size_bytes']
../utils/resource_logging.sh:7:# Written to its own CSV — separate from the kafka_lag/flink_event timeline,
../run.sh:112:# Was 3s, which is SHORTER than a `kafka-consumer-groups.sh --describe` (it
../run.sh:194:            bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
../run.sh:201:        bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
../run.sh:423:            bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
../utils/timeline_logging.sh:27:#                          The kafka_lag rows then carry the SUM of lag over
../utils/timeline_logging.sh:32:#                          rows are written as event_type kafka_lag_group with the
../utils/timeline_logging.sh:69:                    bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
../utils/timeline_logging.sh:73:           
... [195 more characters in the JSONL]
```

</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink; sed -n 50,100p utils/timeline_logging.sh; cd benchmark_results; python3 - <<'EOF'\nimport csv,glob\nfor f in sorted(glob.glob(\"F-*/Q*/checkpoints_*.csv\")):\n    r=[x for x in csv.DictReader(open(f)) if x[\"completed\"] not in (\"NA\",\"\")]\n    c=[int(x[\"completed\"]) for x in r]; fl=[x[\"failed\"] for x in r]\n    d=[x[\"latest_duration_ms\"] for x in r if x[\"latest_duration_ms\"] not in(\"NA\",\"\")]\n    print(f.split(\"/\")[0], f.split(\"/\")[1][:2], \"completed max\", max(c) if c else None, \"failed max\", max(fl) if fl else None, \"dur max ms\", max(map(float,d)) if d else None)\nEOF",
 "description": "Lag logger code and checkpoint stats"
}
```

<details><summary>Tool result</summary>

```
        # set -e is inherited from the parent script into this subshell.
        # Without disabling it here, the very first failed `kubectl exec`
        # (e.g. because the consumer group hasn't been created yet right
        # after Flink starts) would silently kill this entire loop before
        # it ever writes a row.
        set +e
        while true; do
            TS=$(date -u '+%Y-%m-%dT%H:%M:%S.%3NZ')

            # -k 2 forces SIGKILL 2s after SIGTERM if kubectl doesn't exit
            # on its own — without it, `timeout` can hang past its own
            # deadline on an unresponsive kubectl.
            if [ -n "${KAFKA_GROUP_PREFIX:-}" ]; then
                # --all-groups, not one --group per query: describing a group
                # that does not exist yet (a job that has not committed its
                # first checkpoint) fails the WHOLE command, which would blank
                # every query's lag because of one. One exec also keeps the
                # poll at a single broker-side JVM start.
                RAW=$(timeout -k 2 "$KAFKA_EXEC_TIMEOUT" kubectl exec "$KAFKA_BROKER_POD" -n "$KAFKA_NAMESPACE" -- \
                    bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
                    --describe --all-groups 2>/dev/null \
                    | awk -v p="$KAFKA_GROUP_PREFIX" -v t="$KAFKA_TOPIC" 'index($1, p) == 1 && $2 == t')
                if [ -z "$RAW" ]; then
                    echo "${TS},kafka_lag,NA,NA,NA,NA," >> "$TIMELINE_OUTPUT"
                else
                    echo "$RAW" | awk -v ts="$TS" '
                        $3 ~ /^[0-9]+$/ && $6 ~ /^[0-9]+$/ {
                            printf "%s,kafka_lag_group,%s,%s,%s,%s,%s\n", ts, $3, $4, $5, $6, $1
                            groups[$1] = 1
                            lag[$3] += $6
                            if (!($3 in end) || $5 > end[$3]) end[$3] = $5
                            if (!($3 in cur) || $4 < cur[$3]) cur[$3] = $4
                        }
                        END {
                            n = 0; for (g in groups) n++
                            # current_offset = the SLOWEST group on that partition.
                            for (p in lag) printf "%s,kafka_lag,%s,%s,%s,%s,groups=%d\n", ts, p, cur[p], end[p], lag[p], n
                        }
                    ' >> "$TIMELINE_OUTPUT"
                fi
                sleep "$KAFKA_POLL_INTERVAL"
                continue
            fi

            RAW=$(timeout -k 2 "$KAFKA_EXEC_TIMEOUT" kubectl exec "$KAFKA_BROKER_POD" -n "$KAFKA_NAMESPACE" -- \
                bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
                --describe --group "$KAFKA_GROUP" 2>/dev/null)

            if [ -z "$RAW" ]; then
                echo "${TS},kafka_lag,NA,NA,NA,NA," >> "$TIMELINE_OUTPUT"
            else
F-Auto Q1 completed max 17 failed max 1 dur max ms None
F-Auto Q2 completed max 11 failed max 1 dur max ms None
F-Auto Q3 completed max 3 
... [428 more characters in the JSONL]
```

</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink; grep -n \"KAFKA_POLL_INTERVAL=\\|KAFKA_EXEC_TIMEOUT=\" run.sh utils/timeline_logging.sh | head; cd benchmark_results; for d in datarate_*_20260801_*; do ls $d; cat $d/analyze_all_results_report* 2>/dev/null | grep -A10 \"BACKLOG AND\" | head -14; done",
 "description": "Poll interval config and 20260801 suites"
}
```

<details><summary>Tool result</summary>

```
run.sh:111:KAFKA_POLL_INTERVAL=${KAFKA_POLL_INTERVAL:-5}
run.sh:118:KAFKA_EXEC_TIMEOUT=${KAFKA_EXEC_TIMEOUT:-20}
MANIFEST.sha256
Q1AQIHazardLevelStatelessFilterSPS30
Q2CoarseParticleDominanceFilterSPS30
Q3TumblingWindowMapSPS30
Q4SlidingWindowFilterSPS30
Q5SlidingWindowExtendedAverageFilter
SUITE_MANIFEST.md
analyze_all_results_report
burst_pattern.csv
burst_pattern.png
figures
figures_v2
MANIFEST.sha256
Q1AQIHazardLevelStatelessFilterSPS30
Q2CoarseParticleDominanceFilterSPS30
Q3TumblingWindowMapSPS30
Q4SlidingWindowFilterSPS30
Q5SlidingWindowExtendedAverageFilter
SUITE_MANIFEST.md
analyze_all_results_report
analyze_all_results_report_v2
analyze_all_results_v2.json
burst_pattern.csv
burst_pattern.png
figures
figures_v2
BACKLOG AND RECOVERY, PER BURST — source: consumer-group lag (pendingRecords incomplete: 30/91 source polls, down to 2/4 subtasks), consumer-group lag (pendingRecords incomplete: 66/106 source polls, down to 2/4 subtasks), consumer-group lag (pendingRecords incomplete: 79/82 source polls, down to 2/8 subtasks), engine pendingRecords
  Peak backlog over each burst plus its drain, then seconds until it falls to 10%
  of THAT burst's own peak.
  !! This run has no engine-reported pendingRecords, so the figure is broker
     consumer-group lag. Under Flink that is a checkpoint-commit sawtooth; under
     NebulaStream the group belongs to the kafka-tcp-bridge, so it measures how far
     behind the BRIDGE is, not the engine. Do NOT compare it with a pendingRecords
     column from another run -- the two count different things.
  !! Some runs' pendingRecords summed only part of the source subtasks after an
     autoscaler scale-up (poller bug, fixed 2026-10-12); their peaks are taken from
     committed broker lag instead -- exact during restarts, otherwise high by up to
```

</details>

## Claude — 2026-11-16T19:49:28.736Z

Status: F-Static/F-Auto table computed (F-Auto numbers reproduce the report exactly). Now checking the 20260801 Q1 "burst 3".

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink/benchmark_results; grep -A20 \"query  *burst 1 peak\" datarate_*_auto_on_*20260801_194510/analyze_all_results_report_v2 | head -10; S=/tmp/claude-10054/-home-mzaydullin-luftdaten-flink/fdff4ea8-adf6-4fa2-ad43-bd9e5053ee07/scratchpad; python3 $S/broker_peaks.py ON=$(ls -d datarate_*auto_on*20260801_194510/Q1*) OFF=$(ls -d datarate_*auto_off*20260801_215720/Q1*) | python3 -c \"\nimport json,sys; d=json.load(sys.stdin)\nfor k,v in d.items(): print(k, v['windows'], v['broker'], v['pending'], 'NA',v['na_polls'],'/',v['polls'])\"",
 "description": "Recompute 20260801 Q1 bursts"
}
```

<details><summary>Tool result</summary>

```
  query                                        burst 1 peak  lag rec  lat rec     burst 2 peak  lag rec  lat rec     burst 3 peak  lag rec  lat rec
  Q1AQIHazardLevelStatelessFilterSPS [lag]        6,161,817      99s      15s        5,612,006     none     none       11,249,047     100s      15s
  Q2CoarseParticleDominanceFilterSPS30               28,757      11s       0s          331,526       3s       5s
  Q3TumblingWindowMapSPS30                        1,385,544      26s       0s          958,180      32s       0s
  Q4SlidingWindowFilterSPS30 [lag]                4,371,829     119s       0s        3,665,306      51s       0s
  Q5SlidingWindowExtendedAverageFilt [lag]        4,408,425     124s       0s       10,937,966     108s      25s

INPUT LOAD (from Kafka log_end_offset — unaffected by the commit sawtooth)
  query                                        produced  design mean/s     peak/s  peak/mean  burst s   idle s
  Q1AQIHazardLevelStatelessFilterSPS30         30260600          50442     209917       4.16      141      150
ON [[30, 88], [300, 327], [331, 387]] [{'peak': 6161817, 'peak_at': 143.8, 'rec': 98.7}, {'peak': 5612006, 'peak_at': 330.4, 'rec': None}, {'peak': 11249047, 'peak_at': 390.1, 'rec': 100.4}] [{'peak': 1294494.0, 'peak_at': 138.9, 'rec': 92.9}, {'peak': 0.0, 'peak_at': 286.2, 'rec': None}, {'peak': 5310732.0, 'peak_at': 395.0, 'rec': 81.1}] NA 0 / 81
OFF [[8, 84], [297, 370]] [{'peak': 4245714, 'peak_at': 62.3, 'rec': 39.5}, {'peak': 4239294, 'peak_at': 334.6, 'rec': 33.2}] [{'peak': 1299544.0, 'peak_at': 83.9, 'rec': 31.3}, {'peak': 620265.0, 'peak_at': 335.1, 'rec': 1.7}] NA 0 / 80
```

</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink/benchmark_results; Q=$(ls -d datarate_*auto_on*20260801_194510/Q1*); python3 - \"$Q\" <<'EOF'\nimport sys,os,csv; sys.path.insert(0,\"/home/mzaydullin/luftdaten-flink\"); import analyze_all_results as a\nq=sys.argv[1]; meta=a.load_metadata(q); tl=a.find_timeline_csv(q)\ns,_=a.load_input_curve(tl); t0=a.production_epoch(meta,s)\nfor t,r in a.rate_series(s):\n    if 280<=t-t0<=400: print(\"rate %.0f %.0f\"%(t-t0,r))\nfor (t,e,l),(t2,e2,_) in zip(s,s[1:]):\n    if 280<=t-t0<=420: print(\"poll %.1f end=%d lag=%d dt=%.1f inst_rate=%.0f\"%(t-t0,e,l,t2-t,(e2-e)/(t2-t)))\nprint(\"--- flink events\")\nfor r in csv.DictReader(open(tl)):\n    if r[\"event_type\"]!=\"kafka_lag\" and not r[\"event_type\"].startswith(\"kafka_lag\"):\n        ts=a.parse_iso_epoch(r[\"timestamp\"]); print(\"%.0f\"%(ts-t0), r[\"event_type\"], r.get(\"detail\",\"\")[:120])\npf=a.newest(os.path.join(q,\"parallelism_*.csv\")); print(pf)\nEOF",
 "description": "Inspect rate, polls, and events around burst 2/3"
}
```

<details><summary>Tool result</summary>

```
rate 280 19547
rate 281 19093
rate 282 19349
rate 283 19605
rate 284 19861
rate 285 20117
rate 286 20373
rate 287 20629
rate 288 20885
rate 289 21141
rate 290 24132
rate 291 28779
rate 292 33241
rate 293 37704
rate 294 42167
rate 295 46630
rate 296 51092
rate 297 55555
rate 298 60018
rate 299 75517
rate 300 88924
rate 301 100603
rate 302 112283
rate 303 123962
rate 304 135641
rate 305 147321
rate 306 159000
rate 307 172788
rate 308 187224
rate 309 190623
rate 310 193379
rate 311 196135
rate 312 198892
rate 313 201648
rate 314 204405
rate 315 207161
rate 316 209917
rate 317 199717
rate 318 185934
rate 319 172150
rate 320 158366
rate 321 144583
rate 322 130799
rate 323 117015
rate 324 103232
rate 325 89448
rate 326 75664
rate 327 72729
rate 328 72729
rate 329 72729
rate 330 72729
rate 331 75679
rate 332 78646
rate 333 81614
rate 334 84582
rate 335 87550
rate 336 90518
rate 337 93485
rate 338 96453
rate 339 99277
rate 340 102014
rate 341 101801
rate 342 101569
rate 343 101338
rate 344 101107
rate 345 100876
rate 346 100644
rate 347 100495
rate 348 100972
rate 349 101593
rate 350 102301
rate 351 103009
rate 352 103717
rate 353 104425
rate 354 105133
rate 355 105841
rate 356 105940
rate 357 105667
rate 358 104768
rate 359 103869
rate 360 102970
rate 361 102071
rate 362 101173
rate 363 100274
rate 364 99375
rate 365 98379
rate 366 97958
rate 367 97828
rate 368 97697
rate 369 97566
rate 370 97435
rate 371 97305
rate 372 97174
rate 373 97052
rate 374 97340
rate 375 97724
rate 376 98142
rate 377 98561
rate 378 98979
rate 379 99397
rate 380 99816
rate 381 100234
rate 382 97556
rate 383 93331
rate 384 88696
rate 385 84061
rate 386 79426
rate 387 74791
rate 388 70156
rate 389 65521
rate 390 59880
rate 391 51959
rate 392 47134
rate 393 43848
rate 394 40562
rate 395 37275
rate 396 33989
rate 397 30703
rate 398 27417
rate 399 24133
poll 281.1 end=14834445 lag=249949 dt=8.7 inst_rate=21580
poll 289.8 end=15021504 lag=437008 dt=8.7 inst_rate=66207
poll 298.4 end=15595390 lag=1010894 dt=8.2 inst_rate=183001
poll 306.6 end=17092339 lag=2507843 dt=10.0 inst_rate=210565
poll 316.6 end=19193357 lag=4608861 dt=13.8 inst_rate=72729
poll 330.4 end=20196502 lag=5612006 dt=8.4 inst_rate=102407
poll 338.7 end=21053953 lag=6469457 dt=8.5 inst_rate=100094
poll 347.3 end=21905256 lag=7320760 dt=8.4 inst_rate=107175
poll 355.7 end=22809704 lag=8225208 dt=8.9 inst_rate=98185
poll 364.6 end=23687481 lag=9102985 dt=8.7 inst_rate=96878
poll 373.3 end=24531772 lag=9947276 dt=8.4 inst_rate=101062
poll 381.7 end=25376042 lag=10791546 dt=8.4 inst_rate=54712
poll 390.1 end=25833543 lag=11249047 dt=8.5 inst_rate=21850
poll 398.5 end=26018896 lag=10211782 dt=8.6 inst_rate=21879
poll 407.1 end=26206072 lag=10398958 dt=8.7 inst_rate=21176
poll 415.8 end=26390242 lag=10583128 dt=8.5 inst_rate=21724
--- flink events
-15 flink_event 2026-08-01T17:09:32Z   JobStatusChanged               Job status changed from RECONCILING to CREATED
-15 flink_event 2026-08-01T17:38:22Z   JobStatusChanged       
... [6,234 more characters in the JSONL]
```

</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink/benchmark_results; python3 - <<'EOF'\nimport sys,os,bisect; sys.path.insert(0,\"/home/mzaydullin/luftdaten-flink\"); import analyze_all_results as a\nfor q in [\"F-Static/Q3TumblingWindowMapSPS30\"]:\n    meta=a.load_metadata(q); s,_=a.load_input_curve(a.find_timeline_csv(q)); t0=a.production_epoch(meta,s)\n    p=a.load_pending_series(a.newest(os.path.join(q,\"throughput_*.csv\")), a.query_job_id(meta,os.path.basename(q)))\n    for t,v in p:\n        if 135<=t-t0<=170 or 485<=t-t0<=510: print(\"pend %.1f %d\"%(t-t0,v))\n    for t,e,l in s:\n        if 135<=t-t0<=170 or 485<=t-t0<=510: print(\"lag  %.1f %d\"%(t-t0,l))\nEOF\nS=/tmp/claude-10054/-home-mzaydullin-luftdaten-flink/fdff4ea8-adf6-4fa2-ad43-bd9e5053ee07/scratchpad; python3 -c \"\nimport json; d=json.load(open('$S/peaks.json'))\nfor k in d: print(k, d[k]['neg_examples'])\"",
 "description": "Inspect negative lag-minus-pending samples"
}
```

<details><summary>Tool result</summary>

```
pend 137.4 2308265
pend 142.7 2308265
pend 147.9 1805228
pend 153.2 1805228
pend 158.5 1334840
pend 163.7 1334840
pend 169.0 839740
pend 489.7 0
pend 495.0 0
pend 500.2 0
pend 505.5 0
lag  137.0 3182817
lag  145.6 3370596
lag  154.3 1538875
lag  162.9 1728107
lag  493.0 305250
lag  501.7 493009
F-Static:Q1 []
F-Static:Q2 []
F-Static:Q3 [[-266353.0, 153.20199990272522, 1538875, 1805228.0], [-158283.0, 179.5659999847412, 124500, 282783.0]]
F-Static:Q4 []
F-Static:Q5 []
F-Auto:Q1 [[-168872.0, 176.8970000743866, 104568, 273440.0]]
F-Auto:Q2 [[-303645.0, 588.8650000095367, 1025132, 1328777.0], [-165560.0, 191.4579999446869, 509015, 674575.0]]
F-Auto:Q3 [[-506040.0, 499.6579999923706, 9750390, 10256430.0]]
F-Auto:Q4 [[-69632.0, 438.79500007629395, 3555608, 3625240.0]]
F-Auto:Q5 [[-700914.0, 397.12599992752075, 9091395, 9792309.0], [-217372.0, 465.18099999427795, 2014462, 2231834.0]]
```

</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/luftdaten-flink/benchmark_results; python3 - <<'EOF'\nimport sys,csv,re,datetime; sys.path.insert(0,\"/home/mzaydullin/luftdaten-flink\"); import analyze_all_results as a\nimport glob\nfor q in sorted(glob.glob(\"F-Auto/Q*\")):\n    meta=a.load_metadata(q); tl=a.find_timeline_csv(q); s,_=a.load_input_curve(tl); t0=a.production_epoch(meta,s)\n    ev=[]\n    for r in csv.DictReader(open(tl)):\n        if r[\"event_type\"]!=\"flink_event\": continue\n        m=re.match(r\"\\s*(\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\dZ)\\s+(\\w+)\\s+(.*)\", r.get(\"detail\") or \"\")\n        if not m: continue\n        t=a.parse_iso_epoch(m.group(1))-t0\n        if m.group(2)==\"Suspended\" or (\"to RUNNING\" in m.group(3)): ev.append((round(t),m.group(2) if m.group(2)==\"Suspended\" else \"RUNNING\"))\n    print(q.split(\"/\")[1][:2], sorted(set(e for e in ev if e[0]>-5)))\nEOF",
 "description": "Find F-Auto restart intervals"
}
```

<details><summary>Tool result</summary>

```
Q1 [(54, 'Suspended'), (139, 'RUNNING'), (656, 'Suspended'), (722, 'RUNNING')]
Q2 [(100, 'Suspended'), (174, 'RUNNING'), (509, 'Suspended'), (582, 'RUNNING'), (689, 'Suspended')]
Q3 [(54, 'Suspended'), (142, 'RUNNING'), (234, 'Suspended'), (323, 'RUNNING'), (385, 'Suspended'), (476, 'RUNNING'), (568, 'Suspended'), (672, 'RUNNING'), (765, 'Suspended')]
Q4 [(100, 'Suspended'), (175, 'RUNNING'), (313, 'Suspended'), (390, 'RUNNING'), (634, 'Suspended'), (707, 'RUNNING')]
Q5 [(101, 'Suspended'), (179, 'RUNNING'), (316, 'Suspended'), (389, 'RUNNING'), (637, 'Suspended'), (707, 'RUNNING')]
```

</details>

**Tool call: Bash**

```
{
 "command": "cd /home/mzaydullin/.claude/projects/-home-mzaydullin-luftdaten-flink/memory/ && cat > broker_lag_static_vs_auto.md <<'EOF'\n---\nname: broker-lag-static-vs-auto\ndescription: F-Static broker-lag peaks (2026-11-16) are 2.9-6.1M, mostly the 30s commit sawtooth; like-for-like with F-Auto only above ~4.5M; 20260801 Q1 \"burst 3\" is a split burst\nmetadata:\n  type: project\n---\n\nComputed 2026-11-16 with analyze_all_results functions (load_input_curve full polls, classify_phases/burst_windows, backlog_by_burst); F-Auto numbers reproduce analyze_all_results_report_v2 exactly. Script: scratchpad broker_peaks.py (not in repo).\n\nF-Static broker peak b1/b2: Q1 4.43M/4.36M, Q2 3.21M/3.47M, Q3 6.14M/5.82M, Q4 3.60M/3.80M, Q5 3.72M/2.93M. vs pendingRecords ratio 1.4x (Q3) to 478x (Q4 b2). Checkpoint interval 30s everywhere -> uncommitted records up to ~30s x 100-150k/s = 3-4.5M ride on top of real backlog. So broker lag below ~4.5M during a burst says nothing about backlog. Only F-Static Q3 and F-Auto restart-coincident peaks (Q1 b1, Q3 b1/b2, Q4 b2, Q5 b2) exceed that floor.\n\nLag polls: 0 NA in all 10 runs, cadence ~8.5s (5s sleep + JVM; TS stamped BEFORE the describe call), not 2s. Lag < pendingRecords only twice in F-Static (Q3, -266k/-158k during drain; pendingRecords refreshes ~10s) = jitter.\n\n20260801 auto_on Q1 \"burst 3\": a 13.8s poll gap linear-interpolated the rate to 72.7k/s < 1.5x mean for 4s, splitting burst 2 into [300,327]+[331,387]. Job was down 294-389s (rescale), so 11.25M is real committed-lag backlog; 5.31M is partial pendingRecords (~2/4 subtasks) after the restart. See [[pending-records-subtask-cache]], [[thesis-runs]].\nEOF\necho \"- [Broker lag F-Static vs F-Auto](broker_lag_static_vs_auto.md) — 2026-11-16 per-burst broker peaks; commit sawtooth floor ~3-4.5M; 20260801 Q1 burst-3 = split burst\" >> MEMORY.md",
 "description": "Save findings to memory"
}
```

<details><summary>Tool result</summary>

```
Shell cwd was reset to /home/mzaydullin/luftdaten-flink
```

</details>

## Claude — 2026-11-16T19:51:01.840Z

The comparison is computed, but it doesn't give the like-for-like number you were after. In F-Static, broker lag mostly measures the 30 s checkpoint-commit cycle, not real backlog. Outside restarts, committed broker lag runs about 3–4.5M above the true backlog, so most of the burst peaks below are that offset rather than queued records.

**Method.** I didn't write a new method. A small driver calls the existing `analyze_all_results.py` functions on both suites:
- it keeps only polls that report all 8 partitions and sums lag per poll (`load_input_curve`);
- it finds bursts with `classify_phases` and `burst_windows` on the `log_end_offset` curve;
- it takes peaks and recovery (to 10% of that burst's own peak) with `backlog_by_burst`.

The F-Auto numbers come out identical to `F-Auto/analyze_all_results_report_v2`, and the F-Static pendingRecords peaks match the thesis values. Times are seconds from production start. The driver is `/tmp/claude-10054/-home-mzaydullin-luftdaten-flink/fdff4ea8-adf6-4fa2-ad43-bd9e5053ee07/scratchpad/broker_peaks.py`. I didn't change any thesis text or repo files.

## Peak backlog per burst

| Query | Burst | F-Static pendingRecords peak (recovery) | F-Static broker-lag peak @ time (recovery) | broker / pending | F-Auto broker-lag peak @ time (recovery) |
|---|---|---|---|---|---|
| Q1 | 1 | 1,483,547 (23 s) | 4,433,030 @ 22 s (31 s) | 3.0× | 7,108,902 @ 143 s (92 s) ¹ |
| Q1 | 2 | 551,209 (5 s) | 4,364,217 @ 324 s (6 s) | 7.9× | 4,357,704 @ 324 s (7 s) |
| Q2 | 1 | 26,706 (6 s) | 3,206,713 @ 38 s (21 s) | 120× | 4,156,809 @ 40 s (131 s) |
| Q2 | 2 | 115,283 (2 s) | 3,473,372 @ 343 s (25 s) | 30× | 3,818,190 @ 336 s (18 s) |
| Q3 | 1 | 4,331,342 (88 s) | 6,138,529 @ 84 s (94 s) | 1.4× | 8,475,004 @ 152 s (never) ¹ |
| Q3 | 2 | 3,756,398 (84 s) | 5,820,635 @ 389 s (99 s) | 1.5× | 12,709,096 @ 490 s (never) ¹ |
| Q4 | 1 | 15,486 (7 s) | 3,595,019 @ 47 s (30 s) | 232× | 3,430,214 @ 40 s (132 s) |
| Q4 | 2 | 7,947 (9 s) | 3,801,976 @ 317 s (32 s) | 478× | 9,161,930 @ 397 s (78 s) ¹ |
| Q5 | 1 | 672,480 (3 s) | 3,717,840 @ 40 s (21 s) | 5.5× | 4,022,367 @ 41 s (123 s) |
| Q5 | 2 | 67,198 (2 s) | 2,934,467 @ 311 s (27 s) | 44× | 10,399,224 @ 390 s (105 s) ¹ |

¹ This peak falls in or just after an autoscaler restart (job RUNNING again at 139, 142, 476, 390 and 389 s respectively). During a restart the committed offset stays fixed until the next checkpoint, so these values are the real backlog. Every other F-Auto peak is outside a restart and includes the commit offset described below.

**Runs used.** F-Static is `F-Static` (the `…auto_off…fixedkeys_q3wm_20260902_175109` suite; Q1/Q2 from 2026-09-02, Q3–Q5 from the 2026-10-28 watermark-fix rerun). F-Auto is `F-Auto` (the `…20260828_004129` suite; Q3–Q5 from the 2026-10-28 rerun).

## What the numbers mean

- **Broker lag has a floor of about 3–4.5M during bursts.** The checkpoint interval is 30 s in all 10 runs, and Kafka offsets are only committed when a checkpoint completes. So broker lag equals the real backlog plus up to 30 s of records that were already processed but not yet committed. At 100–150k rec/s that is 3–4.5M. That's why F-Static Q2, Q4 and Q5 show 2.9–3.8M while their real backlog was 8k–670k.
- **Broker-lag peak times follow the commit cycle, not the backlog.** For example, F-Static Q1 burst 1 peaks at 22 s in broker lag, but its pendingRecords peak is at 82 s. Recovery times are only accurate to the 8.5 s poll interval and the 30 s commit interval.
- **Only peaks well above about 4.5M are a real comparison.** That leaves:
  - F-Auto's restart peaks (7.1M, 8.5M, 12.7M, 9.2M, 10.4M);
  - F-Static Q3 (6.1M / 5.8M, which is its pendingRecords peak plus about 1.8–2M uncommitted).

  Where neither setup restarts (Q1 burst 2, Q2, Q4/Q5 burst 1) the two show near-identical broker lag (e.g. Q1 burst 2: 4.36M vs 4.36M) even though F-Static's real backlogs differ by up to 400×, so broker lag can't separate the two setups there.
- **For the thesis**, the existing rule seems the defensible one: use pendingRecords outside restarts and broker lag only inside restarts. If you want one comparable metric anyway, the low points of the commit cycle (lag right after a commit) are closer to the real backlog than the peaks.

## Sanity checks

- **Broker lag as an upper bound on pendingRecords:** holds in 240 of the 242 matched F-Static poll pairs.
  - The two exceptions are both Q3 during drain: −266k at 153 s and −158k at 180 s. That is about 3–6 s of drain at 47k/s. pendingRecords only refreshes about every 10 s (values repeat across 5 s polls), and the lag timestamp is taken before the `kafka-consumer-groups.sh` call that runs for several seconds. Both cases are timing jitter, not a real violation.
  - F-Auto has 7 similar cases, all during drain or after a restart.
- **NA polls:** none. All 10 runs have 0 NA rows (85–94 complete polls each).
  - The poll interval is about 8.5 s, not 2 s: a 5 s `KAFKA_POLL_INTERVAL` sleep plus the time the JVM call takes.
- **Checkpoint interval:** `execution.checkpointing.interval: "30s"` in every run's `config_snapshot/FlinkDeployment.yaml`.
  - F-Static completed 26–27 checkpoints per run, with at most 1 failed.

## The "burst 3" in suite 20260801 Q1

This is the `auto_on…20260801_194510` run, which is already on the junk list because of the misspelled autoscaler keys. "Burst 3" is a phase misclassification, but the 11.25M is real lag:

1. **The split.** One slow poll left a 13.8 s gap (316.6 → 330.4 s). Interpolating across it puts the input rate at 72.7k/s, just under the burst threshold (1.5 × 50,442 = 75.7k/s), for 4 s. `burst_windows` therefore split the single burst at about 300–390 s into [300, 327] and [331, 387]. Both pieces are at least 20 s long, so both were kept.
2. **There was also a restart.** The autoscaler suspended the job at 294 s and it was running again at 389 s. With the job down, committed lag rose steadily from 1.0M to 11.25M (at 390 s). That is the real backlog of the whole second burst. "Burst 2" (5.61M, no recovery) is just the lag at the point where the split cut it off.
3. **Where 5.31M comes from.** It is pendingRecords for the same burst after the restart. It counts only source subtasks 0–1, and 5.31 / 11.25 = 0.47, which matches the known poller bug at roughly 2/4 of the backlog.

I saved these findings to memory as `broker_lag_static_vs_auto.md`.
