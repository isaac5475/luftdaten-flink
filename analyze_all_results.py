#!/usr/bin/env python3
"""
Analyse one or more benchmark run directories produced by run_all_queries.sh.

    python3 analyze_all_results.py benchmark_results/<run_dir> [<run_dir> ...]
    python3 analyze_all_results.py --compare benchmark_results/<on> benchmark_results/<off>

What it reports per query
-------------------------
  * data COVERAGE  - the interval actually covered by latency samples, how many
    seconds inside it are populated, and the largest gap. A run whose window is
    660s but whose data spans 479s with a 120s hole in the middle is not a
    "660s run", and every percentile below is qualified by that.
  * latency        - min / p50 / p90 / p95 / p99 / max / mean / stdev over the
    WHOLE file, and the same split by input phase (burst / baseline / idle /
    drain) derived from the measured Kafka production curve, because aggregate
    percentiles over a duty-cycled workload mix a cold start, two bursts of
    different intensity and an idle tail into one meaningless number.
  * load           - records produced (from Kafka log_end_offset in the timeline
    CSV), records emitted by the sink (lines in the latency log), and the ratio.
    A stateless query emitting 55% more records than a comparable run is the
    signature of the source replaying the topic after a restart.
  * elasticity     - rescales, cumulative time the job was NOT RUNNING, applied
    parallelism per vertex, and whether the sink was pinned at 1.
  * resources      - TaskManager CPU/memory, with the metrics-server sampling
    resolution stated instead of implied.
  * integrity      - NUL-byte corruption, missing artifacts, lag-poll loss rate,
    out-of-order ingestion timestamps.

Why the previous version reported nothing
-----------------------------------------
It parsed `float(parts[2])` as the latency. rtracker writes
`<latency_ms>,<payload...>,<datagen_emit_ms>,<rtracker_recv_ms>` and the payload
itself contains commas ("Category: MODERATE, AQI: 56, P1: 14.96, ..."), so
parts[2] is a payload fragment (ValueError) or a 13-digit timestamp (rejected by
its own `0 < latency < 10000` filter). Measured: 0 of 29,636,790 lines across all
five queries produced a usable value, so every query was skipped and the report
printed "No results found". It also only ever read the first 100,000 lines - the
first ~4 seconds of a 479-second run, i.e. the cold-start ramp.

Latency is field 0. The payload is everything between field 0 and the last two
fields. Never index a positive fixed position into these lines.
"""

import argparse
import csv
import glob
import gzip
import json
import math
import os
import re
import statistics
import sys
from collections import defaultdict

NUL = b"\x00"
GAP_THRESHOLD_S = 2.0


# --------------------------------------------------------------------------- IO


def open_maybe_gzip(path):
    if path.endswith(".gz"):
        return gzip.open(path, "rt", errors="replace")
    return open(path, "r", errors="replace")


def find_latency_log(query_dir):
    for name in ("latency_output.log", "latency_output.log.gz"):
        path = os.path.join(query_dir, name)
        if os.path.exists(path):
            return path
    return None


def newest(pattern):
    matches = sorted(glob.glob(pattern))
    return matches[-1] if matches else None


def find_timeline_csv(query_dir):
    # burst_pattern.csv sits next to the timeline in a flat multi-query run
    # directory (a sequential suite keeps it in the suite root) and sorts after
    # the timestamped timeline, so it would otherwise be picked as the timeline.
    excluded = ("resources_", "parallelism_", "backpressure_", "throughput_", "checkpoints_",
                "burst_pattern")
    candidates = [
        p
        for p in glob.glob(os.path.join(query_dir, "*.csv"))
        if not os.path.basename(p).startswith(excluded)
    ]
    return sorted(candidates)[-1] if candidates else None


def check_nul_corruption(path, probe_bytes=4 * 1024 * 1024):
    """Detect the sparse-file corruption produced by two rtracker pods sharing a
    log: a huge run of NUL bytes in the middle of the file. Probes the middle of
    the file rather than reading gigabytes."""
    if path.endswith(".gz"):
        return None
    size = os.path.getsize(path)
    if size < probe_bytes:
        return None
    with open(path, "rb") as fh:
        fh.seek(size // 2)
        chunk = fh.read(probe_bytes)
    nul_share = chunk.count(NUL) / max(1, len(chunk))
    if nul_share > 0.5:
        return nul_share
    return None


# ---------------------------------------------------------------- latency stats


# A millisecond epoch has 13 digits from 2001-09-09 until 2286. Anything
# outside this is not a timestamp, whatever else it may be.
EPOCH_MS_MIN = 1_000_000_000_000
EPOCH_MS_MAX = 10_000_000_000_000


def load_latency(path):
    """Stream the whole file. Returns (recv_ms, latency_ms) lists plus counters.

    Every rtracker line carries its own check: field 0 is the latency and the
    last two fields are the datagen and receive timestamps it was derived from,
    so a well-formed line satisfies latency == recv - datagen exactly. Lines
    that fail it are torn writes -- rtracker runs 16 worker threads onto one
    log, and two of them occasionally interleave inside a single line, splicing
    one record's timestamp into another's.

    Rejecting them matters out of all proportion to how many there are. The
    NebulaStream Q3 log of the 20260827_224839 suite contains exactly two bad
    lines in 26,508,791, one with a spliced 17-digit timestamp and one with a
    truncated 8-digit one. Two samples cannot move a percentile, but they took
    that query's reported mean to -674,308,795 ms and its max to
    1,787,851,116,610 ms -- an epoch, printed as a latency. The Flink logs of
    the 20260902_175109 suite carry none, which is why this went unnoticed:
    the defect only shows up at the output rates the NebulaStream runs reach.
    """
    recv, lat = [], []
    bad = 0
    with open_maybe_gzip(path) as fh:
        for line in fh:
            if "\x00" in line:
                bad += 1
                continue
            parts = line.rstrip("\n").split(",")
            if len(parts) < 3:
                bad += 1
                continue
            try:
                latency = float(parts[0])
                datagen_ms = int(parts[-2])
                recv_ms = int(parts[-1])
            except ValueError:
                bad += 1
                continue
            # Both fields must actually be millisecond epochs. This is the check
            # that matters: rtracker DERIVES the latency from the timestamps, so
            # when a torn write splices a bad timestamp in, the arithmetic stays
            # self-consistent and latency == recv - datagen still holds. The two
            # bad lines in the NebulaStream Q3 log both pass that test -- one
            # carries a 17-digit timestamp, the other an 8-digit one, and each
            # has the matching absurd latency to go with it. Range-checking the
            # timestamps is what catches them.
            if not (EPOCH_MS_MIN <= datagen_ms < EPOCH_MS_MAX
                    and EPOCH_MS_MIN <= recv_ms < EPOCH_MS_MAX):
                bad += 1
                continue
            # A sink cannot emit a record before the generator produced it.
            if latency < 0:
                bad += 1
                continue
            # Tolerance of 1ms, not 0: the latency field is written as a float
            # and the timestamps as integers.
            if abs(latency - (recv_ms - datagen_ms)) > 1:
                bad += 1
                continue
            lat.append(latency)
            recv.append(recv_ms)
    return recv, lat, bad


def percentile(sorted_values, q):
    if not sorted_values:
        return float("nan")
    if len(sorted_values) == 1:
        return sorted_values[0]
    pos = q * (len(sorted_values) - 1)
    lo, hi = math.floor(pos), math.ceil(pos)
    if lo == hi:
        return sorted_values[lo]
    return sorted_values[lo] * (hi - pos) + sorted_values[hi] * (pos - lo)


def describe(values):
    if not values:
        return None
    s = sorted(values)
    return {
        "n": len(s),
        "min": s[0],
        "p50": percentile(s, 0.50),
        "p90": percentile(s, 0.90),
        "p95": percentile(s, 0.95),
        "p99": percentile(s, 0.99),
        "max": s[-1],
        "mean": statistics.fmean(s),
        "stdev": statistics.pstdev(s) if len(s) > 1 else 0.0,
    }


def coverage(recv_ms):
    """Covered interval, populated seconds and gaps. recv_ms need not be sorted:
    rtracker's 16 worker threads write slightly out of order (measured 3-7% of
    lines, inversions up to ~4s), which is also why plots must sort first."""
    if not recv_ms:
        return None
    lo, hi = min(recv_ms), max(recv_ms)
    seconds = {ms // 1000 for ms in recv_ms}
    span = (hi - lo) / 1000.0
    populated = len(seconds)
    ordered = sorted(seconds)
    gaps = []
    for a, b in zip(ordered, ordered[1:]):
        if b - a > GAP_THRESHOLD_S:
            gaps.append((a, b - a))
    inversions = sum(1 for a, b in zip(recv_ms, recv_ms[1:]) if b < a)
    return {
        "first_ms": lo,
        "last_ms": hi,
        "span_s": span,
        "populated_s": populated,
        "empty_s": max(0.0, span - populated),
        "gaps": sorted(gaps, key=lambda g: -g[1])[:5],
        "out_of_order_frac": inversions / max(1, len(recv_ms) - 1),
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
        cleaned = text.strip().replace("Z", "+00:00")
        return datetime.datetime.fromisoformat(cleaned).timestamp()
    except ValueError:
        return None


def rate_series(samples, window_s=10):
    """Production rate on a 1-second grid, smoothed over `window_s`.

    Computing a rate from adjacent raw samples is not usable here: the lag
    poller loses 8-66% of its samples (a JVM `kafka-consumer-groups.sh` per
    poll), so consecutive rows can be 0.1s or 125s apart and adjacent-difference
    rates come out anywhere from 0 to millions per second. Interpolating the
    (monotonic) high-watermark onto a fixed grid first makes the curve
    comparable across runs and immune to the sampling jitter.

    Returns [(epoch_s, rate_per_s)].
    """
    clean = []
    last_off = None
    for t, off, _ in samples:
        if last_off is not None and off < last_off:
            off = last_off  # high watermark cannot decrease; guard against a partial poll
        last_off = off
        if clean and t - clean[-1][0] < 0.5:
            clean[-1] = (t, off)  # collapse duplicate/near-duplicate timestamps
            continue
        clean.append((t, off))
    if len(clean) < 2:
        return []

    t0, t1 = clean[0][0], clean[-1][0]
    grid = []
    i = 0
    t = t0
    while t <= t1:
        while i + 1 < len(clean) and clean[i + 1][0] < t:
            i += 1
        (ta, oa) = clean[i]
        (tb, ob) = clean[min(i + 1, len(clean) - 1)]
        if tb > ta:
            frac = min(1.0, max(0.0, (t - ta) / (tb - ta)))
            grid.append((t, oa + frac * (ob - oa)))
        else:
            grid.append((t, oa))
        t += 1.0

    out = []
    for j in range(len(grid)):
        k = max(0, j - window_s)
        dt = grid[j][0] - grid[k][0]
        if dt <= 0:
            continue
        out.append((grid[j][0], (grid[j][1] - grid[k][1]) / dt))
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
    for (t, rate), (t_next, _) in zip(series, series[1:] + [(series[-1][0] + 1.0, 0.0)]):
        if rate >= 1.5 * design_mean_rate:
            label = "burst"
        elif rate >= 0.2 * design_mean_rate:
            label = "baseline"
        else:
            label = "idle"
        phases.append((t, t_next, label, rate))
    return phases


def datagen_schedule_phases(design_mean_rate, period_s, duration_s, fraction, distribution, t0):
    """Ground-truth burst/baseline phases derived from the generator's own
    schedule, for topologies with no Kafka lag signal to measure a curve from
    (the 3-worker TCP-source topology has no Kafka at all).

    datagen's Burst pattern (datagen_batch_shared.cpp: build_schedule) puts a
    `fraction` share of every period's records in the first `distribution`
    share of the period, each half spread EVENLY across its own buckets
    (spread_even/even_split) -- so this is a clean two-level step function
    (burst plateau, then baseline plateau), NOT the three-tier decay described
    in `datagen-burst-semantics`, which is the pre-DATAGEN_SPREAD_BASELINE
    default (even_split on the remainder, which crams it into the first
    buckets and leaves the rest of the period silent). This function assumes
    DATAGEN_SPREAD_BASELINE=1, which every suite in this repo runs with; check
    the run's config_snapshot if that is ever in doubt.

    Returns phases in the same shape classify_phases produces:
    [(t0, t1, label, rate)], with t0/t1 in absolute epoch seconds.
    """
    if not (design_mean_rate and period_s > 0 and duration_s > 0 and 0 < distribution < 1):
        return []
    burst_s = distribution * period_s
    baseline_s = period_s - burst_s
    burst_rate = design_mean_rate * fraction / distribution
    baseline_rate = design_mean_rate * (1 - fraction) / (1 - distribution) if distribution < 1 else 0.0

    phases = []
    t = 0.0
    while t < duration_s - 1e-6:
        b_end = min(t + burst_s, duration_s)
        phases.append((t0 + t, t0 + b_end, "burst", burst_rate))
        t = b_end
        if t >= duration_s - 1e-6:
            break
        p_end = min(t + baseline_s, duration_s)
        phases.append((t0 + t, t0 + p_end, "baseline", baseline_rate))
        t = p_end
    return phases


def latency_by_phase(recv_ms, lat_ms, phases):
    """Bucket each sample by the input phase it was PRODUCED in.

    Classified by production time (sink time minus latency, since latency is
    measured from the record's datagenTimestamp), NOT by sink time.

    Sink time is the obvious choice and it is wrong: it labels a record by what
    the generator was doing when the record came OUT, so everything the burst
    pushed into the backlog gets labelled "baseline" as it drains, and the
    baseline figure then describes burst recovery rather than steady state.
    Measured on Q1 of the 20260902_175109 suite, 27.6% of baseline-labelled
    samples fell within 30s of a burst end and dragged baseline p95 from 97ms to
    20,853ms -- a 215x overstatement. Q3 went 291ms -> 15,694ms (54x). The effect
    tracked backlog size: Q2/Q4/Q5, with backlogs of 115k/500k/21k against Q1's
    1.48M, moved by under 5%.

    Attributing by production time puts the drain cost in the burst bucket that
    caused it, which is where a reader looking for "what did the burst cost"
    expects to find it, and leaves baseline describing genuine steady state.

    NOTE for archived reports: runs analysed before this change carry the
    sink-time attribution, so their baseline percentiles are inflated for any
    query that built a backlog. Regenerate rather than compare across the two.
    """
    buckets = defaultdict(list)
    if not phases:
        return {}
    starts = [p[0] for p in phases]
    import bisect

    for ms, latency in zip(recv_ms, lat_ms):
        t = (ms - latency) / 1000.0
        i = bisect.bisect_right(starts, t) - 1
        if i < 0:
            continue
        t0, t1, label, _ = phases[i]
        if t > t1:
            label = "drain"
        buckets[label].append(latency)
    return {k: describe(v) for k, v in buckets.items()}


def production_epoch(metadata, samples):
    """Epoch second the generator started producing; falls back to the first
    lag sample, which is the only origin older runs offer."""
    try:
        return float((metadata or {})["production_start_epoch"])
    except (KeyError, TypeError, ValueError):
        return samples[0][0] if samples else 0.0


def burst_windows(phases, min_seconds=20):
    """Contiguous (start, end) spans labelled burst, in run-relative seconds.

    Short spans are dropped: the 10s-smoothed rate crosses 1.5x the design mean
    for a sample or two on the way into and out of a real burst, and those
    slivers would otherwise be reported as extra bursts.
    """
    spans, start, prev_end = [], None, None
    for t0, t1, label, _ in phases:
        if label == "burst":
            if start is None:
                start = t0
            prev_end = t1
        elif start is not None:
            spans.append((start, prev_end))
            start = None
    if start is not None:
        spans.append((start, prev_end))
    return [(a, b) for a, b in spans if b - a >= min_seconds]


def other_job(row, job_id):
    """True for a row of a job other than `job_id`. A multi-query run polls every
    job of the shared session cluster into one CSV, keyed by job_id; each
    query's analysis keeps only its own job's rows. NA rows (no job reachable
    at all) belong to every job, since they are what measures downtime."""
    return bool(job_id) and row.get("job_id") not in (job_id, "NA", None, "")


def load_pending_series(path, job_id=None):
    """(epoch_second, pendingRecords) for the engine's SOURCE vertices.

    This is the engine's own view of how far behind it is, and it is the only
    honest backlog number. Broker-reported consumer-group lag is not a
    substitute: under Flink it is a checkpoint-commit sawtooth (measured on the
    20260902_175109 suite it runs 3x to 2148x the true pendingRecords and barely
    differs between the two bursts), and under NebulaStream the consumer group
    belongs to the kafka-tcp-bridge rather than to the worker, so it says how
    far behind the BRIDGE is -- which stays near zero while the queueing happens
    downstream of it, inside the engine, unmeasured.
    """
    if not path or not os.path.exists(path):
        return []
    per_time = defaultdict(float)
    with open(path, newline="") as fh:
        for row in csv.DictReader(fh):
            if other_job(row, job_id):
                continue
            if not str(row.get("vertex_name", "")).startswith("Source"):
                continue
            value = row.get("pending_records")
            if value in (None, "", "NA"):
                continue
            t = parse_iso_epoch(row.get("timestamp"))
            if t is None:
                continue
            try:
                per_time[t] += float(value)
            except ValueError:
                continue
    return sorted(per_time.items())


def pending_coverage(query_dir, job_id=None):
    """How many source pendingRecords samples summed EVERY source subtask.

    Returns {"polls", "incomplete", "worst"} or None when it cannot be judged.

    Until 2026-10-12 utils/flink_metrics_poll.py cached the source's
    pendingRecords metric ids the first time it found them -- at the job's
    initial parallelism, subtasks 0 and 1 -- and never looked again. After an
    autoscaler scale-up of the source to N subtasks it kept summing those two,
    so pendingRecords read ~2/N of the real backlog for the rest of the run
    (checked against the broker on every F-Auto restart: 0.20 for 2->8,
    0.39-0.45 for 2->4). Those runs have no record of coverage per row; the
    ids the poller used are in .pending_metric_ids.json and the parallelism of
    each poll is in parallelism_*.csv, which together say which samples were
    complete. Newer runs write pending_subtasks ("found/parallelism") per row.
    """
    tp = newest(os.path.join(query_dir, "throughput_*.csv"))
    if not tp:
        return None
    with open(tp, newline="") as fh:
        rows = [r for r in csv.DictReader(fh)
                if not other_job(r, job_id)
                and str(r.get("vertex_name", "")).startswith("Source")
                and r.get("pending_records") not in (None, "")]
    if not rows:
        return None

    def ratio(text):
        try:
            a, b = str(text).split("/")
            return int(a), int(b)
        except ValueError:
            return None

    covs = []
    if "pending_subtasks" in rows[0]:
        covs = [ratio(r.get("pending_subtasks")) for r in rows]
    else:
        cache_path = os.path.join(query_dir, ".pending_metric_ids.json")
        par_path = newest(os.path.join(query_dir, "parallelism_*.csv"))
        if not os.path.exists(cache_path) or not par_path:
            return None
        try:
            with open(cache_path) as fh:
                cache = json.load(fh) or {}
        except (OSError, ValueError):
            return None
        covered = defaultdict(set)
        for key, entry in cache.items():
            for mid in (entry or {}).get("ids") or []:
                head = str(mid).split(".", 1)[0]
                if head.isdigit():
                    covered[key.rsplit("/", 1)[-1]].add(int(head))
        par = {}
        with open(par_path, newline="") as fh:
            for r in csv.DictReader(fh):
                try:
                    par[(r["timestamp"], r["vertex_id"])] = int(r["parallelism"])
                except (KeyError, TypeError, ValueError):
                    continue
        for r in rows:
            if r.get("pending_records") == "NA":
                continue
            n = par.get((r["timestamp"], r["vertex_id"]))
            if n is None:
                continue
            covs.append((len(covered.get(r["vertex_id"], set()) & set(range(n))), n))
    covs = [c for c in covs if c]
    if not covs:
        return None
    bad = [c for c in covs if c[0] < c[1]]
    worst = min(bad, key=lambda c: c[0] / c[1]) if bad else None
    return {"polls": len(covs), "incomplete": len(bad),
            "worst": f"{worst[0]}/{worst[1]}" if worst else None}


def backlog_by_burst(series, windows, lead_s=15, recovered_at=0.10):
    """Peak backlog per burst, and how long it took to come down.

    `series` is (epoch_second, backlog) -- from load_pending_series where the
    engine reports it, otherwise from consumer lag, in which case read the
    caveat on load_pending_series before quoting the number.

    The peak is taken over the burst PLUS the drain that follows it (up to the
    next burst), because the backlog keeps growing for a few seconds after the
    input rate drops -- the drain is part of what the burst cost.

    Recovery is measured against THAT burst's own peak, not the run's. Taking
    the run maximum instead is a live defect I shipped once by hand: for a query
    whose second burst is the larger one, burst 1 then reports burst 2's peak,
    and its recovery is measured against a threshold several times too high, so
    it looks instant. Only queries whose run maximum happens to fall in burst 1
    come out right, which is why the error is easy to miss.
    """
    if not series or not windows:
        return []
    lag = list(series)
    out = []
    for i, (start, end) in enumerate(windows):
        stop = windows[i + 1][0] if i + 1 < len(windows) else lag[-1][0] + 1
        window = [(t, l) for t, l in lag if start - lead_s <= t < stop]
        if not window:
            out.append(None)
            continue
        peak_t, peak = max(window, key=lambda x: x[1])
        after = [(t, l) for t, l in window if t >= end]
        crossed = next((t for t, l in after if l <= recovered_at * peak), None)
        out.append({
            "burst_start_s": start,
            "burst_end_s": end,
            "peak": peak,
            "peak_at_s": peak_t,
            "recovery_s": (crossed - end) if crossed is not None else None,
        })
    return out


def steady_state_latency(recv_ms, lat_ms, phases, windows, settle_s=30):
    """Percentiles over records PRODUCED in a baseline phase, at least
    `settle_s` after the end of any burst.

    Distinct from the "baseline" row of latency_by_phase, which includes the
    records offered at baseline rate that queue behind burst backlog. Both are
    real; this one answers "what does the system do when nothing is happening",
    the other answers "what did a record offered at baseline rate experience".
    """
    if not phases:
        return None
    starts = [p[0] for p in phases]
    import bisect

    ends = [b for _, b in windows]
    values = []
    for ms, latency in zip(recv_ms, lat_ms):
        t = (ms - latency) / 1000.0
        i = bisect.bisect_right(starts, t) - 1
        if i < 0:
            continue
        t0, t1, label, _ = phases[i]
        if label != "baseline" or t > t1:
            continue
        if any(0 <= t - e < settle_s for e in ends):
            continue
        values.append(latency)
    if not values:
        return None
    d = describe(values)
    d["settle_s"] = settle_s
    return d


def latency_recovery(recv_ms, lat_ms, windows, steady_p95, bin_s=5,
                     factor=1.5, min_samples=200):
    """Seconds after each burst end until p95 first returns to `factor` x the
    steady-state p95, bucketing records by PRODUCTION time.

    First crossing, not "stays below for the rest of the run": the stricter rule
    trips on a single late noise spike and reports 160s for a curve that has
    visibly recovered by 35s.

    Bins holding fewer than `min_samples` are skipped rather than reported --
    for a query emitting under 100k records a 5s bin can hold a handful of
    samples, and a p95 over those is noise. A query whose bins are all too
    sparse returns None, which means "not resolvable at this bin width", NOT
    "recovered instantly".
    """
    if not steady_p95 or not windows:
        return []
    produced = sorted(((ms - latency) / 1000.0, latency) for ms, latency in zip(recv_ms, lat_ms))
    times = [t for t, _ in produced]
    import bisect

    out = []
    for i, (_, end) in enumerate(windows):
        stop = windows[i + 1][0] if i + 1 < len(windows) else (times[-1] if times else end)
        found, curve, sparse = None, [], 0
        t = end
        while t < stop:
            lo = bisect.bisect_left(times, t)
            hi = bisect.bisect_left(times, t + bin_s)
            chunk = sorted(latency for _, latency in produced[lo:hi])
            if len(chunk) >= min_samples:
                p95 = percentile(chunk, 0.95)
                curve.append((t - end, p95, len(chunk)))
                if p95 <= factor * steady_p95 and found is None:
                    found = t - end
                    break
            else:
                sparse += 1
            t += bin_s
        out.append({
            "burst_end_s": end,
            "recovery_s": found,
            "target_p95": factor * steady_p95,
            "curve": curve,
            "sparse_bins_skipped": sparse,
        })
    return out


# ------------------------------------------------------------------ other CSVs


def load_parallelism(path, job_id=None):
    """Applied parallelism per vertex over time + restart accounting.

    A restart shows up two ways: the job_id changes, or the poller writes NA
    rows because the REST endpoint is unreachable while the JobManager pod is
    being recreated. The NA stretches are what measure job downtime.
    """
    if not path or not os.path.exists(path):
        return None
    per_vertex = defaultdict(list)
    job_ids = []
    na_stretch, na_stretches = 0, []
    rows = 0
    interval = 5.0
    with open(path, newline="") as fh:
        for row in csv.DictReader(fh):
            if other_job(row, job_id):
                continue
            rows += 1
            if row.get("vertex_id") in (None, "", "NA"):
                na_stretch += 1
                continue
            if na_stretch:
                na_stretches.append(na_stretch)
                na_stretch = 0
            jid = row.get("job_id")
            if jid and (not job_ids or job_ids[-1] != jid):
                job_ids.append(jid)
            try:
                par = int(row["parallelism"])
            except (ValueError, TypeError, KeyError):
                continue
            per_vertex[row.get("vertex_name", "?")].append((row["timestamp"], par))
    if na_stretch:
        na_stretches.append(na_stretch)
    changes = {}
    for name, series in per_vertex.items():
        seq = []
        for ts, par in series:
            if not seq or seq[-1][1] != par:
                seq.append((ts, par))
        changes[name] = seq
    downtime = [n * interval for n in na_stretches if n >= 2]
    return {
        "rows": rows,
        "vertices": changes,
        "distinct_job_ids": len(job_ids),
        "unreachable_windows_s": downtime,
        "downtime_total_s": sum(downtime),
        "sink_pinned_at_1": any(
            name.startswith("Sink") and all(p == 1 for _, p in seq) for name, seq in changes.items()
        ),
    }


def parse_cpu(value):
    value = str(value).strip()
    if not value or value == "NA":
        return None
    return float(value[:-1]) if value.endswith("m") else float(value) * 1000.0


def parse_mem(value):
    value = str(value).strip()
    if not value or value == "NA":
        return None
    for suffix, factor in (("Gi", 1024.0), ("Mi", 1.0), ("Ki", 1 / 1024.0)):
        if value.endswith(suffix):
            return float(value[: -len(suffix)]) * factor
    try:
        return float(value) / (1024.0 * 1024.0)
    except ValueError:
        return None


# The pod that runs the query engine, per system. Everything else in the
# namespace -- Kafka, Strimzi, rtracker, and on the NebulaStream side the eight
# kafka-tcp-bridge replicas -- is harness, not system under test, and summing it
# in would make the two systems' CPU columns measure different things.
#
# NOTE for the NebulaStream side: the bridge is a real cost of that deployment
# (it is how records reach the worker at all), it is just not the engine. Report
# it separately rather than folding it into the worker's figure; see
# --pod-prefix.
ENGINE_POD_PREFIX = {
    "flink": "luftdaten-job",
    "nebulastream": "nebula-worker",
}
DEFAULT_POD_PREFIX = "luftdaten-job"


def engine_prefix(metadata):
    """Engine pod prefix for whichever system produced this run."""
    system = str((metadata or {}).get("system", "")).strip().lower()
    return ENGINE_POD_PREFIX.get(system, DEFAULT_POD_PREFIX)


def pod_role(pod):
    """Group a pod name into its role: every Flink TaskManager is one role, any
    other pod is its Deployment name (ReplicaSet hash and pod suffix dropped)."""
    if "taskmanager" in pod:
        return "taskmanager"
    return re.sub(r"-[a-z0-9]{8,10}-[a-z0-9]{5}$", "", pod)


def load_resources(path, prefix=DEFAULT_POD_PREFIX):
    """Engine CPU/memory as the SUM over every matching pod at each poll.

    The engine is more than one pod -- Flink is a JobManager plus one or more
    TaskManagers, NES-Dist runs four nebula-worker pods -- and the sampler writes
    one row per pod per poll, all sharing the poll's timestamp. Averaging those
    rows directly (as this function did until 2026-10-31) pooled a ~100m
    JobManager with the TaskManager and reported roughly half the engine's real
    CPU, and took 'peak' from a single pod. Rows are therefore summed per
    timestamp first; per_role keeps the breakdown the same way."""
    if not path or not os.path.exists(path):
        return None
    total = defaultdict(lambda: [None, None])  # ts -> [cpu, mem], summed over pods
    by_role = defaultdict(lambda: defaultdict(lambda: [None, None]))
    with open(path, newline="") as fh:
        for row in csv.DictReader(fh):
            pod = str(row.get("pod", ""))
            if not pod.startswith(prefix):
                continue
            ts = parse_iso_epoch(row.get("timestamp"))
            if ts is None:
                continue
            c, m = parse_cpu(row.get("cpu")), parse_mem(row.get("memory"))
            for slot in (total[ts], by_role[pod_role(pod)][ts]):
                if c is not None:
                    slot[0] = (slot[0] or 0.0) + c
                if m is not None:
                    slot[1] = (slot[1] or 0.0) + m

    def summarise(series):
        # Sorted by time: the FIRST memory sample is what says whether the
        # process started fresh, and the sampler does not guarantee row order.
        polls = [series[t] for t in sorted(series)]
        cpu = [c for c, _ in polls if c is not None]
        mem = [m for _, m in polls if m is not None]
        if not cpu:
            return None
        return {
            "cpu_mean_m": statistics.fmean(cpu),
            "cpu_peak_m": max(cpu),
            "mem_mean_mi": statistics.fmean(mem) if mem else None,
            "mem_peak_mi": max(mem) if mem else None,
            "mem_first_mi": mem[0] if mem else None,
            "samples": len(cpu),
            "distinct_cpu_values": len(set(cpu)),
        }

    result = summarise(total)
    if result is None:
        return None
    result["per_role"] = {role: summarise(s) for role, s in sorted(by_role.items())}
    return result


def observed_engine_pods(path, prefix):
    """Distinct engine pod names seen in a run's resource samples.

    The fallback for runs recorded before run.sh wrote nebula_worker_pod into
    run_metadata -- which is every archived suite, i.e. exactly the ones that
    need checking.
    """
    if not path or not os.path.exists(path):
        return []
    pods = set()
    with open(path, newline="") as fh:
        for row in csv.DictReader(fh):
            pod = str(row.get("pod", ""))
            if pod.startswith(prefix):
                pods.add(pod)
    return sorted(pods)


def load_backpressure(path, job_id=None):
    if not path or not os.path.exists(path):
        return None
    per_vertex = defaultdict(lambda: {"busy": [], "bp": []})
    with open(path, newline="") as fh:
        for row in csv.DictReader(fh):
            if other_job(row, job_id):
                continue
            name = row.get("vertex_name")
            if not name or name == "NA":
                continue
            for key, col in (("busy", "busy_ms_per_sec"), ("bp", "backpressured_ms_per_sec")):
                try:
                    per_vertex[name][key].append(float(row[col]))
                except (ValueError, TypeError, KeyError):
                    pass
    out = {}
    for name, d in per_vertex.items():
        if d["busy"] or d["bp"]:
            out[name] = {
                "busy_mean_pct": statistics.fmean(d["busy"]) / 10.0 if d["busy"] else None,
                "busy_max_pct": max(d["busy"]) / 10.0 if d["busy"] else None,
                "backpressured_mean_pct": statistics.fmean(d["bp"]) / 10.0 if d["bp"] else None,
                "backpressured_max_pct": max(d["bp"]) / 10.0 if d["bp"] else None,
            }
    return out or None


def load_metadata(query_dir):
    files = sorted(glob.glob(os.path.join(query_dir, "run_metadata", "*.json")))
    if not files:
        return {}
    try:
        with open(files[-1]) as fh:
            return json.load(fh)
    except (json.JSONDecodeError, OSError) as exc:
        return {"_metadata_error": str(exc)}


def scaling_events(timeline_csv):
    """ScalingReport / ScalingLimited / JobStatusChanged lines from the k8s event
    stream, with the autoscaler's own reported input rate where present."""
    if not timeline_csv or not os.path.exists(timeline_csv):
        return []
    out = []
    with open(timeline_csv, newline="") as fh:
        for row in csv.DictReader(fh):
            if row.get("event_type") != "flink_event":
                continue
            detail = row.get("detail") or ""
            if any(k in detail for k in ("ScalingReport", "ScalingLimited", "Scaling")):
                out.append((row.get("timestamp"), detail.strip()))
    return out


# ------------------------------------------------------------------- reporting


def query_job_id(metadata, name):
    """The Flink job id a multi-query run recorded for query `name` (q3), else
    None. Only Flink's run.sh --multiquery records one; a NebulaStream
    multi-query run has no per-query job rows to split, so it stays None."""
    mq = (metadata or {}).get("multiquery") if isinstance(metadata, dict) else None
    for q in (mq or {}).get("queries", []) or []:
        if q.get("slug") == name:
            return q.get("job_id") or None
    return None


def analyse_query(query_dir, pod_prefix=None, latency_path=None, name=None):
    latency_path = latency_path or find_latency_log(query_dir)
    result = {
        "dir": query_dir,
        "name": name or os.path.basename(query_dir.rstrip("/")),
        "metadata": load_metadata(query_dir),
        "issues": [],
    }
    job_id = query_job_id(result["metadata"], result["name"])
    if not latency_path:
        result["issues"].append("no latency_output.log")
        return result

    nul_share = check_nul_corruption(latency_path)
    if nul_share:
        result["issues"].append(
            f"CORRUPT: ~{nul_share * 100:.0f}% NUL bytes mid-file (two rtracker pods shared the log)"
        )

    recv, lat, bad = load_latency(latency_path)
    result["file_size_mb"] = os.path.getsize(latency_path) / 1e6
    result["unparseable_lines"] = bad
    if bad:
        result["issues"].append(
            f"{bad} latency line(s) rejected (torn write: latency != recv - datagen, "
            "or NUL bytes). Percentiles are unaffected at this count; mean and max "
            "would NOT have been, which is why the lines are dropped rather than clamped."
        )
    if not lat:
        result["issues"].append("no parseable latency lines")
        return result

    result["latency"] = describe(lat)
    result["coverage"] = coverage(recv)
    result["sink_records"] = len(lat)

    timeline = find_timeline_csv(query_dir)
    samples, na_rate = load_input_curve(timeline)
    result["lag_poll_na_rate"] = na_rate
    if na_rate is not None and na_rate > 0.05:
        result["issues"].append(f"{na_rate * 100:.0f}% of Kafka lag polls returned nothing")

    meta = result["metadata"]
    datagen = meta.get("datagen", {}) if isinstance(meta, dict) else {}
    # A multi-instance run (the 3-worker sensor-split topology) records the
    # per-instance rate and the total separately; the total is the offered load.
    data_rate = datagen.get("data_rate_per_period_total") or datagen.get("data_rate_per_period")
    period_ms = datagen.get("period_ms")
    design_mean = (data_rate / (period_ms / 1000.0)) if (data_rate and period_ms) else None

    if samples:
        produced = max(s[1] for s in samples)
        result["records_produced"] = produced
        result["max_reported_lag"] = max(s[2] for s in samples)
        if not design_mean:
            # No metadata (older run): infer the per-period quota from the curve.
            # The generator stops dead once the quota is met, so the first
            # plateau value is data_rate.
            design_mean = infer_design_mean(samples)
            result["design_mean_inferred"] = True
        result["design_mean_rate"] = design_mean
        phases = classify_phases(samples, design_mean)
        result["phase_seconds"] = summarise_phase_seconds(phases)
        result["latency_by_phase"] = latency_by_phase(recv, lat, phases)
        windows = burst_windows(phases)
        result["burst_windows"] = [(a - production_epoch(meta, samples),
                                    b - production_epoch(meta, samples)) for a, b in windows]
        pending = load_pending_series(newest(os.path.join(query_dir, "throughput_*.csv")), job_id)
        cover = pending_coverage(query_dir, job_id)
        result["pending_coverage"] = cover
        broker = [(s[0], s[2]) for s in samples if s[2] is not None]
        if pending and cover and cover["incomplete"] and broker:
            # Part of the run summed only some source subtasks, so pendingRecords
            # under-reports there by an unknown, time-varying factor. The broker
            # lag counts every partition; it runs high by up to one checkpoint
            # interval of processed-but-uncommitted records, which is the lesser
            # error, and it is the same quantity for every burst of the run.
            result["backlog_source"] = (
                "consumer-group lag (pendingRecords incomplete: "
                f"{cover['incomplete']}/{cover['polls']} source polls, down to "
                f"{cover['worst']} subtasks)")
            result["backlog_by_burst_partial_pending"] = backlog_by_burst(pending, windows)
            backlog_series = broker
        elif pending:
            result["backlog_source"] = "engine pendingRecords"
            backlog_series = pending
        else:
            result["backlog_source"] = "consumer-group lag (NOT the engine's own backlog)"
            backlog_series = [(s[0], s[2]) for s in samples if s[2] is not None]
        result["backlog_by_burst"] = backlog_by_burst(backlog_series, windows)
        steady = steady_state_latency(recv, lat, phases, windows)
        result["steady_state"] = steady
        result["latency_recovery"] = latency_recovery(
            recv, lat, windows, (steady or {}).get("p95")
        )
        # Peak = highest 10s-smoothed rate, not the highest adjacent-sample
        # difference (which is dominated by lost polls).
        result["peak_rate"] = max((p[3] for p in phases), default=None)
        if design_mean:
            result["peak_over_design_mean"] = result["peak_rate"] / design_mean
        expected = datagen.get("expected_records")
        if expected:
            result["record_shortfall_pct"] = 100.0 * (expected - produced) / expected
    elif (
        design_mean
        and datagen.get("burst_fraction") is not None
        and datagen.get("burst_distribution") is not None
        and datagen.get("duration_seconds")
    ):
        # No Kafka in this topology (e.g. the 3-worker TCP-source suite), so
        # there is no lag curve to measure a phase breakdown from -- but the
        # generator's schedule is deterministic, so it can be reconstructed
        # from config instead of measured. See datagen_schedule_phases().
        t0 = production_epoch(meta, samples)
        phases = datagen_schedule_phases(
            design_mean_rate=design_mean,
            period_s=period_ms / 1000.0,
            duration_s=float(datagen["duration_seconds"]),
            fraction=float(datagen["burst_fraction"]),
            distribution=float(datagen["burst_distribution"]),
            t0=t0,
        )
        if phases:
            result["phase_source"] = (
                "datagen schedule (ground truth from run config -- this "
                "topology has no kafka_lag signal to measure a curve from)"
            )
            result["design_mean_rate"] = design_mean
            result["phase_seconds"] = summarise_phase_seconds(phases)
            result["latency_by_phase"] = latency_by_phase(recv, lat, phases)
            windows = burst_windows(phases)
            result["burst_windows"] = [(a - t0, b - t0) for a, b in windows]
            steady = steady_state_latency(recv, lat, phases, windows)
            result["steady_state"] = steady
            result["latency_recovery"] = latency_recovery(
                recv, lat, windows, (steady or {}).get("p95")
            )
            result["peak_rate"] = max((p[3] for p in phases), default=None)
            result["peak_over_design_mean"] = result["peak_rate"] / design_mean

    result["parallelism"] = load_parallelism(newest(os.path.join(query_dir, "parallelism_*.csv")), job_id)
    prefix = pod_prefix or engine_prefix(meta)
    result["pod_prefix"] = prefix
    result["resources"] = load_resources(
        newest(os.path.join(query_dir, "resources_*.csv")), prefix=prefix
    )
    result["engine_pods"] = observed_engine_pods(
        newest(os.path.join(query_dir, "resources_*.csv")), prefix
    )
    result["backpressure"] = load_backpressure(newest(os.path.join(query_dir, "backpressure_*.csv")), job_id)
    result["scaling_events"] = scaling_events(timeline)
    if result["backpressure"] is None:
        result["issues"].append("no backpressure_*.csv (run predates in-system metric collection)")
    return result


def infer_design_mean(samples):
    """Fallback for runs with no run_metadata: the mean production rate over the
    whole covered interval. This is NOT the generator's configured
    data_rate/period (that would need the period, which is only in the
    metadata) — it is the achieved mean over the window, which is lower than the
    configured mean by exactly the idle fraction. Phase thresholds relative to
    it still separate burst from baseline from idle; the absolute number is
    labelled as inferred wherever it is printed."""
    if len(samples) < 2:
        return None
    t0, t1 = samples[0][0], samples[-1][0]
    produced = max(s[1] for s in samples)
    return produced / (t1 - t0) if t1 > t0 else None


def summarise_phase_seconds(phases):
    out = defaultdict(float)
    for t0, t1, label, _ in phases:
        out[label] += t1 - t0
    return dict(out)


def fmt(value, spec=".1f", dash="-"):
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return dash
    return format(value, spec)


# First memory sample / peak, above which a process is judged to have started
# on an inherited heap rather than fresh.
WARM_START_RATIO = 0.85


def shared_worker_pods(queries):
    """Queries in this suite that ran on a worker process another query used.

    A suite runs its queries back to back against one long-lived Deployment. If
    the engine pod is not restarted between them, the second query onwards
    starts on the previous query's heap, and per-query memory stops being a
    property of the query.

    The restart COUNT cannot detect this -- it stays 0 precisely because the
    container never restarted, it just kept running -- so the pod name is what
    has to be compared. Measured on the NebulaStream suite 20260827_224839: one
    pod served Q1, Q2, Q5 and Q3; Q1 grew 159 -> 1,078 Mi on a fresh process and
    the other three then started at 950, 869 and 875 Mi. The suite's 329% memory
    spread was run order, not query cost.

    The pod NAME alone is not enough to decide this, and getting that wrong in
    either direction matters. Flink's TaskManager carries a stable ordinal name
    (luftdaten-job-taskmanager-1-1) that a genuinely new pod reuses on every
    query, so name-sharing there is the normal case, not a defect. What actually
    separates the two is whether the process started at its memory plateau: a
    fresh engine starts well below it and climbs. Measured, first sample over
    peak: Flink Q1/Q3/Q4/Q5 = 0.45-0.46 (fresh), Flink Q2 = 0.98 (warm, a real
    one); NebulaStream Q1 = 0.15 and Q4 = 0.78 (fresh), Q2/Q3/Q5 = 0.89-0.99
    (warm). WARM_START_RATIO sits between those clusters -- a picked cut, not a
    test, but the gap it splits is wide.

    Returns [(query, pod, first_mi, peak_mi)] for queries that both share a pod
    with another query and started warm.
    """
    by_pod = defaultdict(list)
    for q in queries:
        pods = [(q.get("metadata") or {}).get("nebula_worker_pod")]
        if not pods[0]:
            pods = q.get("engine_pods") or []
        for pod in pods:
            if pod:
                by_pod[pod].append(q)

    warm = []
    for pod, group in sorted(by_pod.items()):
        if len(group) < 2:
            continue
        for q in group:
            res = q.get("resources") or {}
            first, peak = res.get("mem_first_mi"), res.get("mem_peak_mi")
            if not first or not peak:
                continue
            if first / peak >= WARM_START_RATIO:
                warm.append((q["name"], pod, first, peak))
    return warm


def print_run(run_dir, queries):
    print()
    print("=" * 108)
    print(f"RUN: {os.path.basename(run_dir.rstrip('/'))}")
    print("=" * 108)

    first_meta = next((q["metadata"] for q in queries if q.get("metadata")), {})
    if first_meta:
        dg = first_meta.get("datagen", {})
        print(
            f"  autoscaler={first_meta.get('autoscaler_enabled')}  "
            f"entry_parallelism={first_meta.get('configured_parallelism')}  "
            f"data_rate={dg.get('data_rate_per_period_total') or dg.get('data_rate_per_period')}/period  "
            f"period={dg.get('period_ms')}ms  duration={dg.get('duration_seconds')}s  "
            f"git={str(first_meta.get('git_commit'))[:8]}"
        )
        if dg.get("dataset_wrapped"):
            print("  !! dataset WRAPPED during this run: windowed queries drop everything after the wrap")
    else:
        print("  (no run_metadata — load configuration is not recorded in this run; see tidy_benchmark_results.py)")

    print()
    print("DATA COVERAGE")
    print(f"  {'query':<40} {'MB':>7} {'records':>11} {'span_s':>8} {'popul_s':>8} {'empty_s':>8} {'largest gap':>12}")
    for q in queries:
        cov = q.get("coverage")
        if not cov:
            print(f"  {q['name'][:40]:<40} {'':>7} {'':>11}  (no data)")
            continue
        gap = f"{cov['gaps'][0][1]:.0f}s" if cov["gaps"] else "-"
        print(
            f"  {q['name'][:40]:<40} {fmt(q.get('file_size_mb'), '7.0f')} "
            f"{q.get('sink_records', 0):11d} {fmt(cov['span_s'], '8.1f')} "
            f"{cov['populated_s']:8d} {fmt(cov['empty_s'], '8.0f')} {gap:>12}"
        )

    print()
    print("LATENCY over the whole file (ms)")
    print(f"  {'query':<40} {'p50':>10} {'p90':>10} {'p95':>10} {'p99':>10} {'max':>12} {'mean':>10}")
    for q in queries:
        lat = q.get("latency")
        if not lat:
            continue
        print(
            f"  {q['name'][:40]:<40} {fmt(lat['p50'], '10.1f')} {fmt(lat['p90'], '10.1f')} "
            f"{fmt(lat['p95'], '10.1f')} {fmt(lat['p99'], '10.1f')} {fmt(lat['max'], '12.1f')} "
            f"{fmt(lat['mean'], '10.1f')}"
        )

    if any(q.get("latency_by_phase") for q in queries):
        print()
        print("LATENCY by input phase (ms, p50 / p95) — burst = >=1.5x design mean rate, idle = <0.2x")
        print("  phase = the input rate when the record was PRODUCED, so burst-backlog drain")
        print("  is charged to the burst that caused it, not to the baseline it drains into.")
        scheduled = [q["name"] for q in queries if q.get("phase_source")]
        if scheduled:
            print("  note: no kafka_lag signal in this topology to measure phases from — for "
                  f"{', '.join(n[:40] for n in scheduled)}, phases are the generator's own")
            print("  schedule (ground truth from config, not a measured curve); see datagen_schedule_phases().")
        print(f"  {'query':<40} {'burst':>18} {'baseline':>18} {'idle':>18} {'drain':>18}")
        for q in queries:
            by = q.get("latency_by_phase") or {}
            cells = []
            for phase in ("burst", "baseline", "idle", "drain"):
                d = by.get(phase)
                cells.append(f"{d['p50']:.0f}/{d['p95']:.0f}" if d else "-")
            print(f"  {q['name'][:40]:<40} " + " ".join(f"{c:>18}" for c in cells))

    if any(q.get("steady_state") for q in queries):
        print()
        print("STEADY-STATE LATENCY (ms) — baseline-produced records, excluding the first 30s")
        print("  after each burst end. Narrower than the 'baseline' column above, which also")
        print("  contains records offered at baseline rate that queued behind burst backlog.")
        print(f"  {'query':<40} {'n':>12} {'p50':>9} {'p90':>9} {'p95':>9} {'p99':>9} {'max':>10} {'mean':>9}")
        for q in queries:
            st = q.get("steady_state")
            if not st:
                continue
            print(
                f"  {q['name'][:40]:<40} {st['n']:12,d} {fmt(st['p50'], '9.0f')} "
                f"{fmt(st['p90'], '9.0f')} {fmt(st['p95'], '9.0f')} {fmt(st['p99'], '9.0f')} "
                f"{fmt(st['max'], '10.0f')} {fmt(st['mean'], '9.0f')}"
            )

    if any(q.get("backlog_by_burst") for q in queries):
        print()
        sources = {q.get("backlog_source") for q in queries if q.get("backlog_by_burst")}
        print(f"BACKLOG AND RECOVERY, PER BURST — source: {', '.join(sorted(s for s in sources if s))}")
        print("  Peak backlog over each burst plus its drain, then seconds until it falls to 10%")
        print("  of THAT burst's own peak.")
        if any(s and s.startswith("consumer-group lag") for s in sources):
            print("  !! This run has no engine-reported pendingRecords, so the figure is broker")
            print("     consumer-group lag. Under Flink that is a checkpoint-commit sawtooth; under")
            print("     NebulaStream the group belongs to the kafka-tcp-bridge, so it measures how far")
            print("     behind the BRIDGE is, not the engine. Do NOT compare it with a pendingRecords")
            print("     column from another run -- the two count different things.")
        if any(s and "pendingRecords incomplete" in s for s in sources):
            print("  !! Some runs' pendingRecords summed only part of the source subtasks after an")
            print("     autoscaler scale-up (poller bug, fixed 2026-10-12); their peaks are taken from")
            print("     committed broker lag instead -- exact during restarts, otherwise high by up to")
            print("     one 30s checkpoint interval of uncommitted records; recovery is resolved only")
            print("     to the commit cadence. The partial values are kept in the JSON as")
            print("     backlog_by_burst_partial_pending.")
        print("  Latency recovery: seconds until p95 of newly produced records returns to 1.5x")
        print("  the steady-state p95 above (5s bins; 'n/r' = every bin too sparse to resolve).")
        header = f"  {'query':<40}"
        for i in range(max(len(q.get("backlog_by_burst") or []) for q in queries)):
            header += f" {'burst ' + str(i + 1) + ' peak':>16} {'lag rec':>8} {'lat rec':>8}"
        print(header)
        for q in queries:
            bursts = q.get("backlog_by_burst") or []
            recov = q.get("latency_recovery") or []
            mark = " [lag]" if "pendingRecords incomplete" in str(q.get("backlog_source")) else ""
            row = f"  {(q['name'][:40 - len(mark)] + mark):<40}"
            for i, b in enumerate(bursts):
                if not b:
                    row += f" {'-':>16} {'-':>8} {'-':>8}"
                    continue
                lag_r = f"{b['recovery_s']:.0f}s" if b["recovery_s"] is not None else "none"
                lat = recov[i] if i < len(recov) else None
                if lat is None:
                    lat_r = "-"
                elif lat["recovery_s"] is not None:
                    lat_r = f"{lat['recovery_s']:.0f}s"
                else:
                    lat_r = "n/r" if lat["sparse_bins_skipped"] and not lat["curve"] else "none"
                row += f" {b['peak']:>16,.0f} {lag_r:>8} {lat_r:>8}"
            print(row)

    print()
    print("INPUT LOAD (from Kafka log_end_offset — unaffected by the commit sawtooth)")
    print(f"  {'query':<40} {'produced':>12} {'design mean/s':>14} {'peak/s':>10} {'peak/mean':>10} {'burst s':>8} {'idle s':>8}")
    for q in queries:
        if "records_produced" not in q:
            continue
        ph = q.get("phase_seconds", {})
        print(
            f"  {q['name'][:40]:<40} {q['records_produced']:12d} "
            f"{fmt(q.get('design_mean_rate'), '14.0f')} {fmt(q.get('peak_rate'), '10.0f')} "
            f"{fmt(q.get('peak_over_design_mean'), '10.2f')} "
            f"{fmt(ph.get('burst'), '8.0f')} {fmt(ph.get('idle'), '8.0f')}"
        )

    print()
    prefix = next((q.get("pod_prefix") for q in queries if q.get("pod_prefix")), DEFAULT_POD_PREFIX)
    print("ELASTICITY / RESOURCES")
    print(f"  engine pods matched by prefix '{prefix}*'; everything else in the namespace "
          "(Kafka, rtracker,")
    print("  and on NebulaStream the kafka-tcp-bridge replicas) is harness and is excluded.")
    print("  engine cpu = SUM over those pods per poll; the per-role lines split it (each role")
    print("  is itself summed over its pods, e.g. all TaskManagers), and role peaks need not coincide.")
    print(f"  {'query':<40} {'job ids':>8} {'downtime_s':>11} {'engine cpu mean/peak m':>24} {'sink p=1':>9}")
    for q in queries:
        par, res = q.get("parallelism"), q.get("resources")
        if not par and not res:
            continue
        cpu = f"{res['cpu_mean_m']:.0f}/{res['cpu_peak_m']:.0f}" if res else "-"
        print(
            f"  {q['name'][:40]:<40} {(par or {}).get('distinct_job_ids', '-'):>8} "
            f"{fmt((par or {}).get('downtime_total_s'), '11.0f')} {cpu:>24} "
            f"{str((par or {}).get('sink_pinned_at_1', '-')):>9}"
        )
        roles = (res or {}).get("per_role") or {}
        if len(roles) > 1:
            for role, r in roles.items():
                if r:
                    print(f"      {role[:56]:<56} {r['cpu_mean_m']:.0f}/{r['cpu_peak_m']:.0f}")
    if any(q.get("resources") for q in queries):
        res = next(q["resources"] for q in queries if q.get("resources"))
        print(
            f"  note: {res['samples']} CPU samples but only {res['distinct_cpu_values']} distinct values — "
            "metrics-server refreshes roughly every 50s, so 'peak' is a ~50s average."
        )

    if any(q.get("backpressure") for q in queries):
        print()
        print("BACKPRESSURE / BUSY TIME per vertex (%, mean / max)")
        for q in queries:
            bp = q.get("backpressure")
            if not bp:
                continue
            print(f"  {q['name'][:60]}")
            for vertex, d in bp.items():
                print(
                    f"    {vertex[:56]:<56} busy {fmt(d['busy_mean_pct'], '5.1f')}/{fmt(d['busy_max_pct'], '5.1f')}  "
                    f"backpressured {fmt(d['backpressured_mean_pct'], '5.1f')}/{fmt(d['backpressured_max_pct'], '5.1f')}"
                )

    warm = shared_worker_pods(queries)
    if warm:
        print()
        print("!! WARM ENGINE PROCESS — per-query MEMORY is not attributable for these")
        for name, pod, first, peak in warm:
            print(f"   {name[:40]:<40} started at {first:,.0f} Mi of a {peak:,.0f} Mi peak "
                  f"({first / peak:.0%})  pod {pod}")
        print("   These queries began on a heap an earlier query in the suite left behind.")
        print("   Report memory only for the queries that started fresh, or re-run with")
        print("   RESTART_WORKER_BETWEEN_QUERIES=true. CPU is a rate and is unaffected.")

    if any((q.get("metadata") or {}).get("restart_worker_between_queries") is False
           for q in queries):
        print()
        print("!! This suite ran with RESTART_WORKER_BETWEEN_QUERIES=false.")

    problems = [(q["name"], q["issues"]) for q in queries if q.get("issues")]
    if problems:
        print()
        print("INTEGRITY WARNINGS")
        for name, issues in problems:
            for issue in issues:
                print(f"  [{name[:38]:<38}] {issue}")


def print_comparison(runs):
    print()
    print("=" * 108)
    print("COMPARISON")
    print("=" * 108)
    print(f"  {'query':<36} " + " ".join(f"{os.path.basename(r[0].rstrip('/'))[:28]:>30}" for r in runs))
    names = []
    for _, queries in runs:
        for q in queries:
            if q["name"] not in names:
                names.append(q["name"])
    for metric, spec, getter in (
        ("p50 latency (ms)", "30.1f", lambda q: (q.get("latency") or {}).get("p50")),
        ("p95 latency (ms)", "30.1f", lambda q: (q.get("latency") or {}).get("p95")),
        ("max latency (ms)", "30.1f", lambda q: (q.get("latency") or {}).get("max")),
        ("sink records", "30d", lambda q: q.get("sink_records")),
        ("records produced", "30d", lambda q: q.get("records_produced")),
        ("job downtime (s)", "30.0f", lambda q: (q.get("parallelism") or {}).get("downtime_total_s")),
        ("distinct job ids", "30d", lambda q: (q.get("parallelism") or {}).get("distinct_job_ids")),
    ):
        print(f"\n  {metric}")
        for name in names:
            cells = []
            for _, queries in runs:
                q = next((x for x in queries if x["name"] == name), None)
                value = getter(q) if q else None
                cells.append(format(value, spec) if value is not None else f"{'-':>30}")
            print(f"    {name[:34]:<34} " + " ".join(cells))
    print()
    print("  Reading this table: a stateless query that emitted substantially MORE sink records than the")
    print("  same query in another run reprocessed part of the topic. With upgradeMode: stateless and")
    print("  OffsetsInitializer.earliest() every autoscaler rescale restarted the source from offset 0, so")
    print("  those runs' latency and lag figures describe overlapping replays, not burst behaviour.")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("run_dirs", nargs="+", help="benchmark_results/<run_dir> (one or more)")
    ap.add_argument("--compare", action="store_true", help="also print a side-by-side comparison table")
    ap.add_argument("--json", help="write the full analysis to this JSON file")
    ap.add_argument(
        "--pod-prefix",
        default=None,
        help="pod-name prefix for the engine in the resource table. Defaults to "
        "the engine of whichever system run_metadata names ("
        + ", ".join(f"{k} -> {v}" for k, v in ENGINE_POD_PREFIX.items())
        + "). Override to measure something else, e.g. --pod-prefix kafka-tcp-bridge "
        "to size the NebulaStream ingestion bridge separately from the worker.",
    )
    args = ap.parse_args()

    runs = []
    for run_dir in args.run_dirs:
        if not os.path.isdir(run_dir):
            print(f"ERROR: not a directory: {run_dir}", file=sys.stderr)
            continue
        query_dirs = sorted(
            p
            for p in glob.glob(os.path.join(run_dir, "*"))
            # not os.path.islink: tidy_benchmark_results.py leaves a symlink at
            # every old query-directory name so existing paths keep working;
            # following them would count each query twice.
            if os.path.isdir(p)
            and not os.path.islink(p)
            and os.path.basename(p) not in ("run_metadata", "config_snapshot")
            # rendered thesis figures (render_thesis_figures.py), not a query
            and not os.path.basename(p).startswith("figures")
        )
        if query_dirs:
            queries = [analyse_query(q, pod_prefix=args.pod_prefix) for q in query_dirs]
        else:
            # Multi-query layout: ONE deployment served every query at once, so
            # there is one run directory with one timeline, one resource series
            # and one latency log per query (latency_output_q3.log.gz).
            # Everything except latency is genuinely shared here -- unlike the
            # sequential suites, where each query got its own run -- so the
            # per-query rows repeat the same load and CPU by construction.
            logs = sorted(glob.glob(os.path.join(run_dir, "latency_output_*.log*")))
            queries = [
                analyse_query(
                    run_dir,
                    pod_prefix=args.pod_prefix,
                    latency_path=log,
                    name=os.path.basename(log)[len("latency_output_"):].split(".")[0],
                )
                for log in logs
            ]
            if logs:
                print(f"note: {os.path.basename(run_dir.rstrip('/'))} is a multi-query run "
                      f"({len(logs)} queries on one deployment); load, phases and CPU are "
                      "shared, not measured per query", file=sys.stderr)
        runs.append((run_dir, queries))
        print_run(run_dir, queries)

    if args.compare and len(runs) > 1:
        print_comparison(runs)

    if args.json:
        with open(args.json, "w") as fh:
            json.dump(
                [{"run": r, "queries": q} for r, q in runs], fh, indent=2, default=str
            )
        print(f"\nFull analysis written to {args.json}")

    return 0 if runs else 1


if __name__ == "__main__":
    sys.exit(main())
