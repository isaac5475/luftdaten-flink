#!/usr/bin/env python3
"""Pairwise-comparison data for the thesis evaluation chapter -- extraction pass.

    venv/bin/python3 comparisons/extract_metrics.py [--jobs 20]

Reads the four thesis setups (paths in RUNS below), computes per query and
phase the latency percentiles, backlog, recovery and resource numbers, and
writes

    comparisons/data/metrics.csv        tidy table, one row per
                                        (setup, query, phase_method, phase)
    comparisons/data/timelines.json     5 s production-time latency bins,
                                        burst windows, restart intervals
    comparisons/data/runs_used.tsv      which run directory every row came from

No new metric definitions: everything is a call into analyze_all_results.py
(load_latency, classify_phases / datagen_schedule_phases, burst_windows,
steady_state_latency, latency_recovery, backlog_by_burst, load_resources,
load_pending_series) or into plot_benchmark_timeline.py for the F-Auto restart
intervals. The per-burst bucketing is the one of the two scripts the thesis
numbers came from:
  broker  -- F-Static/rerun_20261028_watermarkfix/analyze_per_burst_broker.py
             (burst windows = burst_windows(classify_phases(Kafka log-end curve)))
  schedule -- NES-Dist/analyze_per_burst.py
             (burst windows = burst_windows(datagen_schedule_phases(run config)))
A record belongs to burst j if its PRODUCTION time (recv - latency) falls in
[start_j, end_j). steady = steady_state_latency() (baseline-produced, >= 30 s
after any burst end). overall = the whole latency file.
"""
import argparse
import bisect
import csv
import glob
import json
import os
import sys
from multiprocessing import Pool

HERE = os.path.dirname(os.path.abspath(__file__))
FLINK = os.path.dirname(HERE)
NES = os.path.join(os.path.dirname(FLINK), "NebulaStreamBenchmarking")
sys.path.insert(0, FLINK)

import analyze_all_results as a  # noqa: E402

QUERIES = {
    "Q1": "Q1AQIHazardLevelStatelessFilterSPS30",
    "Q2": "Q2CoarseParticleDominanceFilterSPS30",
    "Q3": "Q3TumblingWindowMapSPS30",
    "Q4": "Q4SlidingWindowFilterSPS30",
    "Q5": "Q5SlidingWindowExtendedAverageFilter",
}

# Resolved through the renamed dirs (the old names are symlinks to these).
RUNS = {
    "F-Static": os.path.join(FLINK, "benchmark_results", "F-Static"),
    "F-Auto": os.path.join(FLINK, "benchmark_results", "F-Auto"),
    "NES-Single": os.path.join(NES, "benchmark_results", "NES-Single"),
    "NES-Dist": os.path.join(NES, "benchmark_results", "NES-Dist"),
}
# NES-Single Q2/Q3/Q5 started on a warm worker (heap left by an earlier query).
# Q3/Q5 memory comes from the fresh-worker supplement, Q2 is not attributable.
NES_SINGLE_MEM = {
    "Q3": os.path.join(NES, "benchmark_results", "NES-Single_fresh-worker_Q3-Q5", QUERIES["Q3"]),
    "Q5": os.path.join(NES, "benchmark_results", "NES-Single_fresh-worker_Q3-Q5", QUERIES["Q5"]),
}

# Every setup and every pair uses the generator schedule (datagenTimestamp) as
# THE phase definition (primary=True), with t = 0 at the run's FIRST GENERATED
# RECORD: the smallest datagenTimestamp in its sink output (investigations/
# anchor_check.md shows it is dataset row 0 wherever that can be checked, and
# that every burst boundary then lands within 0.03 s of the schedule).
# Reference rows (primary=False): the same schedule anchored at run_metadata
# production_start_epoch (run.sh stamps it 4-6 s late), and the Kafka-measured
# windows for the setups that have Kafka; NES-Dist has none.
METHODS = {
    "F-Static": ["schedule", "schedule_meta", "broker"],
    "F-Auto": ["schedule", "schedule_meta", "broker"],
    "NES-Single": ["schedule", "schedule_meta", "broker"],
    "NES-Dist": ["schedule", "schedule_meta"],
}
PRIMARY = "schedule"
METHOD_LABEL = {
    "broker": "kafka_log_end_offset (classify_phases)",
    "schedule": "datagen_schedule, t0 = first datagenTimestamp",
    "schedule_meta": "datagen_schedule, t0 = production_start_epoch (superseded)",
}

FIELDS = ["setup", "query", "phase", "phase_method", "primary", "p50", "p95", "mean", "n_records",
          "cpu_mean_m", "cpu_peak_m", "mem_mean_mib", "mem_peak_mib",
          "backlog_peak", "backlog_lower_bound", "backlog_source", "backlog_peak_at_s",
          "recovery_s", "latency_recovery_s", "output_tuples",
          "burst_start_s", "burst_end_s", "run_dir", "notes"]

BIN_S = 5
MIN_BIN = 20  # fewer records in a 5 s bin -> no p50/p95 point for that bin


def flink_restarts(qdir):
    """F-Auto restart intervals [(start_epoch, end_epoch)], the same way the
    thesis overlay figure draws them (plot_query_overlay.Query)."""
    import plot_benchmark_timeline as pbt

    timeline = pbt.find_timeline_path(qdir)
    start, end = pbt.run_window(qdir)
    events = pbt.load_job_events(timeline, start, end)
    par = pbt.load_parallelism(pbt.newest(os.path.join(qdir, "parallelism_*.csv")))
    run_end = par["ts"].max() if not par.empty else end
    out = []
    for iv in pbt.restart_intervals(events, run_end=run_end):
        if iv["open"]:
            _, back = pbt.rest_running_view(par, iv["start"])
            if back is not None:
                iv["end"] = back
        out.append((iv["start"].timestamp(), iv["end"].timestamp()))
    return out


def complete_pending_series(qdir):
    """load_pending_series(), but dropping any poll that did not sum every source
    subtask (pending_subtasks found < N). In the F-Auto Q3-Q5 reruns no non-NA
    value is incomplete; the filter only guards the assumption."""
    tp = a.newest(os.path.join(qdir, "throughput_*.csv"))
    if not tp:
        return [], 0
    dropped = 0
    keep = set()
    with open(tp, newline="") as fh:
        for row in csv.DictReader(fh):
            if not str(row.get("vertex_name", "")).startswith("Source"):
                continue
            if row.get("pending_records") in (None, "", "NA"):
                continue
            sub = row.get("pending_subtasks")
            if sub and "/" in sub:
                x, n = sub.split("/")
                if x.isdigit() and n.isdigit() and int(x) < int(n):
                    dropped += 1
                    continue
            keep.add(row["timestamp"])
    series = a.load_pending_series(tp)
    if dropped:
        keep_t = {a.parse_iso_epoch(t) for t in keep}
        series = [(t, v) for t, v in series if t in keep_t]
    return series, dropped


def describe_or_none(values):
    d = a.describe(values)
    return d


def bins(prod_rel, lat):
    import numpy as np
    import pandas as pd

    df = pd.DataFrame({"b": (np.floor(prod_rel / BIN_S) * BIN_S), "l": lat})
    g = df.groupby("b")["l"]
    out = pd.DataFrame({"n": g.size(), "p50": g.quantile(0.5), "p95": g.quantile(0.95)})
    out = out[out["n"] >= MIN_BIN]
    return {"t": out.index.tolist(), "p50": out["p50"].tolist(),
            "p95": out["p95"].tolist(), "n": out["n"].tolist()}


def analyse(job):
    setup, q = job
    import numpy as np

    qdir = os.path.join(RUNS[setup], QUERIES[q])
    meta = a.load_metadata(qdir)
    dg = meta.get("datagen", {})
    data_rate = dg.get("data_rate_per_period_total") or dg.get("data_rate_per_period")
    period_s = dg["period_ms"] / 1000.0
    design_mean = data_rate / period_s

    recv, lat, bad = a.load_latency(a.find_latency_log(qdir))
    samples, _ = a.load_input_curve(a.find_timeline_csv(qdir))
    t0_meta = a.production_epoch(meta, samples)
    lat_np = np.asarray(lat, dtype=float)
    prod = (np.asarray(recv, dtype=float) - lat_np) / 1000.0
    # t = 0: the first generated record (smallest datagenTimestamp delivered).
    # Every relative time below (windows, restarts, sink gaps, bins) uses it.
    t0 = float(prod.min())

    # ---------------------------------------------------------- resources
    prefix = a.engine_prefix(meta)
    res = a.load_resources(a.newest(os.path.join(qdir, "resources_*.csv")), prefix=prefix)
    mem_note = ""
    mem_res = res
    if setup == "NES-Single" and q in NES_SINGLE_MEM:
        mdir = NES_SINGLE_MEM[q]
        mem_res = a.load_resources(a.newest(os.path.join(mdir, "resources_*.csv")), prefix=prefix)
        mem_note = f"memory from fresh-worker supplement {os.path.relpath(mdir, NES)}"
    elif setup == "NES-Single" and q == "Q2":
        mem_res = None
        mem_note = "memory NA: worker started warm (heap of an earlier query), not attributable"

    # ---------------------------------------------------------- backlog source
    restarts = flink_restarts(qdir) if setup == "F-Auto" else []
    if setup == "F-Static":
        pending, dropped = complete_pending_series(qdir)
        backlog_src = "pendingRecords"
        backlog_na_note = ""
    elif setup == "F-Auto" and q in ("Q3", "Q4", "Q5"):
        pending, dropped = complete_pending_series(qdir)
        backlog_src = "pendingRecords (NA during restarts)"
        backlog_na_note = ""
    elif setup == "F-Auto":
        pending, dropped = [], 0
        backlog_src = "NA"
        backlog_na_note = ("backlog NA: pendingRecords incomplete after source scale-up "
                           "(poller cached subtask ids, fixed 2026-10-12)")
    elif setup == "NES-Single":
        pending, dropped = [], 0
        backlog_src = "NA"
        backlog_na_note = ("backlog NA: no engine pendingRecords; broker lag belongs to the "
                           "kafka-tcp-bridge consumer group, not the engine")
    else:
        pending, dropped = [], 0
        backlog_src = "NA"
        backlog_na_note = "backlog NA: no Kafka in this topology"

    rows, timeline = [], {}
    base = {"setup": setup, "query": q, "run_dir": qdir}
    first_pending_t = pending[0][0] if pending else None

    for method in METHODS[setup]:
        if method == "broker":
            phases = a.classify_phases(samples, design_mean)
        else:
            anchor = t0 if method == "schedule" else t0_meta
            phases = a.datagen_schedule_phases(
                design_mean_rate=design_mean, period_s=period_s,
                duration_s=float(dg["duration_seconds"]),
                fraction=float(dg["burst_fraction"]),
                distribution=float(dg["burst_distribution"]), t0=anchor)
        windows = a.burst_windows(phases)
        steady = a.steady_state_latency(recv, lat, phases, windows)
        lat_rec = a.latency_recovery(recv, lat, windows, (steady or {}).get("p95"))
        blog = a.backlog_by_burst(pending, windows) if pending else []
        mlabel = METHOD_LABEL[method]
        base = {"setup": setup, "query": q, "run_dir": qdir, "primary": method == PRIMARY}

        for j, (ws, we) in enumerate(windows):
            sel = (prod >= ws) & (prod < we)
            d = a.describe(lat_np[sel].tolist())
            row = dict(base, phase=f"burst{j + 1}", phase_method=mlabel,
                       burst_start_s=round(ws - t0, 1), burst_end_s=round(we - t0, 1))
            if d:
                row.update(p50=d["p50"], p95=d["p95"], mean=d["mean"], n_records=d["n"])
            notes = []
            b = blog[j] if j < len(blog) else None
            if b:
                stop = windows[j + 1][0] if j + 1 < len(windows) else float("inf")
                lo = ws - 15  # backlog_by_burst's lead_s
                hit = [r for r in restarts if r[0] < stop and r[1] > lo]
                lower = False
                if hit:
                    lower = True
                    notes.append("restart in burst+drain window: pendingRecords NA "
                                 "during restart, peak is the max of the values outside it "
                                 f"(restart {hit[0][0] - t0:.0f}-{hit[0][1] - t0:.0f}s)")
                if first_pending_t is not None and first_pending_t > ws:
                    lower = True
                    notes.append(f"pendingRecords first reported at {first_pending_t - t0:.0f}s, "
                                 f"after burst start {ws - t0:.0f}s")
                row.update(backlog_peak=b["peak"], backlog_peak_at_s=round(b["peak_at_s"] - t0, 1),
                           backlog_lower_bound=lower, backlog_source=backlog_src,
                           recovery_s=b["recovery_s"])
            else:
                row.update(backlog_source=backlog_src)
                if backlog_na_note:
                    notes.append(backlog_na_note)
            lr = lat_rec[j] if j < len(lat_rec) else None
            if lr is not None:
                row["latency_recovery_s"] = lr["recovery_s"]
            row["notes"] = "; ".join(notes)
            rows.append(row)

        # baseline = every record produced in a baseline-labelled phase, both
        # intervals merged (NES-Dist/analyze_per_burst.py; analyze_per_burst_broker.py)
        pst = [ph[0] for ph in phases]
        idx = np.searchsorted(np.asarray(pst), prod, side="right") - 1
        lab = np.array([ph[2] == "baseline" for ph in phases] + [False])
        pend = np.array([ph[1] for ph in phases] + [0.0])
        ok = (idx >= 0) & lab[idx] & (prod < pend[idx])
        d = a.describe(lat_np[ok].tolist())
        if d:
            rows.append(dict(base, phase="baseline", phase_method=mlabel, p50=d["p50"],
                             p95=d["p95"], mean=d["mean"], n_records=d["n"],
                             notes="all baseline-produced records, both intervals merged"))
        if steady:
            rows.append(dict(base, phase="steady", phase_method=mlabel, p50=steady["p50"],
                             p95=steady["p95"], mean=steady["mean"], n_records=steady["n"],
                             notes="steady_state_latency(): baseline-produced, >=30 s after a burst end"))
        timeline[method] = {"windows": [(ws - t0, we - t0) for ws, we in windows]}

    d = a.describe(lat)
    notes = []
    if bad:
        notes.append(f"{bad} torn latency lines rejected by load_latency")
    if mem_note:
        notes.append(mem_note)
    if dropped:
        notes.append(f"{dropped} incomplete pendingRecords polls dropped")
    for method in METHODS[setup]:
        base = {"setup": setup, "query": q, "run_dir": qdir, "primary": method == PRIMARY}
        rows.append(dict(base, phase="overall", phase_method=METHOD_LABEL[method],
                         p50=d["p50"], p95=d["p95"], mean=d["mean"], n_records=d["n"],
                         cpu_mean_m=(res or {}).get("cpu_mean_m"),
                         cpu_peak_m=(res or {}).get("cpu_peak_m"),
                         mem_mean_mib=(mem_res or {}).get("mem_mean_mi"),
                         mem_peak_mib=(mem_res or {}).get("mem_peak_mi"),
                         output_tuples=len(lat), backlog_source=backlog_src,
                         notes="; ".join(notes)))

    timeline["bins"] = bins(prod - t0, lat_np)
    timeline["restarts"] = [(s - t0, e - t0) for s, e in restarts]
    # No-sink-output intervals: consecutive sink receive times more than
    # GAP_THRESHOLD_S apart (the gap rule of coverage()), from the last record
    # before the gap to the first after it.
    r = np.sort(np.asarray(recv, dtype=np.int64))
    gi = np.nonzero(np.diff(r) > a.GAP_THRESHOLD_S * 1000)[0]
    timeline["sink_gaps"] = [(r[i] / 1000.0 - t0, r[i + 1] / 1000.0 - t0) for i in gi]
    timeline["sink_first_last"] = (r[0] / 1000.0 - t0, r[-1] / 1000.0 - t0)
    timeline["t0"] = t0
    timeline["t0_production_start_epoch"] = t0_meta
    return setup, q, rows, timeline


def cell(v):
    if v is None:
        return "NA"
    if isinstance(v, float):
        return "NA" if v != v else round(v, 2)
    return v


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--jobs", type=int, default=20)
    args = ap.parse_args()
    out = os.path.join(HERE, "data")
    os.makedirs(out, exist_ok=True)
    jobs = [(s, q) for s in RUNS for q in QUERIES]
    with Pool(args.jobs) as pool:
        results = pool.map(analyse, jobs)

    order = {s: i for i, s in enumerate(RUNS)}
    phase_order = {"burst1": 0, "burst2": 1, "baseline": 2, "steady": 3, "overall": 4}
    rows = [r for _, _, rs, _ in results for r in rs]
    rows.sort(key=lambda r: (order[r["setup"]], r["query"], not r["primary"],
                             phase_order.get(r["phase"], 9)))
    with open(os.path.join(out, "metrics.csv"), "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=FIELDS, restval="NA")
        w.writeheader()
        for r in rows:
            w.writerow({k: cell(r.get(k, "NA")) for k in FIELDS})

    tl = {f"{s}|{q}": t for s, q, _, t in results}
    with open(os.path.join(out, "timelines.json"), "w") as fh:
        json.dump(tl, fh)

    with open(os.path.join(out, "runs_used.tsv"), "w") as fh:
        fh.write("setup\tquery\trun_dir\tresolved\n")
        for s, q in jobs:
            p = os.path.join(RUNS[s], QUERIES[q])
            fh.write(f"{s}\t{q}\t{p}\t{os.path.realpath(p)}\n")
        for q, p in NES_SINGLE_MEM.items():
            fh.write(f"NES-Single(memory)\t{q}\t{p}\t{os.path.realpath(p)}\n")
    print(f"wrote {len(rows)} rows to {out}/metrics.csv")


if __name__ == "__main__":
    main()
