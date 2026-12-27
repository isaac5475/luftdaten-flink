#!/usr/bin/env python3
"""Where do the output-count differences between setups come from?

    venv/bin/python3 comparisons/investigations/output_counts.py DATASET_DIR > comparisons/investigations/output_counts.md

DATASET_DIR holds copies of the files the generators read on the minikube node
(/home/docker/dataset: data.csv, data_0.csv, data_1.csv, data_2.csv), taken out
of the stopped node container with `docker cp` -- nothing in the archived runs
is modified.

Method: recompute every query from the dataset rows the generators actually
sent, and compare with what each run's sink received.
  * datagen discards the first line of every file it loads. data.csv has no
    header, so its line 1 (a reading) is never sent; split_dataset.sh copies that
    same line to the top of every part as a placeholder, so the parts lose nothing
    more. It then sends data_rate_per_period rows per period, in file order,
    for duration/period periods. NES-Single/F-Static send rows 1..30,265,012 of
    data.csv; each NES-Dist instance sends rows 1..10,080,000 of its part.
  * Production time of row k (0-based among sent rows) follows the generator
    schedule (datagen_schedule_phases): 70% of a period's quota evenly in the first
    90 s, 30% evenly in the remaining 210 s.
  * Q1/Q2 outputs carry sensor_id and the filtered values, so individual output
    tuples are matched (multiset) to dataset rows. Q3-Q5 outputs carry only the
    aggregates; there the expected window COUNT is recomputed (tumbling 1 min;
    sliding 1 h / 10 min with the HAVING clauses of the NES query files) and the
    outputs are compared per production-time interval.
"""
import gzip
import json
import glob
import os
import sys
from collections import Counter

import numpy as np
import pandas as pd

FLINK = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
NES = os.path.join(os.path.dirname(FLINK), "NebulaStreamBenchmarking", "benchmark_results")
RUNS = {
    "F-Static": os.path.join(FLINK, "benchmark_results", "F-Static"),
    "F-Auto": os.path.join(FLINK, "benchmark_results", "F-Auto"),
    "NES-Single": os.path.join(NES, "NES-Single"),
    "NES-Dist": os.path.join(NES, "NES-Dist"),
}
QN = {"Q1": "Q1AQIHazardLevelStatelessFilterSPS30", "Q2": "Q2CoarseParticleDominanceFilterSPS30",
      "Q3": "Q3TumblingWindowMapSPS30", "Q4": "Q4SlidingWindowFilterSPS30",
      "Q5": "Q5SlidingWindowExtendedAverageFilter"}
COLS = {0: "sensor", 6: "p1", 8: "p2", 9: "p0", 13: "n1", 14: "n05", 15: "ts", 16: "t"}
PERIOD_S, BURST_FRAC, BURST_DIST = 300.0, 0.7, 0.3


def load(path):
    df = pd.read_csv(path, header=None, usecols=list(COLS), names=None,
                     dtype={0: np.int64, 16: np.int64}, float_precision="round_trip")
    df.columns = [COLS[c] for c in sorted(COLS)]
    return df


def sched_time(k, quota):
    """Production time (s after start) of the k-th sent row (0-based)."""
    k = np.asarray(k, dtype=np.float64)
    period = np.floor(k / quota)
    r = k - period * quota
    nb = BURST_FRAC * quota
    t = np.where(r < nb, r / nb * (BURST_DIST * PERIOD_S),
                 BURST_DIST * PERIOD_S + (r - nb) / (quota - nb) * ((1 - BURST_DIST) * PERIOD_S))
    return period * PERIOD_S + t


def phase_of(t):
    t = np.asarray(t)
    out = np.full(t.shape, "baseline", dtype=object)
    out[((t >= 0) & (t < 90)) | ((t >= 300) & (t < 390))] = "burst"
    return out


def q1_mask(d):
    return (np.floor(d.p1) >= 55.0) | (np.floor(d.p2 * 10.0) / 10.0 >= 12.1)


def q2_mask(d):
    return (d.p1 > 0.0) & (d.p0 / d.p1 < 0.9)


def keys_q1(d):
    return list(zip(d.sensor.astype(int), np.round(d.p1 * 100).astype(int), np.round(d.p2 * 100).astype(int)))


def keys_q2(d):
    return list(zip(d.sensor.astype(int), np.round(d.p0 * 100).astype(int), np.round(d.p1 * 100).astype(int)))


def read_output(setup, q):
    """[(key, production_epoch_ms)] for NES Q1/Q2 lines: lat,sensor,a,b,[ratio,]datagen,recv."""
    path = os.path.join(RUNS[setup], QN[q], "latency_output.log.gz")
    keys, prod = [], []
    bad = 0
    with gzip.open(path, "rt", errors="replace") as fh:
        for line in fh:
            p = line.rstrip("\n").split(",")
            try:
                s, a, b = int(p[1]), round(float(p[2]) * 100), round(float(p[3]) * 100)
                dg = int(p[-2])
            except (ValueError, IndexError):
                bad += 1
                continue
            keys.append((s, a, b))
            prod.append(dg)
    return keys, prod, bad


def t0_of(setup, q):
    f = sorted(glob.glob(os.path.join(RUNS[setup], QN[q], "run_metadata", "*.json")))[-1]
    return float(json.load(open(f))["production_start_epoch"])


def prod_times(setup, q):
    """Production time (s after t0) of every output line, from its datagen timestamp."""
    path = os.path.join(RUNS[setup], QN[q], "latency_output.log.gz")
    t0 = t0_of(setup, q)
    out = []
    with gzip.open(path, "rt", errors="replace") as fh:
        for line in fh:
            p = line.rstrip("\n").split(",")
            try:
                dg = int(p[-2])
            except (ValueError, IndexError):
                continue
            if 1_000_000_000_000 <= dg < 10_000_000_000_000:
                out.append(dg / 1000.0 - t0)
    return np.asarray(out)


REGIONS = [("burst 1 [0,90)", 0, 90), ("baseline 1 [90,300)", 90, 300), ("burst 2 [300,390)", 300, 390),
           ("baseline 2 [390,570)", 390, 570), ("last 30 s [570,600)", 570, 600),
           ("after 600 s / before 0", None, None)]


def region_counts(t):
    t = np.asarray(t)
    res = []
    for name, a, b in REGIONS:
        if a is None:
            res.append(int(((t >= 600) | (t < 0)).sum()))
        else:
            res.append(int(((t >= a) & (t < b)).sum()))
    return res


def window_counts(df, tcol_ms, quota, kind):
    """Expected windows for Q3 (tumbling 1 min) or Q4/Q5 (sliding 1 h / 10 min + HAVING).
    Returns production time (s) of each emitted window = schedule time of its last row."""
    d = df
    if kind == "Q3":
        g = d.groupby(["sensor", d.t // 60_000])["k"].max()
        return sched_time(g.values, quota)
    b = d.t // 600_000
    agg = d.assign(b=b).groupby(["sensor", "b"]).agg(
        p2=("p2", "sum"), n1=("n1", "sum"), n05=("n05", "sum"), ts=("ts", "sum"),
        c=("p2", "size"), k=("k", "max")).reset_index()
    parts = []
    for off in range(6):
        a = agg.copy()
        a["w"] = a.b - off  # window starting at bucket w covers buckets w..w+5
        parts.append(a)
    w = pd.concat(parts).groupby(["sensor", "w"]).agg(
        p2=("p2", "sum"), n1=("n1", "sum"), n05=("n05", "sum"), ts=("ts", "sum"),
        c=("c", "sum"), k=("k", "max"))
    avg = w[["p2", "n1", "n05", "ts"]].div(w.c, axis=0)
    if kind == "Q4":
        m = avg.n05 > 150.0
    else:
        m = (avg.p2 > 18.0) & (avg.n1 > 120.0) & (avg.n05 > 140.0) & (avg.ts < 0.49)
    return sched_time(w.k[m].values, quota)


def main():
    ddir = sys.argv[1]
    full = load(os.path.join(ddir, "data.csv")).iloc[1:].reset_index(drop=True)
    full["k"] = np.arange(len(full))
    QS = 15_132_506
    parts, parts_sent, parts_unsent, first_lines = [], [], [], []
    QD = 5_040_000
    for i in range(3):
        p = load(os.path.join(ddir, f"data_{i}.csv"))
        first_lines.append(p.iloc[:1])
        p = p.iloc[1:].reset_index(drop=True)
        p["k"] = np.arange(len(p))
        parts.append(p)
        parts_sent.append(p.iloc[:2 * QD])
        parts_unsent.append(p.iloc[2 * QD:])
    sent_d = pd.concat(parts_sent)
    unsent_d = pd.concat(parts_unsent)
    first_d = pd.concat(first_lines)
    sent_s = full.iloc[:2 * QS]

    print("# Output-count differences: NES-Dist vs NES-Single, and Q3 across setups\n")
    print("Generated by `comparisons/investigations/output_counts.py` from copies of the "
          "generator input files. No run data was changed.\n")
    print("## What the generators send\n")
    print(f"- data.csv: {len(full) + 1:,} lines; datagen discards line 1 and sends "
          f"2 x 15,132,506 = {len(sent_s):,} rows (all of the remaining {len(full):,}).")
    for i in range(3):
        print(f"- data_{i}.csv: {len(parts[i]) + 1:,} lines; line 1 discarded, "
              f"2 x 5,040,000 = 10,080,000 rows sent, **{len(parts_unsent[i]):,} rows never sent** "
              f"(event time {pd.to_datetime(parts_unsent[i].t.min(), unit='ms')} .. "
              f"{pd.to_datetime(parts_unsent[i].t.max(), unit='ms')}).")
    print(f"- NES-Dist therefore sends {len(sent_d):,} rows vs {len(sent_s):,}: "
          f"{len(unsent_d):,} rows at the END of each sensor part (the latest readings) are "
          f"never generated -- 3 x 5,040,000 = 15,120,000 per period vs 15,132,506. (Each "
          f"part's discarded line 1 is a placeholder copy of data.csv's own discarded line 1, "
          f"see split_dataset.sh, so nothing else differs.)")
    tail_s = sched_time(np.arange(2 * QS - len(unsent_d), 2 * QS), QS)
    print(f"- In NES-Single the same {len(unsent_d):,} readings sit at the very end of the "
          f"schedule (production time {tail_s.min():.1f}-{tail_s.max():.1f} s, last baseline).\n")

    print("## Q1 / Q2: tuple-level match\n")
    print("| query | dataset, all rows | dataset, rows NES-Dist sent | NES-Single output | NES-Dist output "
          "| Single − Dist | predicted (unsent rows + 2 first lines) | NES-Single vs dataset | NES-Dist vs its sent rows |")
    print("|---|---|---|---|---|---|---|---|---|")
    detail = []
    for q, mask, kf in (("Q1", q1_mask, keys_q1), ("Q2", q2_mask, keys_q2)):
        gt_full = full[mask(full)]
        gt_sent = sent_d[mask(sent_d)]
        pred = unsent_d[mask(unsent_d)]
        ks, ps, bs = read_output("NES-Single", q)
        kd, pdd, bd = read_output("NES-Dist", q)
        cs, cd = Counter(ks), Counter(kd)
        cgf, cgs = Counter(kf(gt_full)), Counter(kf(gt_sent))
        miss_s = cgf - cs   # rows the dataset says pass, NES-Single never emitted
        extra_s = cs - cgf
        miss_d = cgs - cd
        extra_d = cd - cgs
        print(f"| {q} | {len(gt_full):,} | {len(gt_sent):,} | {len(ks):,} | {len(kd):,} | "
              f"{len(ks) - len(kd):+,} | {len(pred):,} | "
              f"−{sum(miss_s.values()):,} / +{sum(extra_s.values()):,} | "
              f"−{sum(miss_d.values()):,} / +{sum(extra_d.values()):,} |")
        # where are the lost tuples? map each missing key to its dataset rows (last
        # occurrences first is arbitrary; keys are near-unique, report ambiguity)
        for label, miss, src, quota in (("NES-Single", miss_s, gt_full, QS),
                                        ("NES-Dist", miss_d, gt_sent, QD)):
            if not miss:
                detail.append(f"- {q} {label}: no tuple missing against the rows it was sent.")
                continue
            kk = kf(src)
            idx = {}
            for key, k in zip(kk, src.k.values):
                idx.setdefault(key, []).append(k)
            ts, amb = [], 0
            for key, n in miss.items():
                ks_ = idx.get(key, [])
                amb += len(ks_) > n
                ts += list(sched_time(np.array(ks_[:n]), quota))
            rc = region_counts(ts)
            detail.append(f"- {q} {label}: {sum(miss.values()):,} missing, by scheduled production time: "
                          + ", ".join(f"{n} {c:,}" for (n, _, _), c in zip(REGIONS, rc))
                          + (f" ({amb} keys ambiguous, first occurrences used)" if amb else ""))
    print()
    print("\n".join(detail))
    print()

    print("## Q3-Q5: expected window counts\n")
    print("Expected = windows recomputed from the rows each setup was sent (Q3: distinct "
          "(sensor, minute); Q4/Q5: 1 h windows every 10 min that contain >= 1 row and pass "
          "HAVING). Counted per region of PRODUCTION time of the window's last row (generator "
          "schedule); the outputs are counted per region of their own datagen timestamp "
          "(MAX(datagenTimestamp) of the window in both systems).\n")
    for q in ("Q3", "Q4", "Q5"):
        exp_s = window_counts(sent_s, "t", QS, q)
        exp_d = np.concatenate([window_counts(p, "t", QD, q) for p in parts_sent])
        print(f"### {q}\n")
        print("| | " + " | ".join(n for n, _, _ in REGIONS) + " | total |")
        print("|---|" + "---|" * (len(REGIONS) + 1))
        print(f"| expected, all rows (Single/Flink input) | " + " | ".join(f"{c:,}" for c in region_counts(exp_s))
              + f" | {len(exp_s):,} |")
        for setup in ("NES-Single", "F-Static", "F-Auto"):
            t = prod_times(setup, q)
            rc = region_counts(t)
            print(f"| {setup} output | " + " | ".join(f"{c:,}" for c in rc) + f" | {len(t):,} |")
        print(f"| expected, rows NES-Dist sent | " + " | ".join(f"{c:,}" for c in region_counts(exp_d))
              + f" | {len(exp_d):,} |")
        t = prod_times("NES-Dist", q)
        print(f"| NES-Dist output | " + " | ".join(f"{c:,}" for c in region_counts(t)) + f" | {len(t):,} |")
        print()

    # Q3 per 10 s for the Flink deficit / F-Auto decomposition
    print("### Q3 per 10 s of production time (output − expected, all-rows input)\n")
    exp = window_counts(sent_s, "t", QS, "Q3")
    edges = np.arange(-10, 900, 10)
    he, _ = np.histogram(exp, edges)
    rows = {}
    for setup in ("NES-Single", "F-Static", "F-Auto"):
        h, _ = np.histogram(prod_times(setup, "Q3"), edges)
        rows[setup] = h - he
    print("| bin start (s) | expected | NES-Single | F-Static | F-Auto |")
    print("|---|---|---|---|---|")
    for i, e in enumerate(edges[:-1]):
        if he[i] == 0 and all(rows[s][i] == 0 for s in rows):
            continue
        print(f"| {e} | {he[i]:,} | {rows['NES-Single'][i]:+,} | {rows['F-Static'][i]:+,} | {rows['F-Auto'][i]:+,} |")
    for s in rows:
        d = rows[s]
        print(f"\n{s}: sum of negative bins {d[d < 0].sum():+,}, sum of positive bins {d[d > 0].sum():+,}")


if __name__ == "__main__":
    main()
