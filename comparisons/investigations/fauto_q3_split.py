#!/usr/bin/env python3
"""F-Auto Q3: where do the windows that were never emitted come from?

    venv/bin/python3 comparisons/investigations/fauto_q3_split.py DATASET_DIR > comparisons/investigations/fauto_q3_split.md

Read-only. Measured inputs:
  * the dataset rows the generator sent -> every expected Q3 window (sensor x
    event minute) and the row index of its last record;
  * the generator's actual timing (datagenTimestamp vs row index, measured on
    F-Static Q1, whose outputs identify their input row; anchor_check.md shows the
    pacing is identical in every Flink run) -> production time of every window;
  * the F-Auto Q3 sink output: (datagenTimestamp ms, value) per window, where
    replayed duplicates repeat both exactly -> distinct windows emitted;
  * the per-partition kafka_lag polls (committed offset, log-end offset) ->
    the records still in Kafka at the end, and the production time at which each
    partition's committed position was written.
The same reconciliation is run on F-Static Q3 and NES-Single Q3 as a control.
"""
import glob
import gzip
import json
import os
import re
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import dataset_cache  # noqa: E402
from nes_dist_losses import sched_time  # noqa: E402

FLINK = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
NESR = os.path.join(os.path.dirname(FLINK), "NebulaStreamBenchmarking", "benchmark_results")
Q3 = "Q3TumblingWindowMapSPS30"
Q1 = "Q1AQIHazardLevelStatelessFilterSPS30"
RUNS = {"F-Auto": os.path.join(FLINK, "benchmark_results", "F-Auto", Q3),
        "F-Static": os.path.join(FLINK, "benchmark_results", "F-Static", Q3),
        "NES-Single": os.path.join(NESR, "NES-Single", Q3)}
QS = 15_132_506
BIN = 0.5


def pacing(full):
    """Actual production time (s after row 0) as a function of schedule time, from F-Static Q1."""
    rows = []
    with gzip.open(os.path.join(FLINK, "benchmark_results", "F-Static", Q1, "latency_output.log.gz"), "rt") as fh:
        for line in fh:
            m = re.search(r"P1: ([\d.]+), P2: ([\d.]+), Timestamp: (\d+),(\d+),(\d+)", line)
            if m:
                rows.append((round(float(m[1]) * 100), round(float(m[2]) * 100), int(m[3]), int(m[4])))
    out = pd.DataFrame(rows, columns=["a", "b", "t", "dg"])
    g = full[(np.floor(full.p1) >= 55.0) | (np.floor(full.p2 * 10.0) / 10.0 >= 12.1)]
    gk = pd.DataFrame({"a": np.round(g.p1 * 100).astype(np.int64).values,
                       "b": np.round(g.p2 * 100).astype(np.int64).values,
                       "t": g.t.values, "k": g.k.values}).drop_duplicates(["a", "b", "t"], keep=False)
    mo = out.merge(gk, on=["a", "b", "t"])
    st = sched_time(mo.k.values, QS)
    act = mo.dg.values / 1000.0 - out.dg.min() / 1000.0
    edges = np.arange(0, 600.5, BIN)
    idx = np.digitize(st, edges) - 1
    med = pd.Series(act - st).groupby(idx).median()
    centers = edges[med.index.values] + BIN / 2
    return lambda s: s + np.interp(s, centers, med.values)


def windows_q3(full):
    g = full.groupby(["sensor", full.t // 60_000])["k"].max()
    return g.values


def read_q3(path):
    dg, val = [], []
    with gzip.open(path, "rt", errors="replace") as fh:
        for line in fh:
            p = line.rstrip("\n").split(",")
            try:
                d = int(p[-2])
                v = round(float(p[-3].split(":")[-1]) * 100)
            except (ValueError, IndexError):
                continue
            if 10**12 <= d < 10**13:
                dg.append(d)
                val.append(v)
    return pd.DataFrame({"dg": dg, "v": val})


def lag_polls(qdir):
    f = [x for x in glob.glob(os.path.join(qdir, "2026*.csv"))][0]
    df = pd.read_csv(f)
    df = df[df.event_type == "kafka_lag"].copy()
    df["ts"] = pd.to_datetime(df.timestamp).astype("int64") / 1e9
    df["partition"] = df.partition.astype(int)
    return df


def main():
    ddir = sys.argv[1]
    full = dataset_cache.get(ddir, "full")
    full = full[full.k < 2 * QS]
    to_act = pacing(full)
    wk = windows_q3(full)
    wt = to_act(sched_time(wk, QS))          # actual production time of each expected window
    edges = np.arange(-5, 700, BIN)
    E, _ = np.histogram(wt, edges)

    print("# F-Auto Q3: windows never emitted, split by cause\n")
    print(__doc__.split("\n\n", 1)[1].strip() + "\n")
    print(f"Expected windows from the rows sent: {len(wt):,}.\n")

    res = {}
    for s, qdir in RUNS.items():
        o = read_q3(os.path.join(qdir, "latency_output.log.gz"))
        t0 = o.dg.min()
        d = o.drop_duplicates(["dg", "v"])
        N, _ = np.histogram((o.dg.values - t0) / 1000.0, edges)
        D, _ = np.histogram((d.dg.values - t0) / 1000.0, edges)
        res[s] = dict(o=o, d=d, t=(d.dg.values - t0) / 1000.0, N=N, D=D, t0=t0)
    # Collision correction. datagen stamps a whole batch with one millisecond, so
    # different windows often share (datagenTimestamp, value). NES-Single emits
    # every window exactly once (complete to 3,470 of 26.5M, output_counts.md),
    # so its distinct/lines ratio per 0.5 s bin is the share of windows that
    # survive the dedupe; dividing a run's distinct count by it estimates the
    # windows that run emitted at least once.
    ns = res["NES-Single"]
    r = np.where(ns["N"] > 0, ns["D"] / np.maximum(ns["N"], 1), 1.0)
    for s in res:
        res[s]["W"] = np.where(r > 0, res[s]["D"] / r, res[s]["D"])

    c = edges[:-1] + BIN / 2
    print("## 1. Windows emitted at least once, per run (collision-corrected)\n")
    print("| run | sink lines | windows emitted ≥ once (est.) | duplicates (est.) | never emitted (est.) | of which produced in [0, 5) s | [5, 590) s | ≥ 590 s |")
    print("|---|---|---|---|---|---|---|---|")
    for s in res:
        W = res[s]["W"]
        miss = E - W
        print(f"| {s} | {len(res[s]['o']):,} | {W.sum():,.0f} | {len(res[s]['o']) - W.sum():,.0f} | "
              f"{miss.sum():,.0f} | {miss[(c >= 0) & (c < 5)].sum():,.0f} | "
              f"{miss[(c >= 5) & (c < 590)].sum():,.0f} | {miss[c >= 590].sum():,.0f} |")
    print()
    print("Control: F-Static is known to miss 32,462 windows (28,487 of them in the first 5 s, "
          "q3_counts.md) and has no restarts, hence no duplicates; NES-Single is the reference "
          "itself (0 by construction). How close the F-Static row comes to that is the precision of "
          "the method.\n")

    # ---------------- Kafka state at the end of the F-Auto run
    qdir = RUNS["F-Auto"]
    lp = lag_polls(qdir)
    t0 = res["F-Auto"]["t0"] / 1000.0
    last_ts = lp.ts.max()
    fin = lp[lp.ts == last_ts].set_index("partition").sort_index()
    pending = int((fin.log_end_offset - fin.current_offset).sum())
    meta = json.load(open(sorted(glob.glob(os.path.join(qdir, "run_metadata", "*.json")))[-1]))
    print("## 2. Kafka at the end of the F-Auto run\n")
    print(f"Last lag poll {pd.to_datetime(last_ts, unit='s')} UTC ({last_ts - t0:.0f} s after t0). "
          "The job had been suspended for its fifth rescale since 18:01:42 and was still in CREATED "
          "when the run ended (18:02:48), so nothing was reading: the committed offsets are the "
          "restore point.\n")
    print("| partition | committed | log end | still in Kafka | committed position written at (s after t0) |")
    print("|---|---|---|---|---|")
    Tp = {}
    for p, row in fin.iterrows():
        h = lp[lp.partition == p].sort_values("ts")
        ok = h[h.log_end_offset >= row.current_offset]
        hi = ok.iloc[0]
        lo_ = h[h.ts < hi.ts].iloc[-1] if (h.ts < hi.ts).any() else hi
        if hi.log_end_offset == lo_.log_end_offset:
            T = hi.ts
        else:
            T = lo_.ts + (row.current_offset - lo_.log_end_offset) / (hi.log_end_offset - lo_.log_end_offset) * (hi.ts - lo_.ts)
        Tp[p] = (T - t0, lo_.ts - t0, hi.ts - t0)
        lag = int(row.log_end_offset - row.current_offset)
        when = "fully read" if lag == 0 else f"{T - t0:.1f} (poll bracket {lo_.ts - t0:.1f}-{hi.ts - t0:.1f})"
        print(f"| {p} | {int(row.current_offset):,} | {int(row.log_end_offset):,} | {lag:,} | {when} |")
    print(f"| **total** | | | **{pending:,}** | |")
    print(f"\nrun_metadata final_consumer_lag = {meta.get('final_consumer_lag'):,}; records in the topic "
          f"(log end) = {int(fin.log_end_offset.sum()):,}.\n")

    # share of each partition in production at time t, from log-end growth between polls
    tt = np.sort(lp.ts.unique())
    le = lp.pivot_table(index="ts", columns="partition", values="log_end_offset").reindex(tt).ffill()
    inc = le.diff().clip(lower=0).fillna(0)
    share = inc.div(inc.sum(axis=1).replace(0, np.nan), axis=0)
    pos = np.searchsorted(tt - t0, c, side="left").clip(1, len(tt) - 1)
    sh = share.iloc[pos].fillna(1 / 8).values           # rows: bins, cols: partitions
    lagging = np.array([[(fin.loc[p].log_end_offset > fin.loc[p].current_offset) and (cc > Tp[p][0])
                         for p in fin.index] for cc in c])
    P = (sh * lagging).sum(axis=1)                       # P(window at t sits on an uncommitted partition)

    D = res["F-Auto"]["W"]
    miss = E - D
    lagged = [Tp[p][0] for p in fin.index if fin.loc[p].log_end_offset > fin.loc[p].current_offset]
    tmin = min(lagged)
    last_out = res["F-Auto"]["t"].max()
    print("## 3. The split\n")
    print(f"- Windows expected: {len(wt):,}. Windows emitted at least once by F-Auto (est.): {D.sum():,.0f}. "
          f"Never emitted (est.): **{len(wt) - D.sum():,.0f}**. Sink lines {len(res['F-Auto']['o']):,}, "
          f"so **{len(res['F-Auto']['o']) - D.sum():,.0f} duplicates** (est.).")
    print(f"- Earliest committed position among the lagging partitions: {tmin:.1f} s. Last F-Auto output "
          f"carries production time {last_out:.1f} s.\n")
    regions = [("A: before every lagging partition's committed position (t < %.1f s)" % tmin, c < tmin),
               ("B: between the committed positions and the last output", (c >= tmin) & (c <= last_out)),
               ("C: after the last output (t > %.1f s)" % last_out, c > last_out)]
    print("| production-time region | expected | distinct emitted | never emitted | of which on a partition not read past it (pending in Kafka) | rest (read and committed, never emitted) |")
    print("|---|---|---|---|---|---|")
    tot = np.zeros(4)
    for name, m in regions:
        e, d_, mi = E[m].sum(), D[m].sum(), miss[m].sum()
        pa = (miss[m] * P[m]).sum()
        tot += [e, d_, mi, pa]
        print(f"| {name} | {e:,} | {d_:,.0f} | {mi:,.0f} | {pa:,.0f} | {mi - pa:,.0f} |")
    print(f"| total | {tot[0]:,.0f} | {tot[1]:,.0f} | {tot[2]:,.0f} | {tot[3]:,.0f} | {tot[2] - tot[3]:,.0f} |")
    print()
    # region A per 10 s for the record
    print("Region A, never emitted per 10 s of production time (F-Auto vs F-Static, same method):\n")
    print("| t (s) | F-Auto | F-Static |")
    print("|---|---|---|")
    mfs = E - res["F-Static"]["W"]
    for a in range(0, int(tmin // 10 * 10) + 10, 10):
        m = (c >= a) & (c < min(a + 10, tmin))
        if m.any():
            print(f"| {a}-{min(a + 10, tmin):.0f} | {miss[m].sum():,.0f} | {mfs[m].sum():,.0f} |")
    json.dump({"Tp": {int(k): v for k, v in Tp.items()}, "pending_records": pending}, sys.stderr)


if __name__ == "__main__":
    main()
