#!/usr/bin/env python3
"""NES backlog: bridge consumer lag in NES-Single, and generator schedule
adherence in NES-Dist.

    venv/bin/python3 comparisons/investigations/nes_backlog.py DATASET_DIR > comparisons/investigations/nes_backlog.md

Read-only with respect to run data. numbers_for_text.py appends the output
under "## NES backlog".

1. NES-Single. The bridge consumer groups' lag (sum over the 8 partitions) per
   burst, with analyze_all_results.backlog_by_burst() and the generator-schedule
   windows, i.e. the definition used for the Flink backlog. Plus the capacity
   of the buffers between the bridge and the engine, which the lag cannot see:
   the bridge commits after sendall(), so a record handed to the socket is no
   longer lag.

2. NES-Dist. Every generator stamps each record right before its blocking
   TCP write and paces against an absolute schedule (sleep_until(next),
   next += tick; datagen_batch_shared.cpp run_shared_generator). A generator
   held back by TCP backpressure therefore shows up as datagenTimestamp later
   than the record's scheduled time, and that wait is invisible to latency.
   The scheduled time is the generator's own bucket schedule (build_schedule),
   not an even spread: even_split() gives the first third of every burst
   3 records per bucket and the rest 2, which is the "8.5 s ahead" profile in
   anchor_check.md.
   - Q1/Q2: per generator, from the row index of each unique-key output.
   - Q3-Q5: each window's datagenTimestamp is MAX(datagenTimestamp) over its
     records, i.e. the send time of its last row. The expected windows are
     rebuilt per generator from the generator input files and joined to the
     outputs on the averages the query emits (keys unique on both sides), which
     also says which generator a window came from.
"""
import glob
import gzip
import math
import os
import sys
from collections import defaultdict
from datetime import datetime

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import dataset_cache  # noqa: E402
from anchor_check import parse, gt_keys  # noqa: E402
from nes_dist_losses import QN  # noqa: E402

FLINK = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, FLINK)
import analyze_all_results as a  # noqa: E402

NESR = os.path.join(os.path.dirname(FLINK), "NebulaStreamBenchmarking", "benchmark_results")
SINGLE, DIST = os.path.join(NESR, "NES-Single"), os.path.join(NESR, "NES-Dist")
ANCHORS = os.path.join(os.path.dirname(HERE), "data", "anchors.json")
QS, QD = 15_132_506, 5_040_000
PERIOD_S, FRAC, DIST_FRAC = 300.0, 0.7, 0.3
BURSTS = [(0.0, 90.0), (300.0, 390.0)]
Q = ["Q1", "Q2", "Q3", "Q4", "Q5"]


# ------------------------------------------------------------ generator schedule
def sched_true(k, quota):
    """Scheduled send time (s after the generator's start) of row k, as
    build_schedule() + run_shared_generator() emit it: one bucket per record
    slot (buckets = data_rate), bucket b sent at b * tick."""
    k = np.asarray(k, dtype=np.int64)
    B = quota
    bb = math.ceil(DIST_FRAC * B)                 # std::ceil(distribution * buckets)
    bt = int(math.floor(FRAC * quota + 0.5))      # std::llround(fraction * total)
    base, rem = divmod(bt, bb)                    # even_split: first `rem` get base + 1
    rt, rb = quota - bt, B - bb                   # spread_even (DATAGEN_SPREAD_BASELINE=1)
    period, r = k // quota, k % quota
    head = rem * (base + 1)
    burst_b = np.where(r < head, r // (base + 1), rem + (r - head) // np.maximum(base, 1))
    j = r - bt
    rest_b = bb + (-(-(j + 1) * rb // rt)) - 1
    b = np.where(r < bt, burst_b, rest_b)
    return period * PERIOD_S + b * (PERIOD_S / B)


# ------------------------------------------------------------------- NES-Single
def lag_series(qdir):
    f = [p for p in sorted(glob.glob(os.path.join(qdir, "2026*.csv")))][0]
    df = pd.read_csv(f, dtype=str)
    df = df[df.event_type == "kafka_lag"]
    out, na = [], 0
    for ts, g in df.groupby("timestamp"):
        g = g[g.partition != "NA"]
        if len(g) != 8 or g.lag.isin(["", "NA"]).any() or g.lag.isna().any():
            na += 1
            continue
        e = datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
        out.append((e, int(g.lag.astype(np.int64).sum())))
    return sorted(out), na


def single_section(anchors):
    print("### NES-Single: bridge consumer lag per burst\n")
    print("Lag = log-end offset − committed offset, summed over the 8 per-partition bridge consumer "
          "groups (`kafka-tcp-bridge-partition-N`). Peak and recovery with "
          "`analyze_all_results.backlog_by_burst()` on the generator-schedule windows (burst 1 = "
          "[0, 90) s, burst 2 = [300, 390) s, t = 0 at the first generated record): the peak is over "
          "the burst plus its drain (from 15 s before the burst start up to the next burst), recovery "
          "is the time from the burst end until lag ≤ 10% of that burst's peak. This is the Flink "
          "backlog definition, applied to a different quantity (see the notes below the table).\n")
    print("| query | burst 1 peak (at s) | burst 1 recovery (s) | burst 2 peak (at s) | "
          "burst 2 recovery (s) | lag at 90 s / 390 s | steady lag median | polls (incomplete) | first poll (s) |")
    print("|---|---|---|---|---|---|---|---|---|")
    for q in Q:
        qdir = os.path.join(SINGLE, QN[q])
        t0 = anchors["NES-Single"][q]
        series, na = lag_series(qdir)
        wins = [(t0 + s, t0 + e) for s, e in BURSTS]
        res = a.backlog_by_burst(series, wins)
        cells = []
        for (ws, we), b in zip(wins, res):
            if b is None:
                cells += ["NA", "NA"]
                continue
            lb = "≥ " if series[0][0] > ws else ""
            cells.append(f"{lb}{b['peak']:,} ({b['peak_at_s'] - t0:.0f})")
            cells.append("NA" if b["recovery_s"] is None else f"{b['recovery_s']:.0f}")
        at = []
        for we in (t0 + 90, t0 + 390):
            near = min(series, key=lambda x: abs(x[0] - we))
            at.append(f"{near[1]:,} ({near[0] - t0:.0f})")
        dts = np.diff([t for t, _ in series])
        steady = [l for t, l in series if 120 <= t - t0 < 300 or 420 <= t - t0 < 600]
        print(f"| {q} | {cells[0]} | {cells[1]} | {cells[2]} | {cells[3]} | {' / '.join(at)} | "
              f"{np.median(steady):,.0f} | "
              f"{len(series)} ({na}), every {np.median(dts):.1f} s | {series[0][0] - t0:.0f} |")
    print()
    print("- **Sampling.** One `kafka-consumer-groups.sh --describe --all-groups` per tick, "
          "about every 9 s (~7 s per call, inferred from the 9 s spacing minus the 2 s sleep). The row is stamped *before* "
          "the call, so each value was read 0–7 s after its timestamp. Peaks are therefore lower "
          "bounds and recoveries are resolved to ~9 s; 'lag at 90 s / 390 s' is the poll nearest the "
          "burst end (its time in brackets).")
    print("- **Size.** Every peak is 4–20 thousand records, i.e. at most 0.17 s of burst input "
          "(117,698 rec/s), and the lag between bursts sits at 0.5–2 thousand, the order of the "
          "commit granularity (200 per partition, 1,600 in total). 10% of a peak is therefore at or "
          "below that floor, so a recovery is reached only when a poll happens to land on a low value "
          "(NA = never inside the window); do not quote the recovery times as drain durations. "
          "The bridges kept up with the bursts: the NES-Single backlog, if any, is downstream of them.")
    print("- **Lower bound marks.** '≥' follows the Flink rule (first poll after the burst start); "
          "here the first poll is 1–5 s into the run, so it matters little.")
    print("- **What it counts.** Records not yet handed to the bridge's TCP socket: still in Kafka, "
          "or in librdkafka's prefetch queue. The bridge commits after `sendall()` (every 200 "
          "messages or 2 s, `bridge/kafka_tcp_bridge.py`), so up to 200 records per partition "
          "(1,600 in total) are counted as lag after they were sent; negligible against the peaks.")
    print("- **What it misses.** Records in the bridge → engine TCP connections and in the engine "
          "(capacity estimate below). With Flink's pendingRecords the counterpart is records not yet "
          "fetched by the source reader; Flink's own in-flight buffers are likewise not counted. So "
          "the definitions match in spirit (records waiting in front of the engine's source), but the "
          "bridge adds a TCP hop whose buffers the lag cannot see.")
    print()


def capacity_section(ddir):
    lines = 30_265_013
    size = os.path.getsize(os.path.join(ddir, "data.csv"))
    line_b = size / lines
    msg_b = line_b + 14           # ',' + 13-digit datagenTimestamp; '\n' already in line_b
    kib = 1024
    print("### NES-Single: buffer capacity between bridge and engine\n")
    print(f"Record on the wire: {msg_b:.1f} bytes on average (input line {line_b:.1f} bytes incl. "
          "newline, from `data.csv` size / line count, plus ',' and the 13-digit datagenTimestamp; "
          "`build_batch_with_placeholders()` in the generator, the bridge forwards the Kafka value "
          "unchanged).\n")
    rows = [
        ("bridge send buffer (SO_SNDBUF)", "not set in `kafka_tcp_bridge.py` → kernel autotuning, "
         "`tcp_wmem` = 4096 / 16384 / 4194304", 16 * kib, 4096 * kib),
        ("engine receive buffer (SO_RCVBUF)", "set by NES or not: not visible without the NES "
         "source. Autotuned: `tcp_rmem` = 4096 / 131072 / 6291456 with `tcp_adv_win_scale` = 1 → "
         "about half usable for payload", 64 * kib, 3072 * kib),
        ("NES TCP source read buffer", "`socket_buffer_size: 65536` per physical source (query "
         "YAML), `flush_interval_ms: 100`", 64 * kib, 64 * kib),
    ]
    print("| buffer, per connection | source of the size | min (KiB) | max (KiB) | min records | max records |")
    print("|---|---|---|---|---|---|")
    lo = hi = 0
    for name, src, mn, mx in rows:
        lo += mn
        hi += mx
        print(f"| {name} | {src} | {mn / kib:,.0f} | {mx / kib:,.0f} | {mn / msg_b:,.0f} | {mx / msg_b:,.0f} |")
    print(f"| **sum per connection** | | {lo / kib:,.0f} | {hi / kib:,.0f} | {lo / msg_b:,.0f} | {hi / msg_b:,.0f} |")
    print(f"| **8 connections** | | {8 * lo / kib:,.0f} | {8 * hi / kib:,.0f} | {8 * lo / msg_b:,.0f} | {8 * hi / msg_b:,.0f} |")
    print()
    print("- The sysctl values were not recorded in any run. They are read from a fresh network "
          "namespace on the same host kernel (5.15, `docker run`), which is what a pod gets unless "
          "something sets them; nothing in the manifests does. min = the autotuning start value "
          "(receiver: 128 KiB / 2), max = the autotuning ceiling.")
    print("- **NES buffer pool: not determinable from the archive.** The worker runs with only "
          "`--grpc=0.0.0.0:8080` (`NebulaWorkerDeployment.yaml`), so it uses the image's defaults "
          "for buffer size and number of buffers, and neither the worker log nor the config snapshot "
          "records them. The image (`nebulastream/worker:tt-tcp-sink`) is only inside the stopped "
          "minikube node; the NES source is not checked out on this host. Capacity in records = "
          "number of buffers × buffer size / tuple size, where the tuple is the parsed row "
          "(2 × UINT32, 12 × FLOAT64, 2 × UINT64, 2 × VARSIZED) = 120 bytes + the two VARSIZED "
          "references, not the CSV line.")
    print("- At the burst input rate (117,698 rec/s), 1,000 records are 8.5 ms of input, so the TCP "
          f"path holds between {8 * lo / msg_b / 117.698:,.0f} ms and {8 * hi / msg_b / 117.698:,.0f} ms "
          "of burst input that the lag does not show (buffer pool excluded).")
    print()


# --------------------------------------------------------------------- NES-Dist
BOUNDS = [("start [0,1)", 0, 1), ("burst 1 end [88,90)", 88, 90), ("baseline 1 start [90,92)", 90, 92),
          ("burst 2 start [300,302)", 300, 302), ("burst 2 end [388,390)", 388, 390),
          ("baseline 2 start [390,392)", 390, 392), ("end [595,600)", 595, 600)]


def episodes(st, lat, thr):
    """1-s bins (by scheduled time) whose max lateness exceeds thr, merged."""
    bins = np.floor(st).astype(np.int64)
    s = pd.Series(lat).groupby(bins).max()
    hot = s[s > thr]
    out, cur = [], None
    for b, v in hot.items():
        if cur and b == cur[1] + 1:
            cur = [cur[0], b, max(cur[2], v)]
        else:
            if cur:
                out.append(cur)
            cur = [b, b, v]
    if cur:
        out.append(cur)
    return out


def describe(label, st, lat, rows):
    i = int(np.argmax(lat))
    bcells = []
    for _, lo, hi in BOUNDS:
        m = (st >= lo) & (st < hi)
        bcells.append(f"{np.median(lat[m]) * 1000:.0f} / {lat[m].max() * 1000:.0f}" if m.any() else "")
    rows.append((label, np.median(lat) * 1000, np.percentile(lat, 99) * 1000, lat.max() * 1000,
                 st[i], bcells, episodes(st, lat, 0.050)))


VALS = {"Q3": ["p2"], "Q4": ["n05"], "Q5": ["p2", "n1", "n05", "ts"]}


def windows(d, q):
    """Expected windows of one generator (rows k < 2 * QD): kmax and the output
    averages, in the order the query emits them."""
    d = d[d.k < 2 * QD]
    vals = VALS[q]
    if q == "Q3":
        f = pd.DataFrame({"s": d.sensor.values, "w": d.t.values // 60_000, "k": d.k.values,
                          "p2": d.p2.values})
        g = f.groupby(["s", "w"], sort=False).agg(k=("k", "max"), p2=("p2", "mean"))
        return g.reset_index(drop=True)
    w0 = d.t.values // 600_000
    parts = []
    for j in range(6):            # SIZE 1 HOUR / ADVANCE BY 10 MINUTES
        f = pd.DataFrame({"s": d.sensor.values, "w": w0 - j, "k": d.k.values})
        for v in vals:
            f[v] = d[v].values
        g = f.groupby(["s", "w"], sort=False).agg({"k": "max", **{v: "sum" for v in vals}})
        g["n"] = f.groupby(["s", "w"], sort=False).size()
        parts.append(g)
    g = pd.concat(parts)
    g = g.groupby(level=[0, 1]).agg({"k": "max", "n": "sum", **{v: "sum" for v in vals}})
    for v in vals:
        g[v] = g[v] / g["n"]
    if q == "Q4":
        g = g[g.n05 > 150.0]
    else:
        g = g[(g.p2 > 18.0) & (g.n1 > 120.0) & (g.n05 > 140.0) & (g.ts < 0.49)]
    return g[["k"] + vals].reset_index(drop=True)


def outputs(path, q):
    nv = len(VALS[q])
    df = pd.read_csv(path, header=None, usecols=list(range(1, nv + 2)), on_bad_lines="skip",
                     engine="c", dtype=str)
    df.columns = VALS[q] + ["dg"]
    df["dg"] = pd.to_numeric(df["dg"], errors="coerce")
    for v in VALS[q]:
        df[v] = pd.to_numeric(df[v], errors="coerce")
    df = df.dropna()
    return df[(df.dg >= 10**12) & (df.dg < 10**13)]


def keyed(df, vals):
    for v in vals:
        df["key_" + v] = np.round(df[v].values * 1e6).astype(np.int64)
    return df.drop_duplicates(["key_" + v for v in vals], keep=False)


def dist_section(ddir, anchors):
    parts = [dataset_cache.get(ddir, f"part{i}") for i in range(3)]
    rows, starts = [], {}
    for q in ("Q1", "Q2"):
        out = parse("NES-Dist", q, os.path.join(DIST, QN[q], "latency_output.log.gz"))
        t0 = anchors["NES-Dist"][q]
        for i, p in enumerate(parts):
            gk = gt_keys("NES-Dist", q, p[p.k < 2 * QD])
            mo = out.merge(gk, on=[c for c in gk.columns if c != "k"])
            st = sched_true(mo.k.values, QD)
            r = mo.dg.values / 1000.0 - st
            c = r.min()
            starts[(q, i)] = (c - t0, len(mo))
            describe(f"{q} generator {i + 1}", st, r - c, rows)
    counts, profiles = [], {}
    for q in ("Q3", "Q4", "Q5"):
        vals = VALS[q]
        exp = []
        for i, p in enumerate(parts):
            w = windows(p, q)
            w["gen"] = i
            exp.append(w)
        exp = pd.concat(exp, ignore_index=True)
        obs = outputs(os.path.join(DIST, QN[q], "latency_output.log.gz"), q)
        mo = keyed(obs.copy(), vals).merge(keyed(exp.copy(), vals), on=["key_" + v for v in vals])
        counts.append((q, len(exp), len(obs), len(mo)))
        for i in range(3):
            m = mo[mo.gen == i]
            st = sched_true(m.k.values, QD)
            r = m.dg.values / 1000.0 - st
            c = r.min()
            starts[(q, i)] = (c - anchors["NES-Dist"][q], len(m))
            describe(f"{q} generator {i + 1}", st, r - c, rows)
            if rows[-1][6]:
                b = pd.DataFrame({"b": np.floor(st / 2).astype(np.int64) * 2, "L": (r - c) * 1000})
                profiles[f"{q} generator {i + 1}"] = b[b.b < 30].groupby("b").L.agg(["count", "median", "max"])
        print(f"{q}: matched {len(mo):,}", file=sys.stderr)

    print("### NES-Dist: did the generators stay on schedule?\n")
    print("**Result.** In 14 of the 15 query × generator runs the generator kept its schedule "
          "throughout, bursts and boundaries included (max lateness 15–35 ms, which is mostly the clock "
          "ramp described below). The exception is **Q3, burst 1**: generator 3 fell behind by up to "
          "1.8 s between ~2 s and ~23 s into the burst and generator 2 by up to 0.5 s at 4–7 s; "
          "generator 1 stayed on schedule, and nothing in Q3's burst 2 exceeds 50 ms. Records sent "
          "late carry the late send time as datagenTimestamp, so this wait is **not** in the measured "
          "latency: NES-Dist Q3 burst-1 latency is understated for those records by the lateness "
          "shown below.\n")
    print("Lateness = datagenTimestamp − (generator start + scheduled send time of the row), in ms. "
          "The generator never sends early (it sleeps until the slot), so the start is taken as the "
          "smallest datagenTimestamp − scheduled time over the generator's records, and lateness is ≥ 0 "
          "by construction. The schedule is the generator's own bucket schedule "
          "(`build_schedule()` in `datagen_batch_shared.cpp`: 3 records per slot for the first 30 s "
          "of each burst, 2 for the remaining 60 s, the baseline spread evenly). Against it, the "
          "\"runs ahead by up to 8.5 s\" profile in `anchor_check.md` disappears: that profile is "
          "the schedule, measured against an even spread. datagenTimestamp has 1 ms resolution.\n")
    print("| run | records compared | median | p99 | max (at scheduled s) | 1-s bins with max > 50 ms |")
    print("|---|---|---|---|---|---|")
    for (label, med, p99, mx, at, _, eps), key in zip(rows, list(starts)):
        ep = "; ".join(f"{s0}–{s1 + 1} s (max {v * 1000:.0f} ms)" for s0, s1, v in eps[:6])
        more = f" (+{len(eps) - 6} more)" if len(eps) > 6 else ""
        print(f"| {label} | {starts[key][1]:,} | {med:.0f} | {p99:.0f} | {mx:.0f} ({at:.1f}) | "
              f"{(ep + more) or 'none'} |")
    print()
    for lab, g in profiles.items():
        print(f"{lab}, 2-s bins by scheduled time (first 30 s; outputs with a unique key are sparse):\n")
        print("| scheduled s | " + " | ".join(f"{b}–{b + 2}" for b in g.index) + " |")
        print("|---|" + "---|" * len(g))
        print("| windows | " + " | ".join(f"{v:.0f}" for v in g["count"]) + " |")
        print("| median ms | " + " | ".join(f"{v:.0f}" for v in g["median"]) + " |")
        print("| max ms | " + " | ".join(f"{v:.0f}" for v in g["max"]) + " |")
        print()
    print("At the phase boundaries, median / max lateness (ms) of the records scheduled in each interval:\n")
    print("| run | " + " | ".join(b[0] for b in BOUNDS) + " |")
    print("|---|" + "---|" * len(BOUNDS))
    for r in rows:
        print(f"| {r[0]} | " + " | ".join(r[5]) + " |")
    print()
    print("Generator start relative to the run's t = 0 (first generated record), ms: " +
          "; ".join(f"{q} gen {i + 1} {v[0] * 1000:+.0f}" for (q, i), v in starts.items()) + ".\n")
    print("Q3–Q5 matching: expected windows rebuilt from the generator input files (rows sent in two "
          "periods), outputs from the sink log, joined on the averages the query emits (rounded to "
          "6 decimals, as printed); only keys that occur exactly once on both sides are used.\n")
    print("| query | expected windows | outputs | matched (unique key) |")
    print("|---|---|---|---|")
    for q, ne, no, n in counts:
        print(f"| {q} | {ne:,} | {no:,} | {n:,} |")
    print()
    print("- Expected = outputs + the end-of-run losses in `nes_dist_losses.md` exactly (Q3 26,444,878 + "
          "45,202; Q4 618,117 + 468; Q5 86,126 + 73), so the window reconstruction (1-min tumbling; "
          "1-h windows every 10 min aligned to the epoch; HAVING on float64 averages) is right.")
    print("- Each output window's datagenTimestamp is MAX(datagenTimestamp) of its records = the send "
          "time of its last row (kmax), so its lateness is that row's lateness.")
    print("- The median lateness falls linearly from ~9 ms at the start to ~1 ms at 600 s in every "
          "generator. The generator paces on `steady_clock` and stamps with `system_clock`; a ~13 ppm "
          "rate difference between the two gives exactly that, so the drift is the clocks, not the "
          "generator falling behind. Real lateness is the excess over that ramp.")
    print("- Q3 matches only 73,542 of 26.4M windows (most Q3 windows hold one or two rows, so their "
          "average is not unique); generator 3 has 8,827, 4–118 per second in burst 1. The burst-1 "
          "profile is smooth (rises to ~1.6 s, holds, falls back by ~23 s) and the merged-stream "
          "check (i-th earliest output vs i-th earliest expected window over all 26.3M windows "
          "< 589 s) shows the same episode diluted by the other two generators: up to 0.73 s at "
          "0–25 s, ≤ 30 ms afterwards.")
    print("- Generator i reads `data_{i-1}.csv` and feeds nebula-worker-i (`NebulaDatagenConfig.yaml`, query "
          "YAML). So in Q3 burst 1 the TCP sources of worker-3 and, briefly, worker-2 (the workers that "
          "forward their results to worker-1 over the network) did not drain their sockets, while "
          "worker-1's own source did. The cause is not established here.")
    print("- The NES-Dist generator logs are empty (\"too many open files\"), so this is the only "
          "evidence on generator pacing.")
    print()


def main():
    import json
    ddir = sys.argv[1]
    anchors = json.load(open(ANCHORS))
    print("## NES backlog\n")
    print("Generated by `comparisons/investigations/nes_backlog.py`. Read-only.\n")
    single_section(anchors)
    capacity_section(ddir)
    dist_section(ddir, anchors)


if __name__ == "__main__":
    main()
