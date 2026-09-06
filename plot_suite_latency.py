#!/usr/bin/env python3
"""One compact figure per suite: every query's latency on a shared time axis.

    python3 plot_suite_latency.py benchmark_results/<suite> -o fig.pdf \
        --width-pt 418.25368

WHY THIS EXISTS
The per-query timeline figure has five panels and fills most of a page, so a
five-query suite costs five pages before a word of discussion -- and four of
those pages repeat the same offered-load panel, because every query in a suite
receives the identical generated load. The panels that genuinely differ per
query are latency and (under an autoscaler) parallelism.

This draws the load ONCE and overlays the five latency curves, which is also
the comparison the text actually makes: which query degrades under the burst
and which does not. Sequential runs share a common ELAPSED-time base even
though they ran at different wall-clock times, so overlaying them is
meaningful; the x axis is seconds since each run's generator began producing,
taken from run_metadata, so latency, load and CPU share one origin.

Latency is p95 per bucket on a log axis. Mean as well would be ten lines; the
per-query numbers belong in a table, where they are exact rather than read off
a log scale.
"""
import argparse
import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
matplotlib.rcParams["pdf.fonttype"] = 42
matplotlib.rcParams["ps.fonttype"] = 42
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
# The two repos keep the same parsers in differently named modules: the Flink
# harness in analyze_all_results, the NebulaStream one in benchmark_analysis.
# Same script, same figure, either system.
try:
    from analyze_all_results import load_input_curve, rate_series  # noqa: E402
except ImportError:
    from benchmark_analysis import load_input_curve, rate_series  # noqa: E402

INK = "#0b0b0b"
INK_MUTED = "#52514e"
GRID = "#d8d7d2"
SERIES = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300"]
MARKERS = ["o", "s", "^", "D", "v", "P", "X", "*"]


def anchor(qdir):
    """Epoch second at which the generator started producing, from run_metadata.

    Every panel shares this origin. Rebasing each panel on its own first sample
    is not equivalent: the lag poller starts ~20 s before production, the sink
    starts after it, and the resource sampler starts somewhere else again, so
    per-panel origins slide the burst by tens of seconds relative to the latency
    and CPU it caused -- and the offered-load panel, drawn from one run, would
    not line up with the four other runs' curves beneath it at all.

    Returns None when metadata is missing; callers fall back to the first
    observed sample, which is the old behaviour.
    """
    meta = sorted(qdir.glob("run_metadata/*.json"))
    if not meta:
        return None
    try:
        return float(json.loads(meta[-1].read_text())["production_start_epoch"])
    except (ValueError, KeyError, json.JSONDecodeError):
        return None


def short(name):
    """Q3TumblingWindowMapSPS30 -> Q3."""
    for i, ch in enumerate(name):
        if i and not ch.isdigit():
            return name[:i]
    return name[:2]


def bucket_p95(latency_ms, sink_ts_ms, t0_ms, bucket_s):
    secs = (sink_ts_ms - t0_ms) / 1000.0
    keep = secs >= 0
    df = pd.DataFrame({"b": (secs[keep] // bucket_s).astype(int),
                       "lat": latency_ms[keep]})
    g = df.groupby("b")["lat"].quantile(0.95).reset_index()
    return g["b"] * bucket_s, g["lat"]


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("suite")
    ap.add_argument("-o", "--output", required=True)
    ap.add_argument("--bucket-seconds", type=float, default=5.0)
    ap.add_argument("--width-pt", type=float, default=None,
                    help="LaTeX \\textwidth in TeX points; renders at exactly that width")
    ap.add_argument("--height-in", type=float, default=4.6)
    ap.add_argument("--max-samples", type=int, default=1500000,
                    help="cap per query; p95 per 5s bucket is stable well below the full log")
    ap.add_argument("--title", default=None)
    args = ap.parse_args()

    suite = Path(args.suite)
    qdirs = sorted(d for d in suite.iterdir()
                   if d.is_dir() and d.name.startswith("Q"))
    if not qdirs:
        sys.exit(f"no query directories in {suite}")

    # The two repos parse latency logs in different modules: the flink harness
    # in analyze_all_results, the NES one in benchmark_analysis. Take whichever
    # is present so the same script produces the same figure for both systems.
    try:
        from analyze_all_results import find_latency_log, load_latency

        def read(path, _max):
            recv, lat, _bad = load_latency(path)
            return np.asarray(lat, dtype=float), np.asarray(recv, dtype=float)
    except ImportError:
        from benchmark_analysis import find_latency_log, parse_latency_log

        def read(path, max_samples):
            t = parse_latency_log(path, max_samples=max_samples)
            return t.latency_ms, t.sink_ts_ms

    figsize = ((args.width_pt / 72.27, args.height_in) if args.width_pt
               else (9, args.height_in))
    # Three panels, chosen by what actually varies between queries in a suite.
    # Measured on the auto_off suite: offered load varies by 0.004%, TaskManager
    # memory by 5-6%, and parallelism not at all with the autoscaler off -- so
    # those are drawn once or stated in the text. CPU varies by 31% (mean) and
    # 41% (peak), and latency by orders of magnitude, so both get one series per
    # query.
    fig, (ax_load, ax_lat, ax_cpu) = plt.subplots(
        3, 1, figsize=figsize, sharex=True,
        gridspec_kw={"height_ratios": [1, 2, 1.3]})
    fig.patch.set_facecolor("white")

    # --- offered load, drawn once ------------------------------------------
    # Every query in a suite receives the same generated load, so one curve
    # describes all five. Taken from the first query that has broker offsets.
    for d in qdirs:
        tl = [p for p in sorted(d.glob("*.csv"))
              if not p.name.startswith(("parallelism_", "resources_",
                                        "backpressure_", "throughput_",
                                        "checkpoints_"))]
        if not tl:
            continue
        samples, _ = load_input_curve(str(tl[-1]))
        series = rate_series(samples, window_s=10)
        if not series:
            continue
        t0 = anchor(d)
        if t0 is None:
            t0 = series[0][0]
        ax_load.plot([t - t0 for t, _ in series], [r for _, r in series],
                     color=INK_MUTED, linewidth=1.3)
        ax_load.set_ylim(bottom=0)
        break
    ax_load.set_ylabel("offered\nrec/s", color=INK_MUTED, fontsize=8)
    ax_load.yaxis.set_major_formatter(
        matplotlib.ticker.FuncFormatter(lambda v, _: f"{v/1000:,.0f}k" if v >= 1000 else f"{v:,.0f}"))

    # --- one latency curve per query ---------------------------------------
    for i, d in enumerate(qdirs):
        log = find_latency_log(d)
        if log is None:
            continue
        lat_ms, sink_ms = read(log, args.max_samples)
        if lat_ms.size == 0:
            continue
        t0 = anchor(d)
        t0_ms = t0 * 1000.0 if t0 is not None else float(sink_ms.min())
        x, y = bucket_p95(lat_ms, sink_ms, t0_ms, args.bucket_seconds)
        ax_lat.plot(x, y, color=SERIES[i % len(SERIES)], linewidth=1.4,
                    marker=MARKERS[i % len(MARKERS)], markersize=3.5,
                    markevery=(i, max(1, len(x) // 12)), markeredgewidth=0,
                    label=short(d.name))
    ax_lat.set_yscale("log")
    ax_lat.set_ylabel("p95 latency (ms)", color=INK_MUTED, fontsize=8)

    # --- TaskManager CPU, one series per query ------------------------------
    for i, d in enumerate(qdirs):
        res = sorted(d.glob("resources_*.csv"))
        if not res:
            continue
        df = pd.read_csv(res[-1], dtype=str)
        df = df[df["pod"].astype(str).str.contains("taskmanager", na=False)].copy()
        if df.empty:
            continue
        df["ts"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
        df["cpu_m"] = pd.to_numeric(df["cpu"].astype(str).str.rstrip("m"),
                                    errors="coerce")
        df = df.dropna(subset=["ts", "cpu_m"]).sort_values("ts")
        if df.empty:
            continue
        # Sum across TaskManagers at each sample, then re-base on production
        # start so the series lines up with the latency panel above.
        g = df.groupby("ts", as_index=False)["cpu_m"].sum()
        t0 = anchor(d)
        elapsed = (g["ts"].astype("int64") / 1e9 - t0 if t0 is not None
                   else (g["ts"] - g["ts"].iloc[0]).dt.total_seconds())
        ax_cpu.plot(elapsed, g["cpu_m"],
                    color=SERIES[i % len(SERIES)], linewidth=1.3,
                    marker=MARKERS[i % len(MARKERS)], markersize=3.5,
                    markevery=(i, max(1, len(g) // 10)), markeredgewidth=0)
    ax_cpu.set_ylabel("TM CPU (m)", color=INK_MUTED, fontsize=8)
    ax_cpu.set_ylim(bottom=0)
    ax_cpu.set_xlabel("seconds since the generator started producing", color=INK_MUTED, fontsize=8)
    ax_lat.legend(fontsize=7, ncol=5, frameon=False, labelcolor=INK_MUTED,
                  loc="upper center", bbox_to_anchor=(0.5, 1.16))

    for ax in (ax_load, ax_lat, ax_cpu):
        ax.grid(True, color=GRID, linewidth=0.5, alpha=0.9)
        ax.set_axisbelow(True)
        for sp in ("top", "right"):
            ax.spines[sp].set_visible(False)
        for sp in ("left", "bottom"):
            ax.spines[sp].set_color(GRID)
        ax.tick_params(colors=INK_MUTED, labelsize=7)

    if args.title:
        ax_load.set_title(args.title, color=INK, fontsize=9, loc="left", pad=4)

    fig.tight_layout()
    if args.width_pt:
        fig.savefig(args.output, dpi=300, facecolor=fig.get_facecolor())
    else:
        fig.savefig(args.output, dpi=300, bbox_inches="tight",
                    facecolor=fig.get_facecolor())
    print(f"wrote {args.output} ({figsize[0]:.3f} x {figsize[1]:.3f} in)")


if __name__ == "__main__":
    main()
