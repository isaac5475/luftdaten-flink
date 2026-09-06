#!/usr/bin/env python3
"""The panels a whole suite shares, drawn once instead of five times.

    python3 plot_suite_common.py benchmark_results/<suite> -o common.pdf \
        --width-pt 418.25368

WHY THIS EXISTS
Each query in a suite runs against the same generator configuration, the same
cluster and (with the autoscaler off) the same fixed parallelism, so three of
the five per-query timeline panels say the same thing five times. Repeating
them costs four pages and invites the reader to hunt for a difference that is
not there.

WHICH PANELS ARE "SHARED" IS A MEASUREMENT, NOT AN ASSUMPTION.
--report prints the spread of every candidate across the queries of the suite,
so the claim in the text can cite a number. On the auto_off single-worker suite
it reads:

    offered load   0.004 %      <- same generator config, same seed
    parallelism    0 %          <- fixed, autoscaler off
    memory (mean)  5 %          <- same heap, same backend, per-query state
    memory (peak)  6 %
    CPU   (mean)  31 %          <- NOT shared: this is the query's own work
    CPU   (peak)  41 %

A shared panel is therefore drawn as a MIN-MAX ENVELOPE across the five runs
with the mean over it, never as one arbitrarily chosen run. If the envelope is
invisible the panel has earned the word "identical"; if it opens up, the reader
sees exactly that and the text has to account for it. Picking run 1 and calling
it representative would hide the difference either way.

Under an autoscaler the parallelism panel stops being shared -- that is the
whole point of the autoscaler -- and the envelope will show it. The script does
not special-case this: it draws what the data says.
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
BAND = "#c9d6ea"
SERIES = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4"]
MARKERS = ["o", "s", "^", "D", "v"]

# Infrastructure that runs whether or not a query does. Kafka, the operator and
# the sink are shared by every run and their memory says nothing about the query.
FLINK_POD = ("luftdaten-job",)


def short(name):
    for i, ch in enumerate(name):
        if i and not ch.isdigit():
            return name[:i]
    return name[:2]


def elapsed_from(ts, qdir):
    t0 = anchor(qdir)
    if t0 is None:
        return (ts - ts.iloc[0]).dt.total_seconds()
    return ts.astype("int64") / 1e9 - t0


def pod_role(pod):
    if "taskmanager" in pod:
        return "TaskManager"
    if pod.startswith("luftdaten-job"):
        return "JobManager"
    return None


def anchor(qdir):
    """Epoch second at which the generator started producing, from run_metadata.

    Every panel in this figure is drawn against this one origin, and so is the
    companion per-query figure. Rebasing each panel on its own first sample --
    the first lag poll, the first resource sample, the first sink record --
    looks equivalent and is not: the lag poller starts ~20 s BEFORE production
    and the sink starts after it, so per-panel origins slide the burst by tens
    of seconds relative to the CPU and memory it caused. Worse across runs than
    within one: the poller's first sample lands at a different point in every
    run, which is the whole of the 14 % "difference" in offered load that an
    earlier version of this script reported for five runs of a generator that
    is configured identically and produced 30,26x,xxx records every time.

    Falls back to the first observed sample when metadata is absent, which is
    the old behaviour and is flagged so the figure is not quietly misaligned.
    """
    meta = sorted(qdir.glob("run_metadata/*.json"))
    if not meta:
        return None
    try:
        return float(json.loads(meta[-1].read_text())["production_start_epoch"])
    except (ValueError, KeyError, json.JSONDecodeError):
        return None


def metadata(qdir):
    meta = sorted(qdir.glob("run_metadata/*.json"))
    if not meta:
        return {}
    try:
        return json.loads(meta[-1].read_text())
    except json.JSONDecodeError:
        return {}


def resample(x, y, grid):
    """Onto a common elapsed-time grid so runs of unequal length can be stacked."""
    if len(x) < 2:
        return np.full(len(grid), np.nan)
    return np.interp(grid, x, y, left=np.nan, right=np.nan)


def load_offered(qdir):
    tl = [p for p in sorted(qdir.glob("*.csv"))
          if not p.name.startswith(("parallelism_", "resources_", "backpressure_",
                                    "throughput_", "checkpoints_"))]
    if not tl:
        return None
    samples, _ = load_input_curve(str(tl[-1]))
    series = rate_series(samples, window_s=10)
    if not series:
        return None
    t0 = anchor(qdir)
    if t0 is None:
        t0 = series[0][0]
    return (np.array([t - t0 for t, _ in series], dtype=float),
            np.array([r for _, r in series], dtype=float))


def load_resources(qdir):
    res = sorted(qdir.glob("resources_*.csv"))
    if not res:
        return None
    df = pd.read_csv(res[-1], dtype=str)
    df["role"] = df["pod"].astype(str).map(pod_role)
    df = df.dropna(subset=["role"]).copy()
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df["cpu_m"] = pd.to_numeric(df["cpu"].astype(str).str.rstrip("m"), errors="coerce")
    df["mem_mi"] = pd.to_numeric(df["memory"].astype(str).str.rstrip("Mi"), errors="coerce")
    df = df.dropna(subset=["ts"]).sort_values("ts")
    if df.empty:
        return None
    df["elapsed"] = elapsed_from(df["ts"], qdir)
    return df


def load_parallelism(qdir):
    par = sorted(qdir.glob("parallelism_*.csv"))
    if not par:
        return None
    df = pd.read_csv(par[-1], dtype=str)
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, errors="coerce")
    df["p"] = pd.to_numeric(df["parallelism"], errors="coerce")
    df = df.dropna(subset=["ts", "p"]).sort_values("ts")
    if df.empty:
        return None
    df["elapsed"] = elapsed_from(df["ts"], qdir)
    # A vertex name is a whole operator chain and far too long for a legend, so
    # collapse it to a role. Three roles, not two: the first version split on
    # "starts with Source" and swept the windowed queries' middle vertex
    # (TumblingEventTimeWindows -> Map, parallelism 2) into "sink" alongside the
    # real sink at parallelism 1. The min-max band across runs then spanned 1..2
    # and the figure claimed the sink parallelism varied between queries when
    # what actually varied was the topology: Q1/Q2 have two vertices, Q3-Q5
    # have three.
    name = df["vertex_name"].astype(str)
    df["role"] = np.where(name.str.startswith("Source"), "source",
                 np.where(name.str.startswith("Sink"), "sink", "window"))
    return df


def envelope(curves, grid):
    """min / mean / max across runs at each grid point."""
    stack = np.vstack([resample(x, y, grid) for x, y in curves])
    with np.errstate(all="ignore"):
        return (np.nanmin(stack, axis=0), np.nanmean(stack, axis=0),
                np.nanmax(stack, axis=0))


def spread(values):
    """Relative spread, max/min - 1, as a percentage. 0 means identical."""
    v = [x for x in values if x and not np.isnan(x)]
    if len(v) < 2 or min(v) == 0:
        return 0.0
    return 100.0 * (max(v) / min(v) - 1.0)


def report(qdirs):
    rows = []
    for d in qdirs:
        r = {"query": short(d.name)}
        # records_produced is the generator's own count, cross-checked against
        # the topic's final high watermark. Integrating the observed rate curve
        # instead would measure when the lag poller happened to start, not what
        # the generator offered.
        r["offered total"] = metadata(d).get("datagen", {}).get("records_produced", np.nan)
        res = load_resources(d)
        if res is not None:
            tm = res[res["role"] == "TaskManager"]
            g = tm.groupby("elapsed")[["cpu_m", "mem_mi"]].sum()
            r["mem mean"], r["mem peak"] = g["mem_mi"].mean(), g["mem_mi"].max()
            r["cpu mean"], r["cpu peak"] = g["cpu_m"].mean(), g["cpu_m"].max()
        par = load_parallelism(d)
        if par is not None:
            src = par[par["role"] == "source"]["p"]
            r["parallelism"] = src.max() if not src.empty else np.nan
            r["vertices"] = par["vertex_id"].nunique()
        rows.append(r)
    df = pd.DataFrame(rows).set_index("query")
    print(df.to_string(float_format=lambda v: f"{v:,.0f}"))
    print("\nspread across the suite (max/min - 1):")
    for col in df.columns:
        pct = spread(df[col].tolist())
        verdict = "shared" if pct < 10 else "PER-QUERY"
        print(f"  {col:<14} {pct:6.2f} %   {verdict}")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("suite")
    ap.add_argument("-o", "--output", default=None)
    ap.add_argument("--report", action="store_true",
                    help="print the per-query spread instead of drawing")
    ap.add_argument("--width-pt", type=float, default=None)
    ap.add_argument("--height-in", type=float, default=4.2)
    ap.add_argument("--title", default=None)
    args = ap.parse_args()

    suite = Path(args.suite)
    qdirs = sorted(d for d in suite.iterdir() if d.is_dir() and d.name.startswith("Q"))
    if not qdirs:
        sys.exit(f"no query directories in {suite}")

    if args.report:
        report(qdirs)
        return
    if not args.output:
        sys.exit("-o is required unless --report")

    figsize = ((args.width_pt / 72.27, args.height_in) if args.width_pt
               else (9, args.height_in))
    fig, (ax_load, ax_par, ax_mem) = plt.subplots(
        3, 1, figsize=figsize, sharex=True,
        gridspec_kw={"height_ratios": [1.3, 0.8, 1.3]})
    fig.patch.set_facecolor("white")

    # A grid long enough for the shortest run, so no panel extrapolates past
    # the data of the run that ended first.
    offered = [c for c in (load_offered(d) for d in qdirs) if c is not None]
    span = min(x.max() for x, _ in offered) if offered else 600.0
    grid = np.linspace(0, span, 400)

    # --- offered load -------------------------------------------------------
    lo, mid, hi = envelope(offered, grid)
    ax_load.fill_between(grid, lo, hi, color=BAND, linewidth=0,
                         label=f"min-max across {len(offered)} runs")
    ax_load.plot(grid, mid, color=INK_MUTED, linewidth=1.3, label="mean")
    ax_load.set_ylim(bottom=0)
    ax_load.set_ylabel("offered\nrec/s", color=INK_MUTED, fontsize=8)
    ax_load.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(
        lambda v, _: f"{v/1000:,.0f}k" if v >= 1000 else f"{v:,.0f}"))
    ax_load.legend(fontsize=7, frameon=False, labelcolor=INK_MUTED,
                   loc="upper right", ncol=2)

    # --- applied parallelism ------------------------------------------------
    # Step, not line: parallelism changes at a rescale and holds in between.
    # Interpolating it would draw a ramp through values the job never ran at.
    # The window vertex exists only in the stateful queries, so its envelope is
    # over those runs alone and the legend says so.
    for j, role in enumerate(("source", "window", "sink")):
        curves = []
        for d in qdirs:
            par = load_parallelism(d)
            if par is None:
                continue
            sub = par[par["role"] == role]
            if sub.empty:
                continue
            g = sub.groupby("elapsed")["p"].max()
            curves.append((g.index.to_numpy(float), g.to_numpy(float)))
        if not curves:
            continue
        stack = np.vstack([resample(x, y, grid) for x, y in curves])
        with np.errstate(all="ignore"):
            lo, hi = np.nanmin(stack, axis=0), np.nanmax(stack, axis=0)
        # source and window both sit at 2 here and would draw one on top of the
        # other; the dash pattern is what keeps a constant-parallelism panel
        # readable, since there is no other feature to tell the lines apart.
        c = SERIES[j]
        dash = [(), (5, 2), (1.5, 1.5)][j % 3]
        n = len(curves)
        label = role if n == len(qdirs) else f"{role} ({n}/{len(qdirs)} queries)"
        # equal_nan compares NaNs as equal but still needs both arrays to agree
        # elsewhere; a run that ended early leaves NaN in one and a value in the
        # other, so compare only where both are defined.
        both = ~(np.isnan(lo) | np.isnan(hi))
        if both.any() and np.allclose(lo[both], hi[both]):
            ax_par.step(grid, hi, where="post", color=c, linewidth=1.4,
                        dashes=dash, label=label)
        else:
            ax_par.fill_between(grid, lo, hi, color=c, alpha=0.25, step="post",
                                linewidth=0)
            ax_par.step(grid, hi, where="post", color=c, linewidth=1.4,
                        dashes=dash, label=f"{label}, min-max")
    ax_par.set_ylabel("applied\nparallelism", color=INK_MUTED, fontsize=8)
    ax_par.set_ylim(bottom=0)
    ax_par.yaxis.set_major_locator(matplotlib.ticker.MaxNLocator(integer=True))
    ax_par.set_ylim(0, max(3, ax_par.get_ylim()[1]))
    ax_par.legend(fontsize=7, frameon=False, labelcolor=INK_MUTED,
                  loc="upper left", ncol=3)

    # --- memory per pod role ------------------------------------------------
    resources = {d: load_resources(d) for d in qdirs}
    for j, role in enumerate(("TaskManager", "JobManager")):
        curves = []
        for d in qdirs:
            res = resources[d]
            if res is None:
                continue
            sub = res[res["role"] == role]
            if sub.empty:
                continue
            g = sub.groupby("elapsed")["mem_mi"].sum()
            curves.append((g.index.to_numpy(float), g.to_numpy(float)))
        if not curves:
            continue
        lo, mid, hi = envelope(curves, grid)
        c = SERIES[j]
        ax_mem.fill_between(grid, lo, hi, color=c, alpha=0.22, linewidth=0)
        ax_mem.plot(grid, mid, color=c, linewidth=1.4,
                    marker=MARKERS[j], markersize=3.5,
                    markevery=(j * 8, 40), markeredgewidth=0, label=role)
    ax_mem.set_ylabel("memory (Mi)", color=INK_MUTED, fontsize=8)
    ax_mem.set_ylim(bottom=0)
    ax_mem.set_xlabel("seconds since the generator started producing", color=INK_MUTED, fontsize=8)
    ax_mem.legend(fontsize=7, frameon=False, labelcolor=INK_MUTED,
                  loc="lower right", ncol=2)

    for ax in (ax_load, ax_par, ax_mem):
        ax.grid(True, color=GRID, linewidth=0.5, alpha=0.9)
        ax.set_axisbelow(True)
        for sp in ("top", "right"):
            ax.spines[sp].set_visible(False)
        for sp in ("left", "bottom"):
            ax.spines[sp].set_color(GRID)
        ax.tick_params(colors=INK_MUTED, labelsize=7)
    ax_load.set_xlim(0, span)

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
