#!/usr/bin/env python3
"""Pairwise-comparison figures and the summary table -- rendering pass.

    venv/bin/python3 comparisons/render_comparisons.py

Reads only comparisons/data/metrics.csv and comparisons/data/timelines.json
(written by extract_metrics.py); every number drawn or typeset comes from
there. Writes to comparisons/figures/ and comparisons/tables/.

Pairs (all use ONE phase definition, the generator schedule -- records are
assigned to a phase by their datagenTimestamp; see README):
  A  F-Static vs F-Auto
  B  F-Static vs NES-Single
  C  F-Auto  vs NES-Dist
"""
import json
import os
import sys

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))

import thesis_figstyle as fs  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import Patch  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402

BROKER = "kafka_log_end_offset (classify_phases)"
SCHEDULE = "datagen_schedule, t0 = first datagenTimestamp"
SCHEDULE_META = "datagen_schedule, t0 = production_start_epoch (superseded)"

# One colour per setup in EVERY figure (from the thesis categorical palette).
# NES setups additionally carry a hatch, so identity never rests on colour alone
# (F-Auto orange vs NES-Dist green is the weakest pair under deuteranopia).
SETUP_COLOR = {
    "F-Static": fs.SERIES[0],    # blue
    "F-Auto": fs.SERIES[1],      # orange
    "NES-Single": fs.SERIES[2],  # green
    "NES-Dist": fs.SERIES[5],    # dark green
}
SETUP_HATCH = {"F-Static": None, "F-Auto": None, "NES-Single": "////", "NES-Dist": "\\\\\\\\"}

PAIRS = {
    "A": ("F-Static", "F-Auto", SCHEDULE, "Q4"),
    "B": ("F-Static", "NES-Single", SCHEDULE, "Q1"),
    "C": ("F-Auto", "NES-Dist", SCHEDULE, "Q3"),
}
NATIVE_METHOD = {s: SCHEDULE for s in ("F-Static", "F-Auto", "NES-Single", "NES-Dist")}
QUERIES = ["Q1", "Q2", "Q3", "Q4", "Q5"]
PHASES = [("burst1", "burst 1"), ("burst2", "burst 2"), ("steady", "steady state")]
LAT_FLOOR = 0.5  # ms; bar base on the log axis

FIG = os.path.join(HERE, "figures")
TAB = os.path.join(HERE, "tables")


def load():
    df = pd.read_csv(os.path.join(HERE, "data", "metrics.csv"), na_values=["NA"])
    with open(os.path.join(HERE, "data", "timelines.json")) as fh:
        tl = json.load(fh)
    return df, tl


def pick(df, setup, method, phase, query, col):
    r = df[(df.setup == setup) & (df.phase_method == method) & (df.phase == phase) & (df["query"] == query)]
    if len(r) != 1:
        return np.nan
    return r.iloc[0][col]


def bar_kw(setup):
    return dict(color=SETUP_COLOR[setup], hatch=SETUP_HATCH[setup], edgecolor="white",
                linewidth=0.0)


def pair_figure(df, key):
    s1, s2, method, _ = PAIRS[key]
    setups = (s1, s2)
    fig = plt.figure(figsize=(fs.TEXTWIDTH_IN, 5.6))
    gs = fig.add_gridspec(3, 3, height_ratios=[1, 1, 1.05], hspace=0.55, wspace=0.08, top=0.88)
    lat_axes = [[fig.add_subplot(gs[r, c]) for c in range(3)] for r in range(2)]
    cpu_ax = fig.add_subplot(gs[2, :])

    x = np.arange(len(QUERIES))
    w = 0.38
    all_vals = []
    for r, stat in enumerate(("p50", "p95")):
        for c, (phase, plabel) in enumerate(PHASES):
            ax = lat_axes[r][c]
            for i, s in enumerate(setups):
                vals = np.array([pick(df, s, method, phase, q, stat) for q in QUERIES], float)
                all_vals += list(vals[np.isfinite(vals)])
                ax.bar(x + (i - 0.5) * w, np.maximum(vals, LAT_FLOOR) - LAT_FLOOR, w,
                       bottom=LAT_FLOOR, **bar_kw(s))
            ax.set_yscale("log")
            ax.set_xticks(x, QUERIES)
            fs.style_axis(ax, title=f"{stat} — {plabel}")
            ax.grid(axis="x", visible=False)
            if c:
                ax.tick_params(labelleft=False)
            else:
                ax.set_ylabel(fs.Y_LATENCY, color=fs.INK_MUTED)
    # Same y-limits for every latency panel and both setups.
    top = 10 ** np.ceil(np.log10(max(all_vals) * 1.05))
    for row in lat_axes:
        for ax in row:
            ax.set_ylim(LAT_FLOOR, top)

    for i, s in enumerate(setups):
        mean = np.array([pick(df, s, method, "overall", q, "cpu_mean_m") for q in QUERIES], float)
        peak = np.array([pick(df, s, method, "overall", q, "cpu_peak_m") for q in QUERIES], float)
        xi = x + (i - 0.5) * w
        cpu_ax.bar(xi, mean, w, **bar_kw(s))
        cpu_ax.scatter(xi, peak, marker="_", s=180, linewidths=1.6, color=SETUP_COLOR[s], zorder=3)
    cpu_ax.set_xticks(x, QUERIES)
    cpu_ax.set_ylim(0, None)
    fs.style_axis(cpu_ax, ylabel=fs.Y_CPU, title="Engine CPU — mean (bar) and peak (tick), summed over engine pods")
    cpu_ax.grid(axis="x", visible=False)
    fs.compact_numbers(cpu_ax)

    handles = [Patch(facecolor=SETUP_COLOR[s], hatch=SETUP_HATCH[s], edgecolor="white", label=s)
               for s in setups]
    handles.append(Line2D([], [], color=fs.INK_MUTED, marker="_", linestyle="none",
                          markersize=10, markeredgewidth=1.6, label="CPU peak"))
    fig.legend(handles=handles, loc="upper center", bbox_to_anchor=(0.5, 0.965), ncol=3,
               frameon=False, fontsize=fs.LEGEND_PT, labelcolor=fs.INK_MUTED)
    out = os.path.join(FIG, f"pair{key}_{s1}_vs_{s2}_bars.pdf")
    save(fig, out)
    return out


# Additional timelines beyond each pair's main query: (pair, query, axes title?).
# Added 2026-11-18 without an in-figure title line, as requested.
EXTRA_TIMELINES = [("A", "Q3", False)]


def timeline_figure(df, tl, key, query=None, with_title=True):
    s1, s2, method, q = PAIRS[key]
    q = query or q
    mkey = "broker" if method == BROKER else "schedule"
    fig, ax = plt.subplots(figsize=(fs.TEXTWIDTH_IN, 2.7))
    # Burst phases: the generator schedule, identical for both setups.
    for a, b in tl[f"{s1}|{q}"][mkey]["windows"]:
        ax.axvspan(a, b, color=fs.IDLE_BAND, linewidth=0, zorder=0)
    restart_drawn = False
    for s in (s1, s2):
        for a, b in tl[f"{s}|{q}"]["restarts"]:
            ax.axvspan(a, b, facecolor="none", edgecolor=SETUP_COLOR[s], hatch="xx",
                       linewidth=0, alpha=0.3, zorder=0.5)
            restart_drawn = True
    for s in (s1, s2):
        bins = tl[f"{s}|{q}"]["bins"]
        t = np.array(bins["t"]) + 2.5
        for stat, ls, lw in (("p95", "-", fs.LW_DATA), ("p50", (0, (2.5, 1.5)), fs.LW_SECONDARY)):
            xs, ys = fs.break_gaps(t, np.array(bins[stat], float))
            ax.plot(xs, ys, color=SETUP_COLOR[s], linestyle=ls, linewidth=lw)
    ax.set_yscale("log")
    # Crop to the end of output: a restart after the last output must not
    # stretch the axis over empty production time.
    last = max(tl[f"{s}|{q}"]["bins"]["t"][-1] + 5 for s in (s1, s2))
    ax.set_xlim(-10, last + 10)
    fs.style_axis(ax, ylabel=fs.Y_LATENCY,
                  title=f"{q}: end-to-end latency by production time (5 s bins)" if with_title else None)
    ax.set_xlabel(fs.X_LABEL, color=fs.INK_MUTED)

    handles = []
    for s in (s1, s2):
        handles.append(Line2D([], [], color=SETUP_COLOR[s], linestyle="-", label=f"{s} p95"))
        handles.append(Line2D([], [], color=SETUP_COLOR[s], linestyle=(0, (2.5, 1.5)),
                              linewidth=fs.LW_SECONDARY, label=f"{s} p50"))
    handles.append(Patch(facecolor=fs.IDLE_BAND, label="burst phase"))
    if restart_drawn:
        handles.append(Patch(facecolor="none", edgecolor=SETUP_COLOR["F-Auto"], hatch="xx",
                             linewidth=0, label="F-Auto job restarting"))
    fs.legend_top(ax, ncol=3, handles=handles, labels=[h.get_label() for h in handles])
    out = os.path.join(FIG, f"pair{key}_{s1}_vs_{s2}_{q}_timeline.pdf")
    save(fig, out)
    return out


def save(fig, out):
    """fs.save(), plus a PNG copy in $COMPARISONS_PREVIEW for eyeballing."""
    prev = os.environ.get("COMPARISONS_PREVIEW")
    if prev:
        os.makedirs(prev, exist_ok=True)
        fig.savefig(os.path.join(prev, os.path.basename(out)[:-4] + ".png"),
                    bbox_inches="tight", dpi=130)
    fs.save(fig, out)


def tex_num(v, digits=0):
    if v is None or (isinstance(v, float) and not np.isfinite(v)):
        return "--"
    return f"{v:,.{digits}f}".replace(",", "{,}")


def summary_table(df):
    lines = [
        r"% generated by comparisons/render_comparisons.py from comparisons/data/metrics.csv -- do not edit",
        r"\begin{tabular}{llrrrrr}",
        r"\toprule",
        r"Setup & Query & \multicolumn{2}{c}{Overall latency (ms)} & Burst 1 & Engine CPU & Output \\",
        r"\cmidrule(lr){3-4}",
        r" & & mean & p95 & p95 (ms) & mean (m) & tuples \\",
        r"\midrule",
    ]
    setups = ["F-Static", "F-Auto", "NES-Single", "NES-Dist"]
    for k, s in enumerate(setups):
        m = NATIVE_METHOD[s]
        for i, q in enumerate(QUERIES):
            cells = [s if i == 0 else "", q,
                     tex_num(pick(df, s, m, "overall", q, "mean")),
                     tex_num(pick(df, s, m, "overall", q, "p95")),
                     tex_num(pick(df, s, m, "burst1", q, "p95")),
                     tex_num(pick(df, s, m, "overall", q, "cpu_mean_m")),
                     tex_num(pick(df, s, m, "overall", q, "output_tuples"))]
            lines.append(" & ".join(cells) + r" \\")
        if k < len(setups) - 1:
            lines.append(r"\midrule")
    lines += [r"\bottomrule", r"\end{tabular}", ""]
    out = os.path.join(TAB, "summary_table.tex")
    with open(out, "w") as fh:
        fh.write("\n".join(lines))
    return out


def main():
    fs.apply()
    os.makedirs(FIG, exist_ok=True)
    os.makedirs(TAB, exist_ok=True)
    df, tl = load()
    if len(sys.argv) == 4 and sys.argv[1] == "--timeline":
        # render one extra timeline only, leaving every other output untouched
        key, q = sys.argv[2], sys.argv[3]
        flag = next((t for k, qq, t in EXTRA_TIMELINES if (k, qq) == (key, q)), True)
        print(timeline_figure(df, tl, key, q, with_title=flag))
        return
    for key in PAIRS:
        print(pair_figure(df, key))
        print(timeline_figure(df, tl, key))
    for key, q, flag in EXTRA_TIMELINES:
        print(timeline_figure(df, tl, key, q, with_title=flag))
    print(summary_table(df))


if __name__ == "__main__":
    main()
