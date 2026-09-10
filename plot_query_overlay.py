#!/usr/bin/env python3
"""Two or more queries of one suite on ONE five-panel timeline.

    python3 plot_query_overlay.py <run_dir> <run_dir> [...] -o out.pdf \
        --title "Q4 vs Q5 — autoscaler off"

WHY THIS EXISTS
plot_benchmark_timeline.py gives one query a page. That is the right form when
the query is the subject, and the wrong one when the COMPARISON is: reading
"Q4 peaks at 500k backlog, Q5 at 21k" off two facing pages asks the reader to
hold five panels in their head while turning a page. Queries that behave alike
-- same operator shape, same panel structure, different magnitude -- are better
overlaid.

Panels are the same five, in the same order, as
`plot_benchmark_timeline.py --panels input,backlog,backpressure,cpu,latency`:
parallelism and memory are invariant across a fixed-parallelism suite and are
plotted once by plot_suite_common.py.

THE ONE STRUCTURAL DIFFERENCE
In the per-query figure, colour carries the VERTEX (source blue, window orange,
sink green). Here colour has to carry the QUERY, because the query is what the
reader is being asked to tell apart, and it must mean the same thing in all
five panels. So the second dimension moves to marker and dash:

    colour  = query          (Q4, Q5, ... in the order given on the command line)
    marker  = vertex or pod role. Vertices are fixed (source o, window s,
              sink ^); pod roles are assigned from whichever roles the run
              contains, since a NebulaStream run has Nebula worker/coordinator
              where a Flink run has TaskManager/JobManager.
    dash    = the metric pair within a panel (busy dashed vs backpressured
              solid; p95 dashed vs p50 solid) -- the same convention the
              per-query figures use, so the two figure types stay readable
              together.

Markers are drawn sparsely (markevery) and OFFSET per query, so that where two
curves coincide -- which is the whole point of the input-rate panel, and much
of the latency panel -- the reader can still see that there are two of them.

BACKPRESSURE IS PLOTTED ONLY WHEN IT EXISTS
Two queries x three vertices x two metrics is twelve series, and a twelve-entry
legend covers the curves it labels. Backpressure is normally flat at zero in
this suite, so it is drawn only when some vertex reaches
--backpressure-floor (default 5% of wall time). Below that the measured maximum
goes into the panel title instead: the same claim, stated as a number rather
than as six flat lines the reader has to squint at.

BACKLOG IS ON A SYMLOG AXIS
Queries chosen for an overlay tend to differ by more in backlog than in
anything else (Q4 500k vs Q5 21k, 24x). On a linear axis the smaller query is a
flat line on zero. symlog keeps a linear segment through zero -- backlog really
does reach exactly 0, which a log axis cannot draw -- and goes logarithmic
above `--backlog-linthresh`.
"""
import argparse
import math
import os
import sys

import matplotlib

matplotlib.use("Agg")
matplotlib.rcParams["pdf.fonttype"] = 42
matplotlib.rcParams["ps.fonttype"] = 42
import matplotlib.pyplot as plt
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from plot_benchmark_timeline import (  # noqa: E402
    GRID,
    INK,
    INK_MUTED,
    IDLE_BAND,
    ROLE_CPU_REQUEST_M,
    ROLE_ORDER,
    SERIES,
    VERTEX_ROLES,
    find_latency_path,
    find_timeline_path,
    idle_spans,
    load_backpressure,
    load_input_curve,
    load_latency,
    load_pending,
    load_resources,
    load_restart_events,
    newest,
    pod_role,
    production_anchor,
    role_sorted,
    style_axis,
    vertex_role,
)

# Marker per role, shared by the vertex panels and the pod panel. A role keeps
# its marker in every panel of every figure this script draws.
VERTEX_MARKER = {"source": "o", "window": "s", "sink": "^"}
# Pod roles are whatever the run actually contains, in a stable order -- a
# NebulaStream run has "Nebula worker"/"Nebula coordinator" where a Flink run
# has TaskManager/JobManager, and hardcoding the Flink pair drew an empty CPU
# panel for every NebulaStream suite.
POD_MARKER_CYCLE = ["s", "o", "^", "D", "v"]

PANELS = ["input", "backlog", "backpressure", "cpu", "latency"]


def short_label(run_dir):
    """Q4SlidingWindowFilterSPS30 -> Q4."""
    name = os.path.basename(os.path.normpath(run_dir))
    for i, ch in enumerate(name):
        if i and not ch.isdigit() and not name[i - 1].isdigit():
            continue
        if i and not ch.isdigit():
            return name[:i]
    return name[:6]


class Query:
    """Everything one run directory contributes, already rebased to seconds."""

    def __init__(self, run_dir, colour, marker_offset, bucket_seconds, pod_prefixes):
        self.dir = run_dir
        self.label = short_label(run_dir)
        self.colour = colour
        self.offset = marker_offset

        timeline = find_timeline_path(run_dir)
        latency = find_latency_path(run_dir)
        if not latency:
            sys.exit(f"error: no latency_output.log(.gz) in {run_dir}")

        self.t0 = production_anchor(run_dir)
        self.rate, self.lag = load_input_curve(timeline)
        self.pending = load_pending(newest(os.path.join(run_dir, "throughput_*.csv")))
        self.bp = load_backpressure(newest(os.path.join(run_dir, "backpressure_*.csv")))
        self.res = load_resources(newest(os.path.join(run_dir, "resources_*.csv")), pod_prefixes)
        self.restarts = load_restart_events(timeline)
        self.lat = load_latency(latency, bucket_seconds)
        if self.lat.empty:
            sys.exit(f"error: no parseable latency lines in {latency}")

        if self.t0 is None:
            # Without the generator anchor the runs cannot be put on a common
            # axis at all -- each would be rebased on a different event.
            sys.exit(
                f"error: {run_dir} has no production_start_epoch in run_metadata; "
                "an overlay needs a shared time origin"
            )

    def secs(self, series):
        return (series - self.t0).dt.total_seconds()

    def design_mean(self):
        import glob
        import json

        meta = sorted(glob.glob(os.path.join(self.dir, "run_metadata", "*.json")))
        if not meta:
            return None
        try:
            with open(meta[-1]) as fh:
                dg = (json.load(fh) or {}).get("datagen", {})
            return dg["data_rate_per_period"] / (dg["period_ms"] / 1000.0)
        except (OSError, KeyError, TypeError, ZeroDivisionError, ValueError):
            return None


def plot_line(ax, x, y, colour, marker, offset, dashed=False, label=None,
              every=12, linewidth=1.6):
    """One series, with sparse markers offset so coincident curves stay legible."""
    ax.plot(
        x, y,
        color=colour,
        linewidth=linewidth,
        linestyle="--" if dashed else "-",
        alpha=0.9 if dashed else 1.0,
        marker=marker,
        markersize=4.5,
        markevery=(offset, every),
        markeredgewidth=0,
        label=label,
    )


def main():
    ap = argparse.ArgumentParser(
        description="Overlay several queries of one suite on a single five-panel timeline."
    )
    ap.add_argument("run_dirs", nargs="+", help="benchmark_results/<suite>/<Q_label>/ ...")
    ap.add_argument("-o", "--output", required=True)
    ap.add_argument("--bucket-seconds", type=int, default=5)
    ap.add_argument("--title", default=None)
    ap.add_argument(
        "--panels", default=",".join(PANELS),
        help="comma-separated subset of: " + ", ".join(PANELS),
    )
    ap.add_argument(
        "--backlog-linthresh", type=float, default=1000.0,
        help="backlog symlog: records below this are drawn on a linear scale "
        "(default 1000). Set 0 to force a plain linear axis.",
    )
    ap.add_argument(
        "--backpressure-floor", type=float, default=5.0,
        help="plot the backpressured series only when some vertex reaches this "
        "%% of wall time (default 5). Below it the measured maximum goes in the "
        "panel title instead, which keeps the legend readable.",
    )
    ap.add_argument(
        "--pod-prefix", default="luftdaten-job,nebula-worker,nebula-cli",
        help="comma-separated pod-name prefixes kept in the CPU panel",
    )
    args = ap.parse_args()

    wanted = [p.strip() for p in args.panels.split(",") if p.strip()]
    unknown = [p for p in wanted if p not in PANELS]
    if unknown:
        sys.exit(f"error: unknown panel(s) {', '.join(unknown)}; choose from {', '.join(PANELS)}")

    prefixes = [p.strip() for p in args.pod_prefix.split(",") if p.strip()]
    queries = [
        Query(d, SERIES[i % len(SERIES)], 3 * i, args.bucket_seconds, prefixes)
        for i, d in enumerate(args.run_dirs)
    ]

    have = {
        "input": any(not q.rate.empty for q in queries),
        "backlog": any(not (q.pending.empty and q.lag.empty) for q in queries),
        "backpressure": any(not q.bp.empty for q in queries),
        "cpu": any(not q.res.empty for q in queries),
        "latency": True,
    }
    active = [p for p in PANELS if p in wanted and have[p]]
    if not active:
        sys.exit("error: none of the requested panels has any data")

    # Latency is the panel the figure exists for, and on a log axis it gets
    # stretched by whatever single outlier the run contains -- for the windowed
    # queries, the end-of-stream flush an hour of event time after the last
    # input. Giving it extra height keeps the body of the curve legible instead
    # of squashed against the bottom by an outlier in the drain.
    weights = [1.6 if name == "latency" else 1.0 for name in active]
    fig, axes = plt.subplots(
        len(active), 1, figsize=(13, 2.6 * sum(weights)), sharex=True,
        facecolor="white", gridspec_kw={"height_ratios": weights},
    )
    if len(active) == 1:
        axes = [axes]
    ax_by = dict(zip(active, axes))

    # Shaded band: only where EVERY query's generator has stopped. The runs are
    # sequential, so their drains begin a few seconds apart; shading the union
    # would claim silence for a query that was still producing.
    spans = []
    for q in queries:
        dm = q.design_mean()
        s = idle_spans(q.rate, dm, q.t0)
        last = (q.rate["ts"].max() - q.t0).total_seconds() if not q.rate.empty else None
        spans.append([(a, b) for a, b in s if last is not None and b >= last - 1])
    band = None
    if all(spans):
        band = (max(s[0][0] for s in spans), min(s[-1][1] for s in spans))
        if band[1] <= band[0]:
            band = None

    restart_secs = sorted({round(q.secs(pd.Series([r])).iloc[0]) for q in queries for r in q.restarts})

    def decorate(ax, first=False):
        if band:
            ax.axvspan(*band, color=IDLE_BAND, zorder=0,
                       label="all generators finished — drain" if first else None)
        for i, x in enumerate(restart_secs):
            ax.axvline(x, color=INK_MUTED, linestyle=":", linewidth=1.1, alpha=0.8, zorder=1,
                       label="job reached RUNNING" if (first and i == 0) else None)

    def legend(ax, ncol=2, loc="upper right"):
        ax.legend(fontsize=7.5, loc=loc, frameon=False, ncol=ncol, labelcolor=INK_MUTED)

    # 1 — input rate. Both curves are drawn even though the suite offers every
    #     query the same load (0.004% spread): showing them coincide is the
    #     evidence for that claim, and it is what makes the markers necessary.
    if "input" in ax_by:
        ax = ax_by["input"]
        decorate(ax, first=True)
        for q in queries:
            if q.rate.empty:
                continue
            plot_line(ax, q.secs(q.rate["ts"]), q.rate["rate"], q.colour, "o", q.offset,
                      label=f"{q.label} — produced into Kafka (10s mean)", every=10, linewidth=1.7)
        dm = next((q.design_mean() for q in queries if q.design_mean()), None)
        if dm:
            ax.axhline(dm, color=INK_MUTED, linestyle="--", linewidth=1.1,
                       label=f"configured mean {dm:,.0f} rec/s")
        style_axis(ax, "records / s", "Input rate — the load each query received")
        legend(ax)

    # 2 — backlog
    if "backlog" in ax_by:
        ax = ax_by["backlog"]
        decorate(ax)
        peak = 0.0
        for q in queries:
            if q.pending.empty:
                continue
            for role, vertex, group in role_sorted(q.pending):
                peak = max(peak, float(group["pending"].max()))
                plot_line(ax, q.secs(group["ts"]), group["pending"], q.colour,
                          VERTEX_MARKER[role], q.offset,
                          label=f"{q.label} — pendingRecords ({role})", every=8, linewidth=1.7)
        lt = args.backlog_linthresh
        if lt > 0 and peak > 10 * lt:
            ax.set_yscale("symlog", linthresh=lt)
            ax.set_ylim(0, peak * 2)
            # Explicit decade ticks. The default symlog locator also emits minor
            # ticks inside the LINEAR segment, which puts a 10^2 label right
            # next to the 0 label and reads as a broken log axis.
            ticks = [0]
            v = lt
            while v <= peak * 2:
                ticks.append(v)
                v *= 10
            ax.set_yticks(ticks)
            ax.minorticks_off()
            unit = f"records (symlog: linear 0-{lt:,.0f})"
        else:
            unit = "records"
        style_axis(ax, unit, "Backlog — source pendingRecords (true backlog)")
        legend(ax)

    # 3 — busy / backpressure
    if "backpressure" in ax_by:
        ax = ax_by["backpressure"]
        decorate(ax)
        # Two queries x three vertices x two metrics is twelve series, and a
        # twelve-entry legend covers the curves it labels. Backpressure is the
        # metric that is usually flat at zero, so it is plotted only when some
        # vertex actually reaches --backpressure-floor; below that it is
        # reported as a measured maximum in the panel title, which says the
        # same thing in less space and without asserting it from a flat line
        # the reader has to squint at.
        peaks = {
            q.label: (0.0 if q.bp.empty else float(q.bp["backpressure_pct"].max()))
            for q in queries
        }
        show_bp = any(v >= args.backpressure_floor for v in peaks.values())
        entries = 0
        for q in queries:
            if q.bp.empty:
                continue
            for role, vertex, group in role_sorted(q.bp):
                x = q.secs(group["ts"])
                plot_line(ax, x, group["busy_pct"], q.colour, VERTEX_MARKER[role], q.offset,
                          dashed=True, label=f"{q.label} busy — {role}", every=8, linewidth=1.4)
                entries += 1
                if show_bp:
                    plot_line(ax, x, group["backpressure_pct"], q.colour, VERTEX_MARKER[role],
                              q.offset, label=f"{q.label} backpressured — {role}", every=8,
                              linewidth=1.7)
                    entries += 1
        if show_bp:
            title = "Busy (dashed) and backpressured (solid) time per vertex"
        else:
            measured = ", ".join(f"{k} \u2264 {v:.1f}%" for k, v in peaks.items())
            title = ("Busy time per vertex — backpressure never plotted: it stays at "
                     f"{measured} across every vertex for the whole run")
        legend_rows = math.ceil(entries / 3)
        ax.set_ylim(-4, 100 + 15 * legend_rows)
        ax.set_yticks([0, 20, 40, 60, 80, 100])
        style_axis(ax, "% of wall time", title)
        legend(ax, ncol=3)

    # 4 — CPU per pod role. Per ROLE rather than per pod: two queries x two pods
    #     is already four lines, and the pod's replicaset-hash name carries
    #     nothing the role does not.
    if "cpu" in ax_by:
        ax = ax_by["cpu"]
        decorate(ax)
        top = 0.0
        present = [r for r in ROLE_ORDER if any(
            not q.res.empty and (q.res["role"] == r).any() for q in queries)]
        present += sorted({r for q in queries if not q.res.empty
                           for r in q.res["role"].unique()} - set(present))
        pod_marker = {r: POD_MARKER_CYCLE[i % len(POD_MARKER_CYCLE)]
                      for i, r in enumerate(present)}
        # The engine pod is the one worth a solid line; everything else is
        # support and gets a dashed one.
        engine = present[-1] if present else None
        for q in queries:
            if q.res.empty:
                continue
            for role in present:
                g = q.res[q.res["role"] == role]
                if g.empty:
                    continue
                g = g.groupby("ts", as_index=False)["cpu_m"].sum()
                top = max(top, float(g["cpu_m"].max()))
                plot_line(ax, q.secs(g["ts"]), g["cpu_m"], q.colour, pod_marker[role], q.offset,
                          dashed=(role != engine), label=f"{q.label} — {role}",
                          every=6, linewidth=1.7)
        drawn = []
        for role in present:
            req = ROLE_CPU_REQUEST_M.get(role)
            if req and any(not q.res.empty and (q.res["role"] == role).any() for q in queries):
                ax.axhline(req, color=INK_MUTED, linestyle="--", linewidth=1.1,
                           label=f"{role} request ({req:,.0f}m)")
                drawn.append(req)
        rows = math.ceil((len(present) * len(queries) + len(drawn)) / 2)
        ax.set_ylim(0, max([top] + drawn or [1.0]) * (1.12 + 0.10 * rows))
        style_axis(ax, "millicores",
                   "CPU per pod role — metrics-server refreshes ~every 50s, so this is a ~50s average")
        legend(ax)

    # 5 — latency
    if "latency" in ax_by:
        ax = ax_by["latency"]
        decorate(ax)
        for q in queries:
            x = q.secs(q.lat["ts"])
            plot_line(ax, x, q.lat["p50"], q.colour, "o", q.offset,
                      label=f"{q.label} — p50", every=8, linewidth=1.7)
            plot_line(ax, x, q.lat["p95"], q.colour, "^", q.offset,
                      dashed=True, label=f"{q.label} — p95", every=8, linewidth=1.4)
        ax.set_yscale("log")
        style_axis(ax, "latency (ms, log scale)",
                   f"End-to-end latency, {args.bucket_seconds}s buckets — "
                   "gaps are real: no records arrived there")
        legend(ax)

    axes[-1].set_xlabel("time since generator started producing (s)", color=INK_MUTED, fontsize=9)
    title = args.title or " vs ".join(q.label for q in queries)
    fig.suptitle(title, color=INK, fontsize=12, x=0.01, ha="left", y=0.997)
    fig.tight_layout(rect=(0, 0, 1, 0.985))
    fig.savefig(args.output, dpi=150, facecolor="white")
    print(f"Saved to {args.output}")
    for q in queries:
        print(f"  {q.label}: colour {q.colour}, marker offset {q.offset}")
    if band:
        print(f"  shaded {band[0]:.0f}-{band[1]:.0f}s: all generators finished")


if __name__ == "__main__":
    main()
