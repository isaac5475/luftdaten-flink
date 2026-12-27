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
import thesis_figstyle as fs  # noqa: E402
from plot_benchmark_timeline import (  # noqa: E402
    GRID,
    INK,
    INK_MUTED,
    IDLE_BAND,
    ROLE_ABBREV,
    ROLE_CPU_REQUEST_M,
    ROLE_ORDER,
    SERIES,
    VERTEX_ROLES,
    find_latency_path,
    find_timeline_path,
    idle_spans,
    in_spans,
    kafka_totals,
    pending_incomplete,
    load_backpressure,
    load_input_curve,
    load_latency,
    load_pending,
    load_resources,
    load_job_events,
    load_parallelism,
    newest,
    pod_role,
    production_anchor,
    rest_running_view,
    restart_intervals,
    role_sorted,
    run_window,
    running_events,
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
        start, end = run_window(run_dir)
        events = load_job_events(timeline, start, end)
        self.restarts = running_events(events)
        self.lat = load_latency(latency, bucket_seconds)
        if self.lat.empty:
            sys.exit(f"error: no parseable latency lines in {latency}")
        par = load_parallelism(newest(os.path.join(run_dir, "parallelism_*.csv")))
        data_end = max(f["ts"].max() for f in (self.rate, self.pending, self.bp, self.res,
                                               self.lat, par) if not f.empty)
        self.intervals = restart_intervals(events, run_end=data_end)
        for iv in self.intervals:
            if iv["open"]:
                _, back = rest_running_view(par, iv["start"])
                if back is not None:
                    iv["end"], iv["open"] = back, False
        # Where pendingRecords summed only some source subtasks (autoscaler
        # scale-ups, runs before the poller fix) or did not exist (restarts),
        # the broker-side lag is drawn instead, as in the per-query timeline.
        bad_polls, bad_spans = pending_incomplete(run_dir, par)
        if not self.pending.empty and not bad_polls.empty:
            src = self.pending["vertex_name"].astype(str).str.startswith("Source")
            self.pending = self.pending[~(src & self.pending["ts"].isin(set(bad_polls["ts"])))]
        spans = bad_spans + [(iv["start"], iv["end"]) for iv in self.intervals]
        self.broker_lag = pd.DataFrame()
        if spans and not self.pending.empty:
            kt = kafka_totals(timeline)
            if not kt.empty:
                keep = in_spans(kt["ts"], spans)
                keep = keep | keep.shift(1, fill_value=False) | keep.shift(-1, fill_value=False)
                self.broker_lag = kt[keep]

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
              every=12, linewidth=fs.LW_DATA):
    """One series, with sparse markers offset so coincident curves stay legible.

    The line breaks wherever the series' own sampling stops for longer than
    fs.GAP_FACTOR x its median interval (a job restart), instead of drawing a
    straight segment across the hole.
    """
    x, y = fs.break_gaps(x, y)
    ax.plot(
        x, y,
        color=colour,
        linewidth=linewidth,
        linestyle="--" if dashed else "-",
        alpha=0.9 if dashed else 1.0,
        marker=marker,
        markersize=3,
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
    fs.apply()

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
        # The panel draws source pendingRecords only, so broker lag alone (a
        # NebulaStream run has no pendingRecords) would leave it empty.
        "backlog": any(not q.pending.empty for q in queries),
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
    fig, axes = fs.timeline_figure(len(active), latency_last=active[-1] == "latency")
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

    # Each query restarts at its own times, so each gets its own band, hatched
    # in the query's colour: a Q4 restart explains a hole in the Q4 lines only.
    hatches = ["////", "\\\\\\\\", "xxxx", "...."]

    def decorate(ax, first=False):
        if band:
            ax.axvspan(*band, color=IDLE_BAND, zorder=0,
                       label="all generators finished (drain)" if first else None)
        for k, q in enumerate(queries):
            for i, iv in enumerate(q.intervals):
                a, b = (q.secs(pd.Series([iv["start"], iv["end"]]))).tolist()
                ax.axvspan(a, b, facecolor=fs.RESTART_BAND, edgecolor=q.colour,
                           hatch=hatches[k % len(hatches)], linewidth=0, alpha=0.6, zorder=0,
                           label=(f"{q.label} {fs.RESTART_LABEL}"
                                  if (first and i == 0) else None))
        for i, x in enumerate(restart_secs):
            ax.axvline(x, color=INK_MUTED, linestyle=":", linewidth=fs.LW_REFERENCE, alpha=0.8, zorder=1,
                       label="job RUNNING" if (first and i == 0) else None)

    def legend(ax, ncol=2, handles=None, labels=None):
        fs.legend_top(ax, ncol, handles=handles, labels=labels)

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
                      label=f"{q.label} produced into Kafka (10s mean)", every=10)
        dm = next((q.design_mean() for q in queries if q.design_mean()), None)
        if dm:
            ax.axhline(dm, color=fs.C_REFERENCE, linestyle="--", linewidth=fs.LW_REFERENCE,
                       label=f"configured mean {dm:,.0f} rec/s")
        ax.set_ylim(bottom=0)
        style_axis(ax, fs.Y_RATE, fs.OFFERED_TITLE)
        fs.compact_numbers(ax)
        legend(ax)

    # 2 — backlog
    if "backlog" in ax_by:
        ax = ax_by["backlog"]
        decorate(ax)
        peak = 0.0
        for q in queries:
            if not q.broker_lag.empty:
                peak = max(peak, float(q.broker_lag["lag"].max()))
                plot_line(ax, q.secs(q.broker_lag["ts"]), q.broker_lag["lag"], q.colour, "o",
                          q.offset, dashed=True, every=8, linewidth=fs.LW_SECONDARY,
                          label=f"{q.label} broker lag")
            if q.pending.empty:
                continue
            for role, vertex, group in role_sorted(q.pending):
                peak = max(peak, float(group["pending"].max()))
                plot_line(ax, q.secs(group["ts"]), group["pending"], q.colour,
                          VERTEX_MARKER[role], q.offset,
                          label=f"{q.label} pendingRecords ({role})", every=8)
        lt = args.backlog_linthresh
        if lt > 0 and peak > 10 * lt:
            ax.set_yscale("symlog", linthresh=lt)
            ax.set_ylim(0, peak * 1.2)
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
            unit = "records (symlog)"
            title = (f"Backlog — pendingRecords (solid), broker lag (dashed); symlog, "
                     f"linear below {lt:,.0f}"
                     if any(not q.broker_lag.empty for q in queries) else
                     f"Backlog — source pendingRecords (symlog axis, linear below {lt:,.0f})")
        else:
            unit = fs.Y_RECORDS
            title = ("Backlog — pendingRecords (solid), broker lag (dashed)"
                     if any(not q.broker_lag.empty for q in queries)
                     else "Backlog — source pendingRecords (true backlog)")
        style_axis(ax, unit, title)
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
                          dashed=True, label=f"{q.label} busy — {role}", every=8,
                          linewidth=fs.LW_SECONDARY)
                entries += 1
                if show_bp:
                    plot_line(ax, x, group["backpressure_pct"], q.colour, VERTEX_MARKER[role],
                              q.offset, label=f"{q.label} backpressured — {role}", every=8)
                    entries += 1
        if show_bp:
            title = "Busy (dashed) and backpressured (solid) time per vertex"
        else:
            measured = ", ".join(f"{k} \u2264 {v:.1f}%" for k, v in peaks.items())
            measured = ", ".join(f"{k} {v:.1f}%" for k, v in peaks.items())
            title = f"Busy time per vertex (max backpressure: {measured})"
        ax.set_ylim(-4, 104)
        ax.set_yticks([0, 50, 100])
        style_axis(ax, fs.Y_PCT, title)
        # Key: query by colour, vertex by marker -- five entries instead of
        # one per (query, vertex, metric).
        roles = [r for r in VERTEX_MARKER if any(
            not q.bp.empty and (q.bp["vertex_name"].map(vertex_role) == r).any()
            for q in queries)]
        handles = [plt.Line2D([], [], color=q.colour, linewidth=fs.LW_DATA) for q in queries]
        handles += [plt.Line2D([], [], color=INK_MUTED, linestyle="none",
                               marker=VERTEX_MARKER[r], markersize=3.5) for r in roles]
        labels = [q.label for q in queries] + roles
        legend(ax, ncol=len(labels), handles=handles, labels=labels)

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
                          dashed=(role != engine), label=f"{q.label} {role}",
                          every=6)
        drawn = []
        for role in present:
            req = ROLE_CPU_REQUEST_M.get(role)
            if req and any(not q.res.empty and (q.res["role"] == role).any() for q in queries):
                ax.axhline(req, color=fs.C_REFERENCE, linestyle="--", linewidth=fs.LW_REFERENCE,
                           label=f"{ROLE_ABBREV.get(role, role)} request {req:,.0f}m")
                drawn.append(req)
        ax.set_ylim(0, max([top] + drawn or [1.0]) * 1.05)
        style_axis(ax, fs.Y_CPU, "CPU per pod role (metrics-server ~50s average)")
        legend(ax, ncol=3)

    # 5 — latency
    if "latency" in ax_by:
        ax = ax_by["latency"]
        decorate(ax)
        for q in queries:
            x = q.secs(q.lat["ts"])
            plot_line(ax, x, q.lat["p50"], q.colour, "o", q.offset,
                      label=f"{q.label} p50", every=8)
            plot_line(ax, x, q.lat["p95"], q.colour, "^", q.offset,
                      dashed=True, label=f"{q.label} p95", every=8)
        ax.set_yscale("log")
        style_axis(ax, fs.Y_LATENCY,
                   f"End-to-end latency, {args.bucket_seconds}s buckets (gaps: no records arrived)")
        legend(ax, ncol=4)

    axes[-1].set_xlabel(fs.X_LABEL, color=INK_MUTED, fontsize=fs.BASE_PT)
    if args.title:
        fig.suptitle(args.title, color=INK, fontsize=fs.BASE_PT, x=0.01, ha="left", y=0.997)
        fig.tight_layout(rect=(0, 0, 1, 0.985))
    else:
        fig.tight_layout(h_pad=0.6)
    fs.save(fig, args.output)
    print(f"Saved to {args.output}")
    for q in queries:
        print(f"  {q.label}: colour {q.colour}, marker offset {q.offset}")
    if band:
        print(f"  shaded {band[0]:.0f}-{band[1]:.0f}s: all generators finished")
    for q in queries:
        for iv in q.intervals:
            a, b = q.secs(pd.Series([iv["start"], iv["end"]])).tolist()
            print(f"  {q.label} restart {a:.0f}-{b:.0f}s ({b - a:.0f}s)")


if __name__ == "__main__":
    main()
