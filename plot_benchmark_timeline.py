#!/usr/bin/env python3
"""
One figure per benchmark run directory: everything that happened, on one shared
time axis, so a latency curve can be read against the load that caused it.

    python3 plot_benchmark_timeline.py benchmark_results/<run>/<Q_label>/ -o out.png

Panels, top to bottom:
  1. input rate      - records/s produced into Kafka (10s-smoothed, from the
                       per-partition log_end_offset in the timeline CSV), with
                       the configured mean rate as a reference line and the
                       generator's idle stretches shaded.
  2. backlog         - the Flink source's own pendingRecords where available,
                       otherwise broker-reported consumer lag (which is a
                       checkpoint-commit sawtooth, not a true backlog - stated
                       in the panel title when that is what is being shown).
  3. parallelism     - applied parallelism per vertex (step plot).
  4. busy/backpressure - per vertex, % of wall time. This is the panel that
                       explains the latency curve: a vertex at 100% busy is
                       compute-bound, a vertex at high backpressure is waiting
                       on something downstream.
  5. CPU             - millicores, one panel, ONE LINE PER POD (own colour and
                       marker), against a request line per role.
  6. memory          - Mi, same treatment. Pods are drawn separately rather
                       than summed because a summed line hid the two things
                       that matter under the autoscaler: a TaskManager added by
                       a scale-up is a step that reads exactly like the
                       existing pods getting busier, and the JobManager
                       (1 CPU / 1024Mi) disappears next to a TaskManager
                       (4 CPU / 4096Mi). A pod keeps the same colour+marker in
                       both panels. Memory stays its own panel rather than a
                       second y-axis on the CPU one: two scales on a single
                       panel is the most misread chart form there is.
  7. latency         - p50 and p95 per bucket. The line BREAKS across gaps in
                       the data instead of interpolating over them, because the
                       load generator is silent for ~40% of every period and a
                       straight line across that hole reads as steady traffic.

Panels 3 and 6 (parallelism, memory) are INVARIANT across the queries of a
fixed-parallelism suite -- plot_suite_common.py draws them once for the whole
suite, with the measured spread as evidence. Repeating them in five per-query
figures spends five panels to say the same thing five times, so
`--panels input,backlog,backpressure,cpu,latency` drops them and leaves only
what actually differs per query. Under an autoscaler parallelism DOES vary, so
it stays in the default set.

Deliberate choices worth knowing:
  * Latency rows are sorted by receive timestamp before plotting. rtracker's 16
    worker threads write 3-7% of lines out of order (inversions up to ~4s), so
    an unsorted plot zigzags backwards.
  * All series are drawn from a fixed, colorblind-checked categorical order; the
    same vertex keeps the same colour across panels.
  * Rescale/restart markers come from the Kubernetes event stream in the
    timeline CSV.
  * t=0 is the instant the generator produced its first record
    (production_start_epoch, from run_metadata) -- the SAME origin the suite
    figures use, so a burst sits at the same x in every figure of the thesis.
    Falling back to "earliest sample of anything" is not equivalent: the lag
    poller starts ~20s before production and the sink starts after it, which
    slides the burst by tens of seconds relative to the load that caused it.
    Runs with no metadata still get the old fallback.
"""

import argparse
import bisect
import csv
import glob
import gzip
import math
import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

# Categorical palette, fixed order (validated colorblind-safe as a set on the
# adjacent pairlist). Series identity follows the entity, never its rank in a
# filtered subset, so a vertex keeps its colour in every panel.
SERIES = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300"]
INK = "#0b0b0b"
INK_MUTED = "#52514e"
GRID = "#d8d7d2"
IDLE_BAND = "#e8e7e3"

# Markers carry pod identity when the colour cycle wraps, and they also make
# the ~50s metrics-server plateaus visible as discrete samples rather than as
# one continuous line. 6 colours x 8 markers repeat only after 24 pods.
MARKERS = ["o", "s", "^", "D", "v", "P", "X", "*"]

# Panel order is fixed: load at the top, then what the system did with it, then
# the latency it produced. --panels selects a subset, it does not reorder.
ALL_PANELS = ["input", "backlog", "parallelism", "backpressure", "cpu", "memory", "latency"]


# ------------------------------------------------------------------- discovery


def newest(pattern):
    matches = sorted(glob.glob(pattern))
    return matches[-1] if matches else None


def find_timeline_path(run_dir):
    excluded = ("parallelism_", "resources_", "backpressure_", "throughput_", "checkpoints_")
    candidates = [
        p
        for p in glob.glob(os.path.join(run_dir, "*.csv"))
        if not os.path.basename(p).startswith(excluded)
    ]
    return sorted(candidates)[-1] if candidates else None


def find_latency_path(run_dir):
    for name in ("latency_output.log", "latency_output.log.gz"):
        path = os.path.join(run_dir, name)
        if os.path.exists(path):
            return path
    return None


def production_anchor(run_dir):
    """UTC timestamp of the generator's first produced record, or None.

    Shared with plot_suite_common.py / plot_suite_latency.py so that a burst
    lands at the same x in the per-query figure and in the suite figures.
    """
    meta = sorted(glob.glob(os.path.join(run_dir, "run_metadata", "*.json")))
    if not meta:
        return None
    try:
        import json

        with open(meta[-1]) as fh:
            epoch = float(json.load(fh)["production_start_epoch"])
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return pd.to_datetime(epoch, unit="s", utc=True)


def open_maybe_gzip(path):
    if path.endswith(".gz"):
        return gzip.open(path, "rt", errors="replace")
    return open(path, "r", errors="replace")


# --------------------------------------------------------------------- pod role


# Pod name -> role. The name is all `kubectl top` gives us, so the mapping is
# textual, and it has to cope with names that are NOT stable across a run: the
# operator runs the JobManager as a Deployment, so every last-state restart
# (i.e. every autoscaler rescale) yields a fresh replicaset-hash pod name -- an
# archived autoscaler-on Q5 run has four distinct JobManager pod names for what
# is conceptually one JobManager. TaskManagers instead get stable ordinal names
# (luftdaten-job-taskmanager-1-1, -1-2, ...), one per scale-up.
def pod_role(name):
    name = str(name)
    if "taskmanager" in name:
        return "TaskManager"
    if name.startswith("luftdaten-job"):
        return "JobManager"
    if name.startswith("nebula-worker"):
        return "Nebula worker"
    if name.startswith("nebula-cli"):
        return "Nebula coordinator"
    return name


# Panel order, stable whichever roles a given run contains.
ROLE_ORDER = ["JobManager", "TaskManager", "Nebula coordinator", "Nebula worker"]

# Per-pod requests from k8s/FlinkDeployment.yaml (jobManager/taskManager
# .resource). Requests, not limits: no CPU limit is set, so a pod may sit above
# its line legitimately.
ROLE_CPU_REQUEST_M = {"JobManager": 1000.0, "TaskManager": 4000.0}
ROLE_MEM_REQUEST_MI = {"JobManager": 1024.0, "TaskManager": 4096.0}


def _role_rank(role):
    return ROLE_ORDER.index(role) if role in ROLE_ORDER else len(ROLE_ORDER)


def pod_styles(res):
    """Pod -> (colour, marker), stable across both resource panels.

    Ordered by role then name so the JobManager pods stay adjacent in the
    legend and a pod keeps its identity between the CPU and memory panels.
    """
    pods = sorted(set(res["pod"]), key=lambda p: (_role_rank(pod_role(p)), p))
    return {
        pod: (SERIES[i % len(SERIES)], MARKERS[i % len(MARKERS)])
        for i, pod in enumerate(pods)
    }


# ------------------------------------------------------------------- unit parse


def parse_cpu_millicores(value):
    value = str(value).strip()
    if not value or value == "NA":
        return float("nan")
    if value.endswith("m"):
        return float(value[:-1])
    try:
        return float(value) * 1000.0
    except ValueError:
        return float("nan")


def parse_mem_mi(value):
    value = str(value).strip()
    if not value or value == "NA":
        return float("nan")
    for suffix, factor in (("Gi", 1024.0), ("Mi", 1.0), ("Ki", 1 / 1024.0)):
        if value.endswith(suffix):
            try:
                return float(value[: -len(suffix)]) * factor
            except ValueError:
                return float("nan")
    try:
        return float(value) / (1024.0 * 1024.0)
    except ValueError:
        return float("nan")


def truncate(name, width=44):
    name = str(name)
    return name if len(name) <= width else name[: width - 1] + "…"


# ------------------------------------------------------------------ CSV loaders


def read_harness_csv(path):
    """Read a harness-written CSV, surviving rows with the wrong field count.

    The pollers append rows from several shell loops, and a REST call that
    fails mid-run can emit a row with an extra field: the archived
    auto_on_..._16312 Q1 run has one such row in throughput_*.csv (8 fields
    under a 7-field header, all of them NA). pandas raises on it and the entire
    figure is lost for the sake of one unusable row, so bad rows are dropped
    and reported by count rather than swallowed silently.
    """
    df = pd.read_csv(path, dtype=str, on_bad_lines="skip", engine="python")
    expected = sum(1 for _ in open_maybe_gzip(path)) - 1
    if expected > len(df):
        print(f"  warning: {os.path.basename(path)} — skipped "
              f"{expected - len(df)} malformed row(s)", file=sys.stderr)
    return df


def load_input_curve(timeline_path, window_s=10):
    """(rate_df, lag_df) from the timeline CSV's kafka_lag rows.

    Only polls that reported EVERY partition are used: the lag poller shells out
    to a JVM `kafka-consumer-groups.sh` per poll and loses 8-66% of them, and a
    partial poll sums a subset of partitions, which reads as the topic shrinking
    and then jumping.
    """
    if not timeline_path or not os.path.exists(timeline_path):
        return pd.DataFrame(), pd.DataFrame()
    per_ts_end, per_ts_lag = {}, {}
    with open(timeline_path, newline="") as fh:
        for row in csv.DictReader(fh):
            if row.get("event_type") != "kafka_lag":
                continue
            part = row.get("partition")
            if not part or not str(part).isdigit():
                continue
            ts = row.get("timestamp")
            try:
                end = int(row["log_end_offset"])
                lag = int(row["lag"])
            except (KeyError, TypeError, ValueError):
                continue
            per_ts_end.setdefault(ts, {})[part] = end
            per_ts_lag.setdefault(ts, {})[part] = lag
    if not per_ts_end:
        return pd.DataFrame(), pd.DataFrame()

    full = max(len(v) for v in per_ts_end.values())
    rows = [
        (ts, sum(v.values()), sum(per_ts_lag.get(ts, {}).values()))
        for ts, v in per_ts_end.items()
        if len(v) == full
    ]
    df = pd.DataFrame(rows, columns=["timestamp", "end_offset", "lag"])
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, format="ISO8601")
    df = df.sort_values("ts").reset_index(drop=True)
    df["end_offset"] = df["end_offset"].cummax()  # high watermark cannot decrease

    # Smooth onto a 1s grid so the curve does not depend on poll jitter.
    # .mean() before .interpolate(): the samples land on fractional seconds
    # (…:24.687Z), and Resampler.interpolate() upsamples with asfreq, which only
    # reads values sitting exactly on a bin boundary — every bin would be NaN.
    grid = df.set_index("ts")["end_offset"].resample("1s").mean().interpolate("linear")
    rate = grid.diff(window_s) / float(window_s)
    rate_df = rate.dropna().reset_index()
    rate_df.columns = ["ts", "rate"]
    rate_df = rate_df[rate_df["rate"] >= 0]
    return rate_df, df[["ts", "lag"]]


def load_parallelism(path):
    if not path or not os.path.exists(path):
        return pd.DataFrame()
    df = read_harness_csv(path)
    df = df[df["vertex_id"] != "NA"].copy()
    if df.empty:
        return df
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, format="ISO8601")
    df["parallelism"] = pd.to_numeric(df["parallelism"], errors="coerce")
    return df


def load_resources(path, pod_prefixes):
    if not path or not os.path.exists(path):
        return pd.DataFrame()
    df = read_harness_csv(path)
    df = df[df["pod"].astype(str).str.startswith(tuple(pod_prefixes))].copy()
    if df.empty:
        return df
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, format="ISO8601")
    df["cpu_m"] = df["cpu"].map(parse_cpu_millicores)
    df["mem_mi"] = df["memory"].map(parse_mem_mi)
    df["role"] = df["pod"].map(pod_role)
    # Per-pod rows are kept rather than summed: the CPU and memory sections
    # split by pod (or by role), so the identity of each sample matters.
    return df[["ts", "pod", "role", "cpu_m", "mem_mi"]].sort_values("ts")


# A vertex's colour follows its ROLE, not its position in a groupby. vertex_id
# is a hash, so grouping by it orders the vertices differently in every query --
# which made the Source orange in the Q1 figure and blue in the Q2 figure, with
# five of these figures sitting side by side in the same chapter.
VERTEX_ROLES = ["source", "window", "sink"]
ROLE_COLOUR = {"source": SERIES[0], "window": SERIES[1], "sink": SERIES[2]}


def vertex_role(name):
    """Source / window / sink from the vertex's display name.

    Three roles, not two: the windowed queries put a keyed window operator
    between source and sink, and folding it into "sink" would give two vertices
    the same colour.
    """
    name = str(name)
    if name.startswith("Source"):
        return "source"
    if name.startswith("Sink"):
        return "sink"
    return "window"


def role_sorted(df, name_col="vertex_name"):
    """(role, name, group) per vertex, in source -> window -> sink order."""
    out = []
    for _, group in df.groupby("vertex_id", sort=False):
        name = group[name_col].iloc[0]
        out.append((vertex_role(name), name, group))
    return sorted(out, key=lambda t: (VERTEX_ROLES.index(t[0]), str(t[1])))


def load_backpressure(path):
    if not path or not os.path.exists(path):
        return pd.DataFrame()
    df = read_harness_csv(path)
    df = df[df["vertex_id"] != "NA"].copy()
    if df.empty:
        return df
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, format="ISO8601")
    for col in ("busy_ms_per_sec", "backpressured_ms_per_sec", "idle_ms_per_sec"):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    df["busy_pct"] = df.get("busy_ms_per_sec", pd.Series(dtype=float)) / 10.0
    df["backpressure_pct"] = df.get("backpressured_ms_per_sec", pd.Series(dtype=float)) / 10.0
    return df


def load_pending(path):
    """pendingRecords per vertex from throughput_*.csv (newer runs only)."""
    if not path or not os.path.exists(path):
        return pd.DataFrame()
    df = read_harness_csv(path)
    if "pending_records" not in df.columns:
        return pd.DataFrame()
    df = df[(df["vertex_id"] != "NA") & (df["pending_records"] != "NA")].copy()
    if df.empty:
        return df
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, format="ISO8601")
    df["pending"] = pd.to_numeric(df["pending_records"], errors="coerce")
    return df.dropna(subset=["pending"])


def load_restart_events(path):
    if not path or not os.path.exists(path):
        return []
    df = read_harness_csv(path)
    if "detail" not in df.columns:
        return []
    mask = df["detail"].astype(str).str.contains("to RUNNING", na=False)
    return list(pd.to_datetime(df.loc[mask, "timestamp"], utc=True, format="ISO8601"))


def load_latency(path, bucket_seconds):
    """Bucketed p50/p95. Latency is field 0; the receive timestamp is the LAST
    field. The payload in between contains commas by construction, so a fixed
    positive index would parse a payload fragment (which is exactly the bug that
    made analyze_all_results.py report nothing)."""
    recv, lat = [], []
    with open_maybe_gzip(path) as fh:
        for line in fh:
            if "\x00" in line:
                continue
            parts = line.rstrip("\n").split(",")
            if len(parts) < 3:
                continue
            try:
                lat.append(float(parts[0]))
                recv.append(int(parts[-1]))
            except ValueError:
                continue
    if not lat:
        return pd.DataFrame(columns=["ts", "p50", "p95"])
    df = pd.DataFrame({"recv_ms": recv, "lat_ms": lat}).sort_values("recv_ms")
    df["ts"] = pd.to_datetime(df["recv_ms"], unit="ms", utc=True)
    grouped = df.set_index("ts").resample(f"{bucket_seconds}s")["lat_ms"]
    out = grouped.agg(p50=lambda s: s.quantile(0.50), p95=lambda s: s.quantile(0.95))
    # Keep the empty buckets as NaN: they are where the generator was silent, and
    # the plot must show a hole there rather than a line across it.
    return out.reset_index()


# --------------------------------------------------------------------- plotting


def idle_spans(rate_df, design_mean, t0, threshold=0.2):
    """Contiguous stretches where production is below `threshold` x the mean."""
    if rate_df.empty or not design_mean:
        return []
    secs = (rate_df["ts"] - t0).dt.total_seconds().to_numpy()
    idle = (rate_df["rate"] < threshold * design_mean).to_numpy()
    spans, start = [], None
    for i, flag in enumerate(idle):
        if flag and start is None:
            start = secs[i]
        elif not flag and start is not None:
            if secs[i] - start >= 10:
                spans.append((start, secs[i]))
            start = None
    if start is not None and secs[-1] - start >= 10:
        spans.append((start, secs[-1]))
    return spans


def draw_resource_panel(ax, res, styles, value_col, unit, unit_suffix, requests, title,
                        secs):
    """One CPU-or-memory panel with every pod as its own colour+marker line."""
    for pod in sorted(styles, key=lambda p: (_role_rank(pod_role(p)), p)):
        g = res[res["pod"] == pod]
        if g.empty:
            continue
        colour, marker = styles[pod]
        ax.plot(secs(g["ts"]), g[value_col], color=colour, linewidth=1.5,
                marker=marker, markersize=4, markevery=5, markeredgewidth=0,
                label=truncate(pod, 34))

    # One request line per role actually present -- a single line cannot serve
    # a 1-CPU JobManager and a 4-CPU TaskManager on the same axis.
    drawn = []
    for role in sorted(set(res["role"]), key=lambda r: (_role_rank(r), r)):
        request = requests.get(role)
        if not request:
            continue
        ax.axhline(request, color=INK_MUTED, linestyle="--", linewidth=1.1,
                   label=f"{role} request ({request:,.0f}{unit_suffix})")
        drawn.append(request)

    # Anchored at 0 so the comparison is against the request in absolute units,
    # with headroom scaled to the legend so it never covers the top series.
    peak = res[value_col].max()
    top = max([v for v in [peak] + drawn if v and v == v] or [1.0])
    legend_rows = math.ceil((len(styles) + len(drawn)) / 2)
    ax.set_ylim(0, top * (1.12 + 0.11 * legend_rows))

    style_axis(ax, unit, title)
    ax.legend(fontsize=7, loc="upper right", frameon=False, ncol=2, labelcolor=INK_MUTED)


def style_axis(ax, ylabel, title):
    ax.set_ylabel(ylabel, color=INK_MUTED, fontsize=9)
    ax.set_title(title, color=INK, fontsize=10, loc="left", pad=6)
    ax.grid(True, color=GRID, linewidth=0.6, alpha=0.9)
    ax.set_axisbelow(True)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    for spine in ("left", "bottom"):
        ax.spines[spine].set_color(GRID)
    ax.tick_params(colors=INK_MUTED, labelsize=8)


def main():
    ap = argparse.ArgumentParser(
        description="Plot one benchmark run directory as an aligned multi-panel timeline."
    )
    ap.add_argument("run_dir", help="e.g. benchmark_results/<run>/<Q_label>/")
    ap.add_argument("-o", "--output", required=True, help="output image path")
    ap.add_argument("--bucket-seconds", type=int, default=5, help="latency bucket width (default 5)")
    ap.add_argument(
        "--design-mean-rate",
        type=float,
        default=None,
        help="configured mean input rate (data_rate/period, records/s). Read from "
        "run_metadata when present; pass explicitly for older runs.",
    )
    ap.add_argument(
        "--pod-prefix",
        default="luftdaten-job,nebula-worker,nebula-cli",
        help="comma-separated pod-name prefixes summed into the resource panels",
    )
    ap.add_argument(
        "--panels",
        default=",".join(ALL_PANELS),
        help="comma-separated subset of panels to draw, in this order: "
        + ", ".join(ALL_PANELS)
        + ". A panel is still skipped when its data is missing. Drop "
        "parallelism,memory for a suite whose shared conditions are already "
        "plotted once by plot_suite_common.py.",
    )
    ap.add_argument("--title", default=None, help="figure title (default: directory name)")
    args = ap.parse_args()

    run_dir = args.run_dir
    latency_path = find_latency_path(run_dir)
    if not latency_path:
        sys.exit(f"error: no latency_output.log(.gz) found in {run_dir}")

    timeline_path = find_timeline_path(run_dir)
    par = load_parallelism(newest(os.path.join(run_dir, "parallelism_*.csv")))
    res = load_resources(
        newest(os.path.join(run_dir, "resources_*.csv")),
        [p.strip() for p in args.pod_prefix.split(",") if p.strip()],
    )
    bp = load_backpressure(newest(os.path.join(run_dir, "backpressure_*.csv")))
    pending = load_pending(newest(os.path.join(run_dir, "throughput_*.csv")))
    restarts = load_restart_events(timeline_path)
    rate_df, lag_df = load_input_curve(timeline_path)
    lat = load_latency(latency_path, args.bucket_seconds)
    if lat.empty:
        sys.exit(f"error: no parseable latency lines in {latency_path}")

    design_mean = args.design_mean_rate
    meta_files = sorted(glob.glob(os.path.join(run_dir, "run_metadata", "*.json")))
    if design_mean is None and meta_files:
        import json

        try:
            with open(meta_files[-1]) as fh:
                dg = (json.load(fh) or {}).get("datagen", {})
            if dg.get("data_rate_per_period") and dg.get("period_ms"):
                design_mean = dg["data_rate_per_period"] / (dg["period_ms"] / 1000.0)
        except (json.JSONDecodeError, OSError, TypeError, KeyError):
            pass
    if design_mean is None and not rate_df.empty:
        design_mean = float(rate_df["rate"].mean())

    # Time origin: the instant the generator started producing. Everything on
    # the x axis is then "seconds of load", directly comparable with the suite
    # figures. Samples that predate it (the lag poller starts first) get
    # negative seconds, which is correct rather than something to hide.
    t0 = production_anchor(run_dir)
    x_label = "time since generator started producing (s)"
    if t0 is None:
        t0_candidates = [lat["ts"].min()]
        for frame, col in ((par, "ts"), (res, "ts"), (bp, "ts"), (rate_df, "ts"), (pending, "ts")):
            if not frame.empty:
                t0_candidates.append(frame[col].min())
        t0 = min(t0_candidates)
        x_label = "time since start of run (s)"
        print("note: no production_start_epoch in run_metadata; "
              "x axis falls back to the earliest sample of any series")

    def secs(series):
        return (series - t0).dt.total_seconds()

    restart_secs = [(r - t0).total_seconds() for r in restarts]
    bands = idle_spans(rate_df, design_mean, t0)

    # A span that runs to the end of the rate curve is the post-run DRAIN, not a
    # gap in the generated pattern. The distinction matters: under
    # DATAGEN_SPREAD_BASELINE=1 the generator produces continuously for the whole
    # run, so a band labelled "generator idle" would assert the opposite of what
    # the run actually did.
    last_sec = (rate_df["ts"].max() - t0).total_seconds() if not rate_df.empty else None
    band_labels = [
        "generator finished — drain"
        if last_sec is not None and b >= last_sec - 1
        else "generator idle"
        for _, b in bands
    ]

    have = {
        "input": not rate_df.empty,
        "backlog": not (pending.empty and lag_df.empty),
        "parallelism": not par.empty,
        "backpressure": not bp.empty,
        "cpu": not res.empty,
        "memory": not res.empty,
        "latency": True,
    }
    wanted = [p.strip() for p in args.panels.split(",") if p.strip()]
    unknown = [p for p in wanted if p not in have]
    if unknown:
        sys.exit(f"error: unknown panel(s) {', '.join(unknown)}; choose from {', '.join(ALL_PANELS)}")
    styles = pod_styles(res)
    active = [name for name in ALL_PANELS if name in wanted and have[name]]
    if not active:
        sys.exit("error: none of the requested panels has any data")
    dropped = [name for name in ALL_PANELS if name in wanted and not have[name]]
    if dropped:
        print(f"note: no data for {', '.join(dropped)}; panel(s) skipped")
    fig, axes = plt.subplots(
        len(active), 1, figsize=(13, 2.5 * len(active)), sharex=True, facecolor="white"
    )
    if len(active) == 1:
        axes = [axes]
    ax_by = dict(zip(active, axes))

    def decorate(ax, first=False):
        seen = set()
        for i, (a, b) in enumerate(bands):
            label = band_labels[i]
            show = first and label not in seen
            seen.add(label)
            ax.axvspan(a, b, color=IDLE_BAND, zorder=0, label=label if show else None)
        for i, x in enumerate(restart_secs):
            ax.axvline(
                x, color=INK_MUTED, linestyle=":", linewidth=1.1, alpha=0.8, zorder=1,
                label="job reached RUNNING (start / rescale)" if (first and i == 0) else None,
            )

    # 1 — input rate
    if "input" in ax_by:
        ax = ax_by["input"]
        decorate(ax, first=True)
        ax.plot(secs(rate_df["ts"]), rate_df["rate"], color=SERIES[0], linewidth=1.8,
                label="produced into Kafka (10s mean)")
        if design_mean:
            ax.axhline(design_mean, color=INK_MUTED, linestyle="--", linewidth=1.1,
                       label=f"configured mean {design_mean:,.0f} rec/s")
        style_axis(ax, "records / s", "Input rate — what load the system actually received")
        ax.legend(fontsize=8, loc="upper right", frameon=False, labelcolor=INK_MUTED)

    # 2 — backlog
    if "backlog" in ax_by:
        ax = ax_by["backlog"]
        decorate(ax)
        if not pending.empty:
            for role, vertex, group in role_sorted(pending):
                ax.plot(secs(group["ts"]), group["pending"], color=ROLE_COLOUR[role],
                        linewidth=1.8, label=f"pendingRecords — {truncate(vertex, 30)}")
            title = "Backlog — source pendingRecords (true backlog)"
        else:
            ax.plot(secs(lag_df["ts"]), lag_df["lag"], color=SERIES[0], linewidth=1.8,
                    label="consumer-group lag (committed)")
            title = ("Backlog — broker-reported consumer lag. NOTE: a sawtooth, not a true "
                     "backlog: Flink commits only at each 30s checkpoint")
        style_axis(ax, "records", title)
        ax.legend(fontsize=8, loc="upper right", frameon=False, labelcolor=INK_MUTED)

    # 3 — parallelism
    if "parallelism" in ax_by:
        ax = ax_by["parallelism"]
        decorate(ax)
        for role, vertex, group in role_sorted(par):
            ax.step(secs(group["ts"]), group["parallelism"], where="post",
                    color=ROLE_COLOUR[role], linewidth=1.8, label=truncate(vertex))
        style_axis(ax, "parallelism", "Applied parallelism per vertex")
        ax.legend(fontsize=8, loc="upper right", frameon=False, labelcolor=INK_MUTED)

    # 4 — busy / backpressure
    if "backpressure" in ax_by:
        ax = ax_by["backpressure"]
        decorate(ax)
        vertices = role_sorted(bp)
        for role, vertex, group in vertices:
            colour = ROLE_COLOUR[role]
            name = truncate(vertex, 34)
            ax.plot(secs(group["ts"]), group["busy_pct"], color=colour, linewidth=1.4,
                    linestyle="--", alpha=0.85, label=f"busy — {name}")
            ax.plot(secs(group["ts"]), group["backpressure_pct"], color=colour, linewidth=1.8,
                    label=f"backpressured — {name}")
        # The axis is a percentage, so it stops at 100; the extra headroom above
        # it is blank space for the legend, which otherwise lands on the curves
        # (six entries for a three-vertex query).
        legend_rows = math.ceil(2 * len(vertices) / 2)
        ax.set_ylim(-4, 100 + 17 * legend_rows)
        ax.set_yticks([0, 20, 40, 60, 80, 100])
        style_axis(ax, "% of wall time", "Busy (dashed) and backpressured (solid) time per vertex")
        ax.legend(fontsize=7, loc="upper right", frameon=False, ncol=2, labelcolor=INK_MUTED)

    # 5 and 6 — CPU then memory, one panel per pod (or per role). Memory keeps
    #     its own panels rather than a second y-axis on the CPU ones: a
    #     dual-scale chart is the most consistently misread form there is.
    for section, value_col, unit, unit_suffix, requests, title in (
        ("cpu", "cpu_m", "millicores", "m", ROLE_CPU_REQUEST_M,
         "CPU per pod — metrics-server refreshes ~every 50s, so this is a ~50s average"),
        ("memory", "mem_mi", "Mi", " Mi", ROLE_MEM_REQUEST_MI, "Memory per pod"),
    ):
        ax = ax_by.get(section)
        if ax is None:
            continue
        decorate(ax)
        draw_resource_panel(ax, res, styles, value_col, unit, unit_suffix, requests,
                            title, secs)

    # 7 — latency
    ax = ax_by.get("latency")
    if ax is not None:
        decorate(ax)
        x = secs(lat["ts"])
        ax.plot(x, lat["p50"], color=SERIES[0], linewidth=1.8,
                label=f"p50 ({args.bucket_seconds}s buckets)")
        ax.plot(x, lat["p95"], color=SERIES[1], linewidth=1.6, linestyle="--",
                label=f"p95 ({args.bucket_seconds}s buckets)")
        ax.set_yscale("log")
        style_axis(ax, "latency (ms, log scale)",
                   "End-to-end latency — gaps are real: no records arrived there")
        ax.legend(fontsize=8, loc="upper right", frameon=False, labelcolor=INK_MUTED)

    axes[-1].set_xlabel(x_label, color=INK_MUTED, fontsize=9)
    title = args.title or os.path.basename(run_dir.rstrip("/"))
    fig.suptitle(title, color=INK, fontsize=12, x=0.01, ha="left", y=0.997)
    fig.tight_layout(rect=(0, 0, 1, 0.985))
    fig.savefig(args.output, dpi=150, facecolor="white")
    print(f"Saved to {args.output}")
    if bands:
        for (a, b), label in zip(bands, band_labels):
            print(f"  shaded {a:.0f}-{b:.0f}s ({b - a:.0f}s, no input): {label}")


if __name__ == "__main__":
    main()
