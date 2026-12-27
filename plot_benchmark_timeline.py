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
                       pendingRecords is hidden wherever it did not cover every
                       source subtask (autoscaler runs recorded before the
                       2026-10-12 poller fix summed only subtasks 0-1 after a
                       scale-up), and the broker lag is drawn dashed instead,
                       as it is during restarts.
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
    timeline CSV, placed at each event's own timestamp (not the poll time)
    and limited to this run's window.
  * Every series breaks across gaps in its own sampling (fs.break_gaps: an
    interval > 3x the series' median), instead of drawing a straight segment
    across them. While an autoscaler restart has no JobManager up, the REST
    API returns nothing, and a line from the last sample before to the first
    after would read as a measured ramp. The restart itself is shaded
    ("Suspended" -> "to RUNNING"), and inside it the backlog panel shows the
    broker-side lag (dashed) where the committed offset provably stood still.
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
import re
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import thesis_figstyle as fs  # noqa: E402

# Palette and ink come from the shared thesis style, so a Flink figure and a
# NebulaStream figure use the same colour for the same thing.
SERIES = fs.SERIES
INK = fs.INK
INK_MUTED = fs.INK_MUTED
GRID = fs.GRID
IDLE_BAND = fs.IDLE_BAND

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


def pod_order(res):
    """Pods by role, then by first appearance in the run."""
    if res.empty:
        return []
    first = res.groupby("pod")["ts"].min()
    return sorted(first.index, key=lambda p: (_role_rank(pod_role(p)), first[p], p))


def pod_styles(res):
    """Pod -> (colour, marker), stable across both resource panels.

    Ordered by role then first appearance so the JobManager pods stay adjacent
    in the legend and a pod keeps its identity between the CPU and memory panels.
    """
    return {
        pod: (SERIES[i % len(SERIES)], MARKERS[i % len(MARKERS)])
        for i, pod in enumerate(pod_order(res))
    }


def pod_labels(res):
    """Pod -> "JM #1", "TM #2", ...: ordinal per role, in order of first appearance.

    The pod name (luftdaten-job-6bb45ff546-6qlck) is a replicaset hash that
    tells a reader nothing; what matters is that a rescale produced a NEW
    JobManager pod, and an ordinal says exactly that.
    """
    counters, out = {}, {}
    for pod in pod_order(res):
        abbrev = ROLE_ABBREV.get(pod_role(pod))
        if abbrev:
            counters[abbrev] = counters.get(abbrev, 0) + 1
            out[pod] = f"{abbrev} #{counters[abbrev]}"
        else:
            out[pod] = truncate(pod, 24)
    return out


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


ROLE_ABBREV = {"JobManager": "JM", "TaskManager": "TM"}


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
ROLE_DASHES = {"source": (), "window": (5, 2), "sink": (1.5, 1.5)}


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


def _legacy_pending_subtasks(run_dir):
    """{vertex_id: set of subtask indices} whose pendingRecords the poller summed.

    For runs recorded before the poller wrote a pending_subtasks column: the
    poller cached the metric ids it had found (.pending_metric_ids.json, keyed
    by vertex id or job/vertex id) and, until 2026-10-12, never looked again --
    so this set is exactly what every later sample summed. None when the run
    has no cache file (coverage then cannot be judged).
    """
    path = os.path.join(run_dir, ".pending_metric_ids.json")
    if not os.path.exists(path):
        return None
    import json

    try:
        with open(path) as fh:
            cache = json.load(fh) or {}
    except (OSError, ValueError):
        return None
    out = {}
    for key, entry in cache.items():
        vid = key.rsplit("/", 1)[-1]
        for mid in (entry or {}).get("ids") or []:
            head = str(mid).split(".", 1)[0]
            if head.isdigit():
                out.setdefault(vid, set()).add(int(head))
    return out


def pending_incomplete(run_dir, par):
    """Source polls whose pendingRecords did NOT cover every subtask.

    Returns (DataFrame[ts, coverage] of incomplete polls, list of spans
    (start_ts, end_ts)). A span runs from the first incomplete poll to the
    next complete one (or to the last poll), so a line drawn over it meets the
    pendingRecords line where that resumes.

    New runs say so per row (pending_subtasks = "found/parallelism"; the value
    is NA when incomplete). Older runs summed a fixed set of subtasks found at
    job start (see _legacy_pending_subtasks), so a sample is incomplete
    whenever the source ran with a subtask outside that set: after every
    autoscaler scale-up of the source, it read ~2/N of the real backlog.
    """
    empty = pd.DataFrame(columns=["ts", "coverage"]), []
    path = newest(os.path.join(run_dir, "throughput_*.csv"))
    if not path:
        return empty
    df = read_harness_csv(path)
    if "pending_records" not in df.columns:
        return empty
    df = df[(df["vertex_id"] != "NA") & df["vertex_name"].astype(str).str.startswith("Source")].copy()
    if df.empty:
        return empty
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, format="ISO8601")
    if "pending_subtasks" in df.columns:
        cov = df["pending_subtasks"].astype(str)
        parts = cov.str.extract(r"^(\d+)/(\d+)$").astype(float)
        df["coverage"] = cov
        df["bad"] = parts[0] < parts[1]
    else:
        covered = _legacy_pending_subtasks(run_dir)
        if covered is None or par.empty:
            return empty
        p = par[["timestamp", "vertex_id", "parallelism"]]
        df = df.merge(p, on=["timestamp", "vertex_id"], how="left")
        df = df[df["pending_records"] != "NA"]

        def judge(row):
            n = row["parallelism"]
            if n != n:
                return None
            n = int(n)
            have = covered.get(row["vertex_id"], set())
            return f"{len(have & set(range(n)))}/{n}"

        df["coverage"] = df.apply(judge, axis=1)
        parts = df["coverage"].astype(str).str.extract(r"^(\d+)/(\d+)$").astype(float)
        df["bad"] = parts[0] < parts[1]
    polls = df.groupby("ts").agg(bad=("bad", "any"), coverage=("coverage", "first"))
    polls = polls.sort_index()
    spans, start = [], None
    for ts, row in polls.iterrows():
        if row["bad"] and start is None:
            start = ts
        elif not row["bad"] and start is not None:
            spans.append((start, ts))
            start = None
    if start is not None:
        spans.append((start, polls.index[-1]))
    bad = polls[polls["bad"]].reset_index()[["ts", "coverage"]]
    return bad, spans


def in_spans(ts, spans):
    """Boolean Series: is each timestamp inside any (start, end) span."""
    mask = pd.Series(False, index=ts.index)
    for a, b in spans:
        mask |= (ts >= a) & (ts <= b)
    return mask


# Operator event lines in the timeline CSV look like
#   "2026-08-27T23:52:39Z   Suspended                      Suspending existing deployment."
# The leading timestamp is when the event HAPPENED. The row's own timestamp is
# only when the poller logged it, and the poller re-dumps old events whenever
# kubectl reports them again: the autoscaler-on Q5 run logs, at 23:59:09, a
# "CREATED to RUNNING" that happened at 22:59:07 -- during the previous suite's
# Q5. Keying on the row timestamp drew that as a rescale at t=565s.
EVENT_RE = re.compile(r"^(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)\s+(\S+)\s+(.*)$", re.S)
SCALING_RE = re.compile(r"Vertex ID ([0-9a-f]+) \| Parallelism (\d+) -> (\d+)")


def run_window(run_dir):
    """(start, end) of this run as UTC timestamps from run_metadata, or (None, None)."""
    meta = sorted(glob.glob(os.path.join(run_dir, "run_metadata", "*.json")))
    if not meta:
        return None, None
    try:
        import json

        with open(meta[-1]) as fh:
            m = json.load(fh) or {}
        return (pd.to_datetime(float(m["start_epoch"]), unit="s", utc=True),
                pd.to_datetime(float(m["end_epoch"]), unit="s", utc=True))
    except (OSError, ValueError, KeyError, TypeError):
        return None, None


def load_job_events(path, start=None, end=None):
    """Operator events of THIS run: DataFrame[ts, reason, message], deduplicated.

    Events are placed at their own timestamp and kept only inside [start, end]
    when the run window is known.
    """
    cols = ["ts", "reason", "message"]
    if not path or not os.path.exists(path):
        return pd.DataFrame(columns=cols)
    df = read_harness_csv(path)
    if "detail" not in df.columns:
        return pd.DataFrame(columns=cols)
    rows = []
    for detail in df.loc[df["event_type"] == "flink_event", "detail"].astype(str):
        m = EVENT_RE.match(detail.strip())
        if m:
            rows.append((m.group(1), m.group(2), m.group(3).strip()))
    ev = pd.DataFrame(rows, columns=cols).drop_duplicates()
    if ev.empty:
        return ev
    ev["ts"] = pd.to_datetime(ev["ts"], utc=True, format="ISO8601")
    if start is not None:
        ev = ev[ev["ts"] >= start]
    if end is not None:
        ev = ev[ev["ts"] <= end]
    return ev.sort_values("ts", kind="stable").reset_index(drop=True)


def running_events(events):
    """Times the job reached RUNNING (first start and after every restart)."""
    if events.empty:
        return []
    mask = events["message"].str.contains("to RUNNING", na=False)
    return list(events.loc[mask, "ts"])


def restart_intervals(events, run_end=None):
    """Restarts as [{start, end, open, changes}], from the operator's job-state events.

    The job leaves RUNNING when the operator logs "Suspended" (it cancels the
    job to apply new parallelism; the operator emits no separate
    RUNNING->CANCELLING event) and is back when the next "... to RUNNING"
    arrives. A restart still open when the run ends gets end=run_end and
    open=True. `changes` are the (vertex_id, from, to) of the ScalingReport
    that triggered the restart.
    """
    out, cur = [], None
    for ts, reason, msg in events[["ts", "reason", "message"]].itertuples(index=False):
        if reason == "Suspended" and cur is None:
            cur = {"start": ts, "end": None, "open": False, "changes": []}
        elif "to RUNNING" in msg and cur is not None:
            cur["end"] = ts
            out.append(cur)
            cur = None
    if cur is not None:
        cur["end"], cur["open"] = run_end, True
        out.append(cur)
    # The ScalingReport and the Suspended event carry the same second, so file
    # order between them is arbitrary: match the latest report at or shortly
    # before each start that came after the previous restart ended.
    reports = events[events["reason"] == "ScalingReport"]
    prev_end = None
    for iv in out:
        cand = reports[(reports["ts"] <= iv["start"] + pd.Timedelta(seconds=5))]
        if prev_end is not None:
            cand = cand[cand["ts"] > prev_end]
        if not cand.empty:
            iv["changes"] = [(v, int(a), int(b))
                             for v, a, b in SCALING_RE.findall(cand["message"].iloc[-1])]
        prev_end = iv["end"]
    return out


def rest_running_view(par, start):
    """(last poll RUNNING before `start`, first poll RUNNING again after it), from
    the REST poller's per-vertex job status. Either may be None.

    An independent view of the same restart: the REST API answers with NA while
    no JobManager is up, then CREATED, then RUNNING. The operator logs its
    "to RUNNING" event a few seconds after the REST API already shows RUNNING
    (it observes the job on its own reconcile loop), and when a restart is
    still in progress as the harness stops polling events, the REST status is
    the only record of when the job came back.
    """
    if par.empty or "status" not in par.columns:
        return None, None
    by_ts = par.groupby("ts")["status"].agg(lambda s: set(s) == {"RUNNING"})
    before = by_ts[(by_ts.index <= start) & by_ts]
    # The job may still answer RUNNING for a moment after the Suspended event;
    # "back" means RUNNING after at least one poll that was not.
    after = by_ts[by_ts.index > start]
    down = after[~after]
    back = None
    if not down.empty:
        up = after[(after.index > down.index[0]) & after]
        back = up.index[0] if not up.empty else None
    # Polls that returned nothing at all (no JobManager) never reach `par`;
    # a jump in poll times counts as "not RUNNING" too.
    if back is None and len(after) > 1:
        gaps = after.index.to_series().diff() > pd.Timedelta(seconds=15)
        if gaps.any():
            first_after_gap = gaps[gaps].index[0]
            up = after[(after.index >= first_after_gap) & after]
            back = up.index[0] if not up.empty else None
    return (before.index[-1] if not before.empty else None), back


def kafka_totals(timeline_path):
    """Broker-side totals per lag poll: DataFrame[ts, end, committed, lag].

    Summed over partitions, from polls that reported every partition only (a
    partial poll sums a subset and reads as the topic shrinking).
    """
    cols = ["ts", "end", "committed", "lag"]
    if not timeline_path or not os.path.exists(timeline_path):
        return pd.DataFrame(columns=cols)
    per_ts = {}
    with open(timeline_path, newline="") as fh:
        for row in csv.DictReader(fh):
            if row.get("event_type") != "kafka_lag" or not str(row.get("partition", "")).isdigit():
                continue
            try:
                vals = (int(row["log_end_offset"]), int(row["current_offset"]), int(row["lag"]))
            except (KeyError, TypeError, ValueError):
                continue
            per_ts.setdefault(row["timestamp"], {})[row["partition"]] = vals
    if not per_ts:
        return pd.DataFrame(columns=cols)
    full = max(len(v) for v in per_ts.values())
    df = pd.DataFrame(
        [(ts, *(sum(x[i] for x in v.values()) for i in range(3)))
         for ts, v in per_ts.items() if len(v) == full],
        columns=["timestamp", "end", "committed", "lag"])
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, format="ISO8601")
    return df.sort_values("ts")[cols].reset_index(drop=True)


# How far past the end of a restart the broker lag is still drawn, so that it
# overlaps the first pendingRecords samples of the recovered job.
OVERLAP_S = 30


def broker_lag_during(timeline_path, intervals, overlap_s=OVERLAP_S, skip_spans=()):
    """Broker-side lag inside each restart interval, where it is meaningful.

    Returns [(interval, inside, after)]: the lag polls inside the interval, and
    those in the `overlap_s` seconds after it -- drawn as an overlap check
    against the recovered job's pendingRecords. Only intervals in which the
    consumer group's committed offset (summed over partitions) stayed constant
    are returned. That is what makes the value read as "records the job will
    have to process after recovery": the KafkaSource commits only when a
    checkpoint completes, and a last-state restart resumes from the latest
    completed checkpoint. If the committed offset moved inside an interval, the
    premise does not hold there and the interval is skipped with a note.

    After the restart the line is the broker's view only: it drops when the
    recovered job's first checkpoint commits, not as records are read, so it
    stays high while pendingRecords (read position) already falls.
    """
    df = kafka_totals(timeline_path)
    if df.empty or not intervals:
        return []
    out = []
    for iv in intervals:
        if iv["end"] is None:
            continue
        inside = df[(df["ts"] >= iv["start"]) & (df["ts"] <= iv["end"])]
        if inside.empty:
            continue
        if inside["committed"].nunique() != 1:
            print(f"  note: committed offset moved during the restart at "
                  f"{iv['start']:%H:%M:%S}; broker lag not drawn there")
            continue
        after = df[(df["ts"] > iv["end"])
                   & (df["ts"] <= iv["end"] + pd.Timedelta(seconds=overlap_s))]
        # Where pendingRecords is incomplete after the restart there is nothing
        # to check against; the broker lag is drawn there anyway (below).
        after = after[~in_spans(after["ts"], skip_spans)]
        out.append((iv, inside[["ts", "lag"]], after[["ts", "lag"]]))
    return out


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


def draw_resource_panel(ax, res, styles, labels, value_col, unit, unit_suffix, requests,
                        title, secs, pod_legend=True):
    """One CPU-or-memory panel with every pod as its own colour+marker line."""
    for pod in styles:
        g = res[res["pod"] == pod].dropna(subset=[value_col])
        if g.empty:
            continue
        colour, marker = styles[pod]
        x, y = fs.break_gaps(secs(g["ts"]), g[value_col])
        ax.plot(x, y, color=colour, linewidth=fs.LW_DATA,
                marker=marker, markersize=3, markevery=5, markeredgewidth=0,
                label=labels[pod] if pod_legend else None)

    # One request line per role actually present -- a single line cannot serve
    # a 1-CPU JobManager and a 4-CPU TaskManager on the same axis.
    drawn = []
    for role in sorted(set(res["role"]), key=lambda r: (_role_rank(r), r)):
        request = requests.get(role)
        if not request:
            continue
        ax.axhline(request, color=fs.C_REFERENCE, linestyle="--", linewidth=fs.LW_REFERENCE,
                   label=f"{ROLE_ABBREV.get(role, role)} request {request:,.0f}{unit_suffix}")
        drawn.append(request)

    # Anchored at 0 so the comparison is against the request in absolute units,
    # with headroom scaled to the legend so it never covers the top series.
    peak = res[value_col].max()
    top = max([v for v in [peak] + drawn if v and v == v] or [1.0])
    ax.set_ylim(0, top * 1.05)

    style_axis(ax, unit, title)
    fs.legend_top(ax, ncol=5)


def style_axis(ax, ylabel, title):
    fs.style_axis(ax, ylabel, title)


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
    ap.add_argument("--title", default=None,
                    help="figure title (default: none -- thesis figures carry their "
                    "title in the LaTeX caption)")
    args = ap.parse_args()
    fs.apply()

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
    win_start, win_end = run_window(run_dir)
    events = load_job_events(timeline_path, win_start, win_end)
    restarts = running_events(events)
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
    x_label = fs.X_LABEL
    if t0 is None:
        t0_candidates = [lat["ts"].min()]
        for frame, col in ((par, "ts"), (res, "ts"), (bp, "ts"), (rate_df, "ts"), (pending, "ts")):
            if not frame.empty:
                t0_candidates.append(frame[col].min())
        t0 = min(t0_candidates)
        x_label = fs.X_LABEL_FALLBACK
        print("note: no production_start_epoch in run_metadata; "
              "x axis falls back to the earliest sample of any series")

    def secs(series):
        return (series - t0).dt.total_seconds()

    restart_secs = [(r - t0).total_seconds() for r in restarts]
    # A restart still open at the end of the run is shaded to the last sample
    # of anything, not to the metadata end (which includes harness teardown).
    data_end = max(f["ts"].max() for f in (par, res, bp, pending, lat, rate_df)
                   if not f.empty)
    intervals = restart_intervals(events, run_end=data_end)
    # No operator "to RUNNING" before the run ended: close the band where the
    # REST API first reported the job RUNNING again, if it did.
    for iv in intervals:
        if iv["open"]:
            _, back = rest_running_view(par, iv["start"])
            if back is not None:
                iv["end"], iv["open"], iv["end_source"] = back, False, "REST status"
    restart_bands = [((iv["start"] - t0).total_seconds(), (iv["end"] - t0).total_seconds())
                     for iv in intervals]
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

    # pendingRecords that summed only some source subtasks (after an autoscaler
    # scale-up, in runs recorded before the poller fix) is not drawn; the
    # broker-side lag stands in for it there.
    bad_polls, bad_spans = pending_incomplete(run_dir, par)
    if not pending.empty and not bad_polls.empty:
        src = pending["vertex_name"].astype(str).str.startswith("Source")
        pending = pending[~(src & pending["ts"].isin(set(bad_polls["ts"])))]
    broker_lag = (broker_lag_during(timeline_path, intervals, skip_spans=bad_spans)
                  if not pending.empty or bad_spans else [])
    kt = kafka_totals(timeline_path) if bad_spans else pd.DataFrame()
    scaleup_lag = pd.DataFrame()
    if bad_spans and not kt.empty:
        restart_mask = in_spans(kt["ts"], [(iv["start"], iv["end"]) for iv in intervals])
        keep = in_spans(kt["ts"], bad_spans) & ~restart_mask
        # One poll either side, so the line meets the restart segment and the
        # resumed pendingRecords instead of starting in mid-air.
        keep = keep | keep.shift(1, fill_value=False) | keep.shift(-1, fill_value=False)
        scaleup_lag = kt[keep]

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
    labels = pod_labels(res)
    active = [name for name in ALL_PANELS if name in wanted and have[name]]
    if not active:
        sys.exit("error: none of the requested panels has any data")
    dropped = [name for name in ALL_PANELS if name in wanted and not have[name]]
    if dropped:
        print(f"note: no data for {', '.join(dropped)}; panel(s) skipped")
    fig, axes = fs.timeline_figure(len(active), latency_last=active[-1] == "latency")
    ax_by = dict(zip(active, axes))

    def decorate(ax, first=False):
        seen = set()
        for i, (a, b) in enumerate(bands):
            label = band_labels[i]
            show = first and label not in seen
            seen.add(label)
            ax.axvspan(a, b, color=IDLE_BAND, zorder=0, label=label if show else None)
        for i, (a, b) in enumerate(restart_bands):
            ax.axvspan(a, b, color=fs.RESTART_BAND, zorder=0, linewidth=0,
                       label=fs.RESTART_LABEL if (first and i == 0) else None)
        for i, x in enumerate(restart_secs):
            ax.axvline(
                x, color=INK_MUTED, linestyle=":", linewidth=fs.LW_REFERENCE, alpha=0.8, zorder=1,
                label="job RUNNING (start/rescale)" if (first and i == 0) else None,
            )

    # 1 — input rate
    if "input" in ax_by:
        ax = ax_by["input"]
        decorate(ax, first=True)
        x, y = fs.break_gaps(secs(rate_df["ts"]), rate_df["rate"])
        ax.plot(x, y, color=fs.C_OFFERED, linewidth=fs.LW_DATA,
                label="produced into Kafka (10s mean)")
        if design_mean:
            ax.axhline(design_mean, color=fs.C_REFERENCE, linestyle="--",
                       linewidth=fs.LW_REFERENCE,
                       label=f"configured mean {design_mean:,.0f} rec/s")
        style_axis(ax, fs.Y_RATE, fs.OFFERED_TITLE)
        ax.set_ylim(bottom=0)
        fs.compact_numbers(ax)
        fs.legend_top(ax, ncol=2)

    # 2 — backlog
    if "backlog" in ax_by:
        ax = ax_by["backlog"]
        decorate(ax)
        if not pending.empty:
            for role, vertex, group in role_sorted(pending):
                x, y = fs.break_gaps(secs(group["ts"]), group["pending"])
                ax.plot(x, y, color=ROLE_COLOUR[role],
                        linewidth=fs.LW_DATA, label=f"pendingRecords — {role}")
            # While the job restarts there is no pendingRecords; the broker
            # still answers, and its lag is what the job resumes into.
            if not scaleup_lag.empty:
                x, y = fs.break_gaps(secs(scaleup_lag["ts"]), scaleup_lag["lag"])
                ax.plot(x, y, color=fs.C_BACKLOG, linestyle=(0, (5, 2)),
                        linewidth=fs.LW_SECONDARY,
                        label="broker lag (pendingRecords incomplete after scale-up)")
            for i, (iv, inside, after) in enumerate(broker_lag):
                ax.plot(secs(inside["ts"]), inside["lag"], color=fs.C_BACKLOG, linestyle="--",
                        linewidth=fs.LW_DATA, marker="o", markersize=2.5, markeredgewidth=0,
                        label="broker lag (during restart)" if i == 0 else None)
                # Continued OVERLAP_S past the restart, with hollow markers, so
                # it can be read against the recovered job's pendingRecords.
                if not after.empty:
                    both = pd.concat([inside.tail(1), after])
                    ax.plot(secs(both["ts"]), both["lag"], color=fs.C_BACKLOG,
                            linestyle="--", linewidth=fs.LW_SECONDARY, marker="o",
                            markersize=3, markerfacecolor="white", markeredgewidth=0.8,
                            markevery=list(range(1, len(both))),
                            label=(f"broker lag (overlap check, {OVERLAP_S}s after restart)"
                                   if i == 0 else None))
            title = ("Backlog — source pendingRecords (solid), broker lag (dashed)"
                     if (broker_lag or not scaleup_lag.empty)
                     else "Backlog — source pendingRecords (true backlog)")
        else:
            x, y = fs.break_gaps(secs(lag_df["ts"]), lag_df["lag"])
            ax.plot(x, y, color=fs.C_BACKLOG, linewidth=fs.LW_DATA,
                    label="consumer-group lag (committed)")
            title = ("Backlog — broker-reported consumer lag (a sawtooth: Flink "
                     "commits only at each 30s checkpoint)")
        ax.set_ylim(bottom=0)
        fs.compact_numbers(ax)
        style_axis(ax, fs.Y_RECORDS, title)
        fs.legend_top(ax, ncol=2)

    # 3 — parallelism
    if "parallelism" in ax_by:
        ax = ax_by["parallelism"]
        decorate(ax)
        for role, vertex, group in role_sorted(par):
            x, y = fs.break_gaps(secs(group["ts"]), group["parallelism"])
            # Dashed per role, as in plot_suite_common.py: after a rescale two
            # vertices often share a parallelism and would draw one line.
            ax.step(x, y, where="post", color=ROLE_COLOUR[role], linewidth=fs.LW_DATA,
                    dashes=ROLE_DASHES[role], label=role)
        ax.set_ylim(0, ax.get_ylim()[1])
        ax.yaxis.set_major_locator(matplotlib.ticker.MaxNLocator(nbins=3, integer=True))
        style_axis(ax, "parallelism", "Applied parallelism per vertex")
        fs.legend_top(ax, ncol=3)

    # 4 — busy / backpressure
    if "backpressure" in ax_by:
        ax = ax_by["backpressure"]
        decorate(ax)
        vertices = role_sorted(bp)
        for role, vertex, group in vertices:
            colour = ROLE_COLOUR[role]
            name = role
            x, busy = fs.break_gaps(secs(group["ts"]), group["busy_pct"])
            _, bpr = fs.break_gaps(secs(group["ts"]), group["backpressure_pct"])
            ax.plot(x, busy, color=colour,
                    linewidth=fs.LW_SECONDARY, linestyle="--", alpha=0.85,
                    label=f"busy — {name}")
            ax.plot(x, bpr, color=colour,
                    linewidth=fs.LW_DATA, label=f"backpressured — {name}")
        # A percentage: the axis stops at 100, with a hair of margin so a
        # curve sitting at 0 or 100 is not drawn on top of the frame.
        ax.set_ylim(-4, 104)
        ax.set_yticks([0, 50, 100])
        style_axis(ax, fs.Y_PCT, "Busy (dashed) and backpressured (solid) time per vertex")
        # The title states the dash convention, so the key needs only the
        # vertex colours: one row instead of six entries.
        handles = [plt.Line2D([], [], color=ROLE_COLOUR[r], linewidth=fs.LW_DATA)
                   for r, _, _ in vertices]
        fs.legend_top(ax, ncol=3, handles=handles, labels=[r for r, _, _ in vertices])

    # 5 and 6 — CPU then memory, one panel per pod (or per role). Memory keeps
    #     its own panels rather than a second y-axis on the CPU ones: a
    #     dual-scale chart is the most consistently misread form there is.
    for section, value_col, unit, unit_suffix, requests, title in (
        ("cpu", "cpu_m", fs.Y_CPU, "m", ROLE_CPU_REQUEST_M,
         "CPU per pod (metrics-server ~50s average)"),
        ("memory", "mem_mi", fs.Y_MEM, " Mi", ROLE_MEM_REQUEST_MI, "Memory per pod"),
    ):
        ax = ax_by.get(section)
        if ax is None:
            continue
        decorate(ax)
        # Both panels draw the same pods in the same colour+marker; the pod key
        # is given once, in the CPU panel (or in memory when CPU is not drawn).
        pod_legend = section == "cpu" or "cpu" not in ax_by
        draw_resource_panel(ax, res, styles, labels, value_col, unit, unit_suffix, requests,
                            title, secs, pod_legend=pod_legend)

    # 7 — latency
    ax = ax_by.get("latency")
    if ax is not None:
        decorate(ax)
        x = secs(lat["ts"])
        ax.plot(x, lat["p50"], color=fs.C_P50, linewidth=fs.LW_DATA,
                label=f"p50 ({args.bucket_seconds}s buckets)")
        ax.plot(x, lat["p95"], color=fs.C_P95, linewidth=fs.LW_DATA, linestyle="--",
                label=f"p95 ({args.bucket_seconds}s buckets)")
        ax.set_yscale("log")
        style_axis(ax, fs.Y_LATENCY,
                   "End-to-end latency (gaps: no records arrived)")
        fs.legend_top(ax, ncol=2)

    axes[-1].set_xlabel(x_label, color=INK_MUTED, fontsize=fs.BASE_PT)
    if args.title:
        fig.suptitle(args.title, color=INK, fontsize=fs.BASE_PT, x=0.01, ha="left", y=0.997)
        fig.tight_layout(rect=(0, 0, 1, 0.985))
    else:
        fig.tight_layout(h_pad=0.6)
    fs.save(fig, args.output)
    print(f"Saved to {args.output}")
    if bands:
        for (a, b), label in zip(bands, band_labels):
            print(f"  shaded {a:.0f}-{b:.0f}s ({b - a:.0f}s, no input): {label}")
    for iv, (a, b) in zip(intervals, restart_bands):
        note = (" — still open at run end" if iv["open"]
                else " — end from REST status, no operator event logged" if iv.get("end_source")
                else "")
        print(f"  restart {a:.0f}-{b:.0f}s ({b - a:.0f}s){note}")
    for a, b in bad_spans:
        print(f"  pendingRecords incomplete {(a - t0).total_seconds():.0f}-"
              f"{(b - t0).total_seconds():.0f}s: broker lag drawn instead")
    if not bad_polls.empty:
        print(f"  ({len(bad_polls)} source polls hidden; coverage "
              f"{', '.join(sorted(set(bad_polls['coverage'].astype(str))))})")
    for iv, inside, after in broker_lag:
        print(f"  broker lag drawn {(iv['start'] - t0).total_seconds():.0f}s: "
              f"{len(inside)} polls inside (committed offset constant), "
              f"{len(after)} in the {OVERLAP_S}s overlap")


if __name__ == "__main__":
    main()
