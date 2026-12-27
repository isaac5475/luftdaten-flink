#!/usr/bin/env python3
"""
One poll of the Flink REST API -> a row per vertex in each of four CSVs.

Called once per interval by utils/flink_metrics_logging.sh, which owns the
`kubectl port-forward` tunnel. Kept as a real script (rather than an inline
`python3 -c` in the shell) so it can be tested standalone:

    python3 utils/flink_metrics_poll.py --base-url http://localhost:18081 \
        --parallelism /tmp/p.csv --backpressure /tmp/b.csv \
        --throughput /tmp/t.csv --checkpoints /tmp/c.csv

Which endpoint the metrics come from, and why
---------------------------------------------
The obvious endpoint, `/jobs/<jid>/vertices/<vid>/subtasks/metrics?get=…&agg=…`,
returns an EMPTY LIST on this cluster (Flink 1.19 via the Kubernetes Operator) —
verified against a live job: even the no-argument form, which is supposed to list
the available metric ids, returns `[]`. Using it silently wrote NA for every
metric.

What does work is the vertex-level endpoint with SUBTASK-INDEX-PREFIXED names:

    /jobs/<jid>/vertices/<vid>/metrics?get=0.busyTimeMsPerSecond,1.busyTimeMsPerSecond,…
    -> [{"id":"0.busyTimeMsPerSecond","value":"0.0"}, …]

so this script expands each metric name across the vertex's subtasks and
aggregates itself: max across subtasks for the time-share metrics (the slowest
subtask sets the pipeline's pace under a skewed key distribution) and the sum for
the record counters (throughput is additive).

Everything is best-effort: a failure writes an NA row rather than raising, so an
unreachable JobManager (normal during an autoscaler rescale) never stops the
collection. Exit code 3 means "no job reachable", which the caller uses to decide
whether to rebuild its tunnel.
"""

import argparse
import datetime
import json
import os
import sys
import urllib.error
import urllib.request

# Time-share metrics, in ms per second (so 0-1000). Aggregated with max.
TIME_METRICS = ["busyTimeMsPerSecond", "backPressuredTimeMsPerSecond", "idleTimeMsPerSecond"]
# Record-rate metrics. Aggregated with sum.
RATE_METRICS = ["numRecordsInPerSecond", "numRecordsOutPerSecond"]


def get_json(base_url, path, timeout):
    try:
        with urllib.request.urlopen(base_url + path, timeout=timeout) as resp:
            return json.load(resp)
    except (urllib.error.URLError, OSError, ValueError, TimeoutError):
        return None


def now_iso():
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def clean(name):
    return str(name).replace(",", ";").replace("\n", " ").replace("\r", " ")


def na(value):
    return "NA" if value is None else value


def to_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


PENDING_RETRY_SECONDS = 60


def subtask_of(metric_id):
    """0 for "0.Source__Kafka_source.pendingRecords"; None if not subtask-prefixed."""
    head = str(metric_id).split(".", 1)[0]
    return int(head) if head.isdigit() else None


def covers(ids, parallelism):
    """True when `ids` name a pendingRecords metric for every subtask 0..p-1."""
    have = {subtask_of(i) for i in ids or []}
    return all(i in have for i in range(max(1, int(parallelism or 1))))


def resolve_pending_metric(base_url, job_id, vid, timeout, cache_path, parallelism=None):
    """Find the ids of the Kafka source's pendingRecords metric for this vertex.

    Its full name is decorated with the operator scope, and the Kafka source
    registers it LAZILY — it does not exist until the reader has actually fetched
    from its partitions. So it is discovered from the vertex's metric-id list
    rather than guessed, and a NEGATIVE result is only cached for
    PENDING_RETRY_SECONDS: caching "not found" permanently is exactly the bug
    that made the column read NA for a whole run, because the first poll happened
    while the job was still idle.

    A positive result is reused only while it names one id per CURRENT subtask.
    It used to be cached for good, which broke every autoscaler run: the ids
    were found at the job's initial parallelism of 2 (subtasks 0 and 1), and
    after the autoscaler raised the source to 4 or 8 subtasks the poller kept
    summing only those two -- pendingRecords read ~2/N of the real backlog for
    the rest of the run. Now an id list that does not cover every subtask is
    looked up again on the next poll (the id list is ~430 entries, so this
    costs one extra request per poll only while coverage is incomplete, e.g.
    the few polls before a rescaled job's readers have registered the metric).
    """
    cache = {}
    if cache_path and os.path.exists(cache_path):
        try:
            with open(cache_path) as fh:
                cache = json.load(fh)
        except (json.JSONDecodeError, OSError):
            cache = {}

    # Keyed by job AND vertex: vertex ids are hashes of the stream topology, so
    # two jobs with the same source chain (all of Q1-Q5 in a multi-query run)
    # can share one, and a job-less key would hand one job the other's ids.
    key = f"{job_id}/{vid}"
    entry = cache.get(key)
    now = datetime.datetime.now(datetime.timezone.utc).timestamp()
    if isinstance(entry, dict):
        if entry.get("ids"):
            if covers(entry["ids"], parallelism):
                return entry["ids"]
        elif now - entry.get("checked_at", 0) < PENDING_RETRY_SECONDS:
            return None

    ids = get_json(base_url, f"/jobs/{job_id}/vertices/{vid}/metrics", timeout) or []
    matches = [m.get("id") for m in ids if "pendingrecords" in str(m.get("id", "")).lower()]
    cache[key] = {"ids": matches, "checked_at": now, "parallelism": parallelism}
    if cache_path:
        try:
            with open(cache_path, "w") as fh:
                json.dump(cache, fh)
        except OSError:
            pass
    return matches or None


def fetch_vertex_metrics(base_url, job_id, vid, parallelism, timeout, pending_ids):
    """Returns (time_metric_max, rate_metric_sum, pending_sum, pending_coverage).

    pending_sum is None unless EVERY subtask reported a value: a sum over some
    subtasks is not a smaller backlog, it is no measurement. pending_coverage
    ("found/parallelism", e.g. "2/8") says how many did, so a missing value can
    be told apart from a vertex that has no pendingRecords at all (None).
    """
    subtasks = range(max(1, int(parallelism or 1)))
    names = [f"{i}.{m}" for m in TIME_METRICS + RATE_METRICS for i in subtasks]
    # Only ids of subtasks that exist now: after a scale-down the cached list
    # can still name subtasks 4..7.
    pending_ids = [i for i in pending_ids or [] if subtask_of(i) in subtasks]
    if pending_ids:
        names += list(pending_ids)

    values = {}
    # Chunked: a wide job would otherwise build a URL long enough to be refused.
    chunk = 60
    for start in range(0, len(names), chunk):
        part = names[start : start + chunk]
        data = get_json(
            base_url,
            f"/jobs/{job_id}/vertices/{vid}/metrics?get=" + ",".join(part),
            timeout,
        )
        for entry in data or []:
            values[entry.get("id")] = to_float(entry.get("value"))

    time_max, rate_sum = {}, {}
    for metric in TIME_METRICS:
        found = [values[f"{i}.{metric}"] for i in subtasks if values.get(f"{i}.{metric}") is not None]
        time_max[metric] = max(found) if found else None
    for metric in RATE_METRICS:
        found = [values[f"{i}.{metric}"] for i in subtasks if values.get(f"{i}.{metric}") is not None]
        rate_sum[metric] = sum(found) if found else None

    pending, coverage = None, None
    if pending_ids:
        found = {subtask_of(i): values[i] for i in pending_ids if values.get(i) is not None}
        coverage = f"{len(found)}/{len(subtasks)}"
        if len(found) == len(subtasks):
            pending = sum(found.values())
    return time_max, rate_sum, pending, coverage


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", required=True)
    ap.add_argument("--parallelism", required=True)
    ap.add_argument("--backpressure", required=True)
    ap.add_argument("--throughput", required=True)
    ap.add_argument("--checkpoints", required=True)
    ap.add_argument("--timeout", type=float, default=3.0)
    args = ap.parse_args()

    ts = now_iso()
    par_rows, bp_rows, tp_rows, cp_rows = [], [], [], []
    cache_path = os.path.join(os.path.dirname(os.path.abspath(args.parallelism)), ".pending_metric_ids.json")

    # Every RUNNING job, not just the first: a concurrent multi-query run
    # (run.sh --multiquery) has five jobs in one session cluster, and the rows
    # are already keyed by job_id. A single-job run has exactly one, so its
    # output is unchanged.
    jobs = get_json(args.base_url, "/jobs", args.timeout)
    job_ids = []
    if jobs:
        job_ids = [j["id"] for j in jobs.get("jobs", []) if j.get("status") == "RUNNING"]
        if not job_ids and jobs.get("jobs"):
            job_ids = [jobs["jobs"][0]["id"]]

    if not job_ids:
        par_rows.append(f"{ts},NA,NA,NA,NA,NA")
        bp_rows.append(f"{ts},NA,NA,NA,NA,NA,NA")
        tp_rows.append(f"{ts},NA,NA,NA,NA,NA,NA,NA")
        cp_rows.append(f"{ts},NA,NA,NA,NA,NA,NA")
        write(args, par_rows, bp_rows, tp_rows, cp_rows)
        return 3

    for job_id in job_ids:
        poll_job(args, ts, job_id, cache_path, par_rows, bp_rows, tp_rows, cp_rows)

    write(args, par_rows, bp_rows, tp_rows, cp_rows)
    return 0


def poll_job(args, ts, job_id, cache_path, par_rows, bp_rows, tp_rows, cp_rows):
    detail = get_json(args.base_url, f"/jobs/{job_id}", args.timeout)
    vertices = (detail or {}).get("vertices", []) or []

    if not vertices:
        par_rows.append(f"{ts},{job_id},NA,NA,NA,NA")
        bp_rows.append(f"{ts},{job_id},NA,NA,NA,NA,NA")
        tp_rows.append(f"{ts},{job_id},NA,NA,NA,NA,NA,NA")

    for v in vertices:
        vid = v.get("id", "NA")
        vname = clean(v.get("name", "NA"))
        parallelism = v.get("parallelism")
        par_rows.append(f"{ts},{job_id},{vid},{vname},{na(parallelism)},{na(v.get('status'))}")

        pending_ids = resolve_pending_metric(args.base_url, job_id, vid, args.timeout, cache_path,
                                             parallelism)
        time_max, rate_sum, pending, coverage = fetch_vertex_metrics(
            args.base_url, job_id, vid, parallelism, args.timeout, pending_ids
        )

        bp_rows.append(
            f"{ts},{job_id},{vid},{vname},"
            f"{na(time_max.get('busyTimeMsPerSecond'))},"
            f"{na(time_max.get('backPressuredTimeMsPerSecond'))},"
            f"{na(time_max.get('idleTimeMsPerSecond'))}"
        )
        tp_rows.append(
            f"{ts},{job_id},{vid},{vname},"
            f"{na(rate_sum.get('numRecordsInPerSecond'))},"
            f"{na(rate_sum.get('numRecordsOutPerSecond'))},"
            f"{na(pending)},{na(coverage)}"
        )

    cps = get_json(args.base_url, f"/jobs/{job_id}/checkpoints", args.timeout) or {}
    counts = cps.get("counts", {}) or {}
    latest = ((cps.get("latest") or {}).get("completed")) or {}
    cp_rows.append(
        f"{ts},{job_id},{na(counts.get('completed'))},{na(counts.get('failed'))},"
        f"{na(counts.get('in_progress'))},{na(latest.get('duration'))},"
        f"{na(latest.get('state_size'))}"
    )


def write(args, par_rows, bp_rows, tp_rows, cp_rows):
    for path, rows in (
        (args.parallelism, par_rows),
        (args.backpressure, bp_rows),
        (args.throughput, tp_rows),
        (args.checkpoints, cp_rows),
    ):
        if not rows:
            continue
        with open(path, "a") as fh:
            fh.write("\n".join(rows) + "\n")


if __name__ == "__main__":
    sys.exit(main())
