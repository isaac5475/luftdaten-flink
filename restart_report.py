#!/usr/bin/env python3
"""Every autoscaler restart of every F-Auto query, with its exact duration.

    venv/bin/python3 restart_report.py [suite_dir ...]

Without arguments: every autoscaler-on datarate_* suite under benchmark_results/.
Prints one Markdown table per suite and writes it to <suite>/<subdir>/F-Auto_restarts.md
(--subdir, default figures).

Times are seconds since the generator started producing -- the x axis of the
timeline figures. Three views of the same outage are given, because they differ
by several seconds and the thesis text should say which one it quotes:

  restart       operator events: "Suspended" (job leaves RUNNING) -> "... to
                RUNNING". This is the shaded band in the figures.
  no metrics    REST poller: last poll with the job RUNNING -> first poll with it
                RUNNING again. The REST API sees RUNNING a few seconds before the
                operator logs it.
  no output     sink: last record received before the restart -> first record
                after it. What a downstream consumer experiences.

Parallelism changes come from the operator's ScalingReport and are checked
against the applied parallelism the REST poller recorded on either side.
"""
import glob
import gzip
import json
import os
import sys
from functools import lru_cache

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from plot_benchmark_timeline import (  # noqa: E402
    find_latency_path,
    find_timeline_path,
    kafka_totals,
    load_job_events,
    load_pending,
    load_parallelism,
    newest,
    production_anchor,
    rest_running_view,
    restart_intervals,
    run_window,
    vertex_role,
)

HERE = os.path.dirname(os.path.abspath(__file__))


def sink_times(path):
    """Sorted receive timestamps (ms) of every sink record."""
    opener = gzip.open if path.endswith(".gz") else open
    out = []
    with opener(path, "rt", errors="replace") as fh:
        for line in fh:
            if "\x00" in line:
                continue
            parts = line.rstrip("\n").split(",")
            if len(parts) < 3:
                continue
            try:
                float(parts[0])
                out.append(int(parts[-1]))
            except ValueError:
                continue
    return pd.Series(sorted(out), dtype="int64")


def autoscaler_on(qdir):
    meta = sorted(glob.glob(os.path.join(qdir, "run_metadata", "*.json")))
    if not meta:
        return False
    with open(meta[-1]) as fh:
        return bool((json.load(fh) or {}).get("autoscaler_enabled"))


def applied(par, ts, before):
    """{role: parallelism} at the last poll before / first poll after ts."""
    if par.empty:
        return {}
    sub = par[par["ts"] < ts] if before else par[par["ts"] > ts]
    if sub.empty:
        return {}
    at = sub["ts"].max() if before else sub["ts"].min()
    rows = sub[sub["ts"] == at]
    return {vertex_role(n): int(p) for n, p in zip(rows["vertex_name"], rows["parallelism"])}


def source_rates(qdir):
    """Source vertex rows of throughput_*.csv: DataFrame[ts, rin, rout]."""
    path = newest(os.path.join(qdir, "throughput_*.csv"))
    if not path:
        return pd.DataFrame(columns=["ts", "rin", "rout"])
    df = pd.read_csv(path, dtype=str, keep_default_na=False)
    df = df[df["vertex_name"].astype(str).str.startswith("Source")].copy()
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True, format="ISO8601")
    df["rin"] = pd.to_numeric(df["records_in_per_sec"], errors="coerce")
    df["rout"] = pd.to_numeric(df["records_out_per_sec"], errors="coerce")
    return df.groupby("ts", as_index=False)[["rin", "rout"]].sum(min_count=1)


def recovery(iv, back, kt, pending, rates, sec):
    """What the broker and the recovered job report around the end of a restart.

    The source resumes at the offsets of the latest completed checkpoint, which
    are also the consumer group's committed offsets (constant through the
    restart, checked here). From there:
        backlog at time t        = end_offset(t) - restored
        consumed before sample   = backlog(t_sample) - pendingRecords(t_sample)
    and `consumed / (t_sample - RUNNING)` is the read rate the gap implies,
    to be compared with the rate the first post-restart commit implies.
    """
    up = min(t for t in (iv["end"], back) if t is not None)
    inside = kt[(kt["ts"] >= iv["start"]) & (kt["ts"] <= iv["end"])]
    out = {"running_evt": sec(iv["end"]), "running_rest": sec(back)}
    if inside.empty or inside["committed"].nunique() != 1:
        out["note"] = "committed offset not constant" if not inside.empty else "no lag poll"
        return out
    restored = int(inside["committed"].iloc[0])
    out["last_lag"] = (sec(inside["ts"].iloc[-1]), int(inside["lag"].iloc[-1]))
    p = pending[pending["ts"] > up]
    if not p.empty:
        ts0 = p["ts"].iloc[0]
        val = float(p["pending"].iloc[0])
        end_at = np.interp(ts0.value, kt["ts"].astype("int64"), kt["end"])
        backlog = end_at - restored
        out["first_pending"] = (sec(ts0), val)
        out["backlog_at_sample"] = backlog
        out["consumed"] = backlog - val
        out["delay"] = (ts0 - up).total_seconds()
        repeat = p[p["ts"] > ts0]
        out["pending_next"] = [(sec(t), v) for t, v in
                               zip(repeat["ts"].head(3), repeat["pending"].head(3))]
    r = rates[(rates["ts"] > up) & (rates["ts"] <= up + pd.Timedelta(seconds=15))]
    out["rates"] = [(sec(t), a, b) for t, a, b in zip(r["ts"], r["rin"], r["rout"])]
    moved = kt[(kt["ts"] > up) & (kt["committed"] != restored)]
    if not moved.empty:
        out["first_commit"] = (sec(moved["ts"].iloc[0]),
                               int(moved["committed"].iloc[0]) - restored,
                               int(moved["lag"].iloc[0]))
    return out


def fmt(v):
    return "–" if v is None else f"{v:.0f}"


@lru_cache(maxsize=None)
def query_rows(qdir):
    t0 = production_anchor(qdir)
    start, end = run_window(qdir)
    timeline = find_timeline_path(qdir)
    events = load_job_events(timeline, start, end)
    par = load_parallelism(newest(os.path.join(qdir, "parallelism_*.csv")))
    names = {} if par.empty else dict(zip(par["vertex_id"], par["vertex_name"]))
    sink = sink_times(find_latency_path(qdir))
    ends = [pd.to_datetime(int(sink.iloc[-1]), unit="ms", utc=True)]
    if not par.empty:
        ends.append(par["ts"].max())
    data_end = max(ends)
    kt = kafka_totals(timeline)
    pending = load_pending(newest(os.path.join(qdir, "throughput_*.csv")))
    if not pending.empty:
        pending = pending.groupby("ts", as_index=False)["pending"].sum()
    rates = source_rates(qdir)
    rows = []
    for iv in restart_intervals(events, run_end=data_end):
        last_up, back = rest_running_view(par, iv["start"])
        end_note = ""
        if iv["open"]:
            if back is not None:
                iv["end"], end_note = back, " (REST)"
            else:
                end_note = " (open at run end)"
        sec = lambda ts: None if ts is None else (ts - t0).total_seconds()  # noqa: E731
        s, e = sec(iv["start"]), sec(iv["end"])
        # Sink silence: the longest stretch with no sink record between shortly
        # before the job left RUNNING and well after it came back. Records in
        # flight still arrive for a moment after "Suspended", so "first record
        # after the start" would find no silence at all.
        lo_ms = iv["start"].value // 10**6 - 30_000
        hi_ms = iv["end"].value // 10**6 + 120_000
        win = sink[(sink >= lo_ms) & (sink <= hi_ms)].reset_index(drop=True)
        out_a = out_b = None
        if len(win) >= 2:
            d = win.diff()
            i = int(d.idxmax())
            if d.iloc[i] > 5_000:
                to_s = lambda ms: sec(pd.to_datetime(int(ms), unit="ms", utc=True))  # noqa: E731
                out_a, out_b = to_s(win.iloc[i - 1]), to_s(win.iloc[i])
        changes = []
        pre, post = applied(par, iv["start"], True), applied(par, iv["end"], False)
        for vid, a, b in iv["changes"]:
            role = vertex_role(names.get(vid, "?")) if vid in names else vid[:8]
            check = ""
            if role in pre and role in post and (pre[role], post[role]) != (a, b):
                check = f" [REST: {pre[role]}→{post[role]}]"
            changes.append(f"{role} {a}→{b}{check}")
        rows.append({
            "restart": f"{fmt(s)}–{fmt(e)}{end_note}",
            "dur": e - s,
            "metrics": (f"{fmt(sec(last_up))}–{fmt(sec(back)) if back is not None else 'run end'}",
                        None if back is None or last_up is None
                        else (back - last_up).total_seconds()),
            "output": (("sink already idle (drain)" if out_a is None
                        else f"{fmt(out_a)}–{fmt(out_b)}"),
                       None if out_a is None else out_b - out_a),
            "changes": ", ".join(changes) or "–",
            "recovery": recovery(iv, back, kt, pending, rates, sec),
        })
    return rows


def suite_table(suite):
    lines = [f"### {os.path.basename(suite)}", "",
             "| query | restart (s) | duration (s) | no metrics (s) | dur. | no sink output (s) | dur. | parallelism change |",
             "|---|---|---:|---|---:|---|---:|---|"]
    for qdir in sorted(glob.glob(os.path.join(suite, "Q*"))):
        if not os.path.isdir(qdir) or not find_latency_path(qdir) or not autoscaler_on(qdir):
            continue
        q = os.path.basename(qdir)[:2]
        rows = query_rows(qdir)
        if not rows:
            lines.append(f"| {q} | no restart | | | | | | |")
        for r in rows:
            m, md = r["metrics"]
            o, od = r["output"]
            lines.append(f"| {q} | {r['restart']} | {r['dur']:.0f} | {m} | {fmt(md)} | {o} | "
                         f"{fmt(od)} | {r['changes']} |")
    return "\n".join(lines) + "\n"


def k(v):
    return "–" if v is None or v != v else f"{v / 1e6:.2f}M"


def recovery_table(suite):
    """Part 2: broker lag vs the recovered job's first pendingRecords sample."""
    lines = [f"### Recovery — {os.path.basename(suite)}", "",
             "Seconds since production start. RUNNING = operator event / REST status. "
             "Source rate = Flink's numRecordsOutPerSecond (a 60 s moving average; "
             "numRecordsInPerSecond of a source is 0). First commit = first lag poll "
             "whose committed offset moved past the restored one.",
             "",
             "| query | restart | RUNNING evt / REST | last broker lag | first pendingRecords "
             "(next) | backlog at that sample | consumed before it | delay | implied rate "
             "| source out-rate ≤15 s after RUNNING | first commit: Δ / lag after |",
             "|---|---|---|---|---|---:|---:|---:|---:|---|---|"]
    for qdir in sorted(glob.glob(os.path.join(suite, "Q*"))):
        if not os.path.isdir(qdir) or not find_latency_path(qdir) or not autoscaler_on(qdir):
            continue
        q = os.path.basename(qdir)[:2]
        for r in query_rows(qdir):
            rc = r["recovery"]
            if "note" in rc:
                lines.append(f"| {q} | {r['restart']} | | {rc['note']} | | | | | | | |")
                continue
            lt, lv = rc["last_lag"]
            fp = "–"
            if "first_pending" in rc:
                ft, fv = rc["first_pending"]
                nxt = ", ".join(k(v) for _, v in rc["pending_next"])
                fp = f"{k(fv)} @ {ft:.0f} ({nxt})"
            rate = ("–" if "consumed" not in rc or rc["delay"] <= 0
                    else f"{rc['consumed'] / rc['delay'] / 1e3:.0f}k/s")
            src = ", ".join(f"{b / 1e3:.1f}k @ {t:.0f}" if b == b else f"NA @ {t:.0f}"
                            for t, _, b in rc.get("rates", [])) or "–"
            fc = "–"
            if "first_commit" in rc:
                ct, cd, cl = rc["first_commit"]
                fc = f"+{k(cd)} @ {ct:.0f} / {k(cl)}"
            lines.append(
                f"| {q} | {r['restart']} | {fmt(rc['running_evt'])} / {fmt(rc['running_rest'])} "
                f"| {k(lv)} @ {lt:.0f} | {fp} | {k(rc.get('backlog_at_sample'))} "
                f"| {k(rc.get('consumed'))} | {fmt(rc.get('delay'))} s | {rate} | {src} | {fc} |")
    return "\n".join(lines) + "\n"


def main():
    import argparse

    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("suites", nargs="*")
    ap.add_argument("--subdir", default="figures")
    args = ap.parse_args()
    suites = args.suites or sorted(
        glob.glob(os.path.join(HERE, "benchmark_results", "datarate_*auto_on*")))
    for suite in suites:
        table = suite_table(suite) + "\n" + recovery_table(suite)
        print(table)
        outdir = os.path.join(suite, args.subdir)
        os.makedirs(outdir, exist_ok=True)
        with open(os.path.join(outdir, "F-Auto_restarts.md"), "w") as fh:
            fh.write(table)


if __name__ == "__main__":
    main()
