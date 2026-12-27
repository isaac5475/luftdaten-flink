#!/usr/bin/env python3
"""Every checkable number in the current evaluation chapter vs comparisons/data/.

    venv/bin/python3 comparisons/thesis_diff.py > comparisons/thesis_diff.md

CHAPTER values are copied by hand from the chapter text pasted on 2026-11-17
(they are the input being checked). CURRENT values come from
data/metrics.csv / data/timelines.json, plus run_metadata and load_resources()
for the few quantities the CSV does not carry (input counts, per-role CPU).

Each claim is evaluated with the primary phase definition (generator schedule,
t = 0 at the first generated record) and with the two reference variants: the
same schedule anchored at production_start_epoch (used until 2026-11-18), and
the Kafka-measured windows. Status:
  ok              matches the primary value (within the chapter's rounding)
  method switch   matches only a reference variant -- the number was right for
                  an older phase definition and must be updated
  rounding        off by at most 1 in the last printed digit
  DIFFERS         matches neither
"""
import glob
import json
import os
import re
import sys

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import analyze_all_results as a  # noqa: E402

BROKER = "kafka_log_end_offset (classify_phases)"
SCHEDULE = "datagen_schedule, t0 = first datagenTimestamp"
SCHEDULE_META = "datagen_schedule, t0 = production_start_epoch (superseded)"
df = pd.read_csv(os.path.join(HERE, "data", "metrics.csv"), na_values=["NA"])
tl = json.load(open(os.path.join(HERE, "data", "timelines.json")))


def g(setup, q, phase, col, m=SCHEDULE):
    if setup == "NES-Dist" or phase == "overall":
        m = SCHEDULE  # NES-Dist has no Kafka; overall rows are method-independent
    r = df[(df.setup == setup) & (df["query"] == q) & (df.phase == phase) & (df.phase_method == m)]
    if len(r) != 1 or pd.isna(r.iloc[0][col]):
        return None
    return float(r.iloc[0][col])


def window(setup, q, phase, edge, m):
    r = df[(df.setup == setup) & (df["query"] == q) & (df.phase == phase) & (df.phase_method == m)]
    return float(r.iloc[0][f"burst_{edge}_s"])


def run_dir(setup, q):
    return df[(df.setup == setup) & (df["query"] == q)].iloc[0].run_dir


def meta(setup, q):
    f = sorted(glob.glob(os.path.join(run_dir(setup, q), "run_metadata", "*.json")))[-1]
    return json.load(open(f))


def produced(setup, q):
    s, _ = a.load_input_curve(a.find_timeline_csv(run_dir(setup, q)))
    return max(x[1] for x in s)


def role_cpu(setup, q, role):
    r = a.load_resources(a.newest(os.path.join(run_dir(setup, q), "resources_*.csv")),
                         prefix=a.engine_prefix(meta(setup, q)))
    for name, v in (r.get("per_role") or {}).items():
        if role in name:
            return v
    return None


def ratio(x, y):
    return None if x is None or y is None or y == 0 else x / y


def gap(setup, q, start, end):
    """Length of the longest no-sink-output interval overlapping [start, end]."""
    hits = [e - s for s, e in tl[f"{setup}|{q}"]["sink_gaps"] if s < end and e > start]
    return max(hits) if hits else None


claims = []


def C(sec, label, chapter, fn, tol=0.5):
    """fn(m) -> current value under phase method m."""
    claims.append((sec, label, chapter, fn, tol))


FS, FA, NS, ND = "F-Static", "F-Auto", "NES-Single", "NES-Dist"
Q = ["Q1", "Q2", "Q3", "Q4", "Q5"]


def pq(setup, q, phase, m):
    return f"{g(setup, q, phase, 'p50', m):,.0f} / {g(setup, q, phase, 'p95', m):,.0f}"


# ------------------------------------------------------------- F-Static Q1
C("F-Static Q1", "overall mean / p50 / p95", "6,126 / 1,551 / 21,263",
  lambda m: f"{g(FS,'Q1','overall','mean'):,.0f} / {g(FS,'Q1','overall','p50'):,.0f} / {g(FS,'Q1','overall','p95'):,.0f}")
C("F-Static Q1", "burst 1 p50 / p95", "13,942 / 24,967", lambda m: pq(FS, "Q1", "burst1", m))
C("F-Static Q1", "burst 2 p50 / p95", "1,265 / 6,558", lambda m: pq(FS, "Q1", "burst2", m))
C("F-Static Q1", "steady share of output records (%)", 39.1,
  lambda m: 100 * g(FS, 'Q1', 'steady', 'n_records', m) / g(FS, 'Q1', 'overall', 'n_records'), 0.05)
C("F-Static Q1", "steady p50 / p95", "28 / 103", lambda m: pq(FS, "Q1", "steady", m))
C("F-Static Q1", "engine CPU mean / peak", "1,481 / 2,777",
  lambda m: f"{g(FS,'Q1','overall','cpu_mean_m'):,.0f} / {g(FS,'Q1','overall','cpu_peak_m'):,.0f}")
C("F-Static Q1", "JobManager CPU mean / peak", "96 / 932",
  lambda m: (lambda r: f"{r['cpu_mean_m']:,.0f} / {r['cpu_peak_m']:,.0f}")(role_cpu(FS, 'Q1', 'jobmanager')
                                                                           or role_cpu(FS, 'Q1', 'luftdaten-job')))
C("F-Static Q1", "TaskManager CPU peak / mean", "2,692 / 1,414",
  lambda m: (lambda r: f"{r['cpu_peak_m']:,.0f} / {r['cpu_mean_m']:,.0f}")(role_cpu(FS, 'Q1', 'taskmanager')))
C("F-Static Q1", "backlog peak burst 1 / burst 2", "1,483,547 / 551,209",
  lambda m: f"{g(FS,'Q1','burst1','backlog_peak',m):,.0f} / {g(FS,'Q1','burst2','backlog_peak',m):,.0f}")
C("F-Static Q1", "backlog recovery burst 1 / burst 2 (s)", "22 / 5",
  lambda m: f"{g(FS,'Q1','burst1','recovery_s',m):.0f} / {g(FS,'Q1','burst2','recovery_s',m):.0f}")
# ------------------------------------------------------------- F-Static Q2
C("F-Static Q2", "burst 1 p50 / p95", "380 / 2,382", lambda m: pq(FS, "Q2", "burst1", m))
C("F-Static Q2", "burst 2 p50 / p95", "320 / 1,972", lambda m: pq(FS, "Q2", "burst2", m))
C("F-Static Q2", "steady share of output tuples (%)", 29.7,
  lambda m: 100 * g(FS, 'Q2', 'steady', 'n_records', m) / g(FS, 'Q2', 'overall', 'n_records'), 0.05)
C("F-Static Q2", "steady p50 / p95", "38 / 103", lambda m: pq(FS, "Q2", "steady", m))
C("F-Static Q2", "backlog peak burst 1 / burst 2", "26,706 / 115,283",
  lambda m: f"{g(FS,'Q2','burst1','backlog_peak',m):,.0f} / {g(FS,'Q2','burst2','backlog_peak',m):,.0f}")
C("F-Static Q2", "burst-2 peak as % of Q1's highest peak", 7.8,
  lambda m: 100 * g(FS, 'Q2', 'burst2', 'backlog_peak', m) / g(FS, 'Q1', 'burst1', 'backlog_peak', m), 0.05)
C("F-Static Q2", "engine CPU peak / mean", "2,702 / 1,351",
  lambda m: f"{g(FS,'Q2','overall','cpu_peak_m'):,.0f} / {g(FS,'Q2','overall','cpu_mean_m'):,.0f}")
C("F-Static Q2", "avg recovery Q2 / Q1 (s)", "3.9 / 13.8",
  lambda m: f"{(g(FS,'Q2','burst1','recovery_s',m) + g(FS,'Q2','burst2','recovery_s',m)) / 2:.1f} / "
            f"{(g(FS,'Q1','burst1','recovery_s',m) + g(FS,'Q1','burst2','recovery_s',m)) / 2:.1f}")
# ------------------------------------------------------------- F-Static Q3
C("F-Static Q3", "input tuples (selectivity denominator)", "30,260,516", lambda m: f"{produced(FS, 'Q3'):,}")
C("F-Static Q3", "steady p50 / p95 (30 s settle)", "453 / 42,569", lambda m: pq(FS, "Q3", "steady", m))
C("F-Static Q3", "burst 1 / burst 2 p50", "51,532 / 41,947",
  lambda m: f"{g(FS,'Q3','burst1','p50',m):,.0f} / {g(FS,'Q3','burst2','p50',m):,.0f}")
C("F-Static Q3", "burst 1 / burst 2 p95", "71,629 / 64,204",
  lambda m: f"{g(FS,'Q3','burst1','p95',m):,.0f} / {g(FS,'Q3','burst2','p95',m):,.0f}")
C("F-Static Q3", "tuples burst 2 / burst 1 (M)", "8.94 / 7.78",
  lambda m: f"{g(FS,'Q3','burst2','n_records',m) / 1e6:.2f} / {g(FS,'Q3','burst1','n_records',m) / 1e6:.2f}")
C("F-Static Q3", "backlog peak burst 1 / burst 2", "4,331,342 / 3,756,398",
  lambda m: f"{g(FS,'Q3','burst1','backlog_peak',m):,.0f} / {g(FS,'Q3','burst2','backlog_peak',m):,.0f}")
C("F-Static Q3", "backlog recovery burst 1 / burst 2 / avg (s)", "88 / 84 / 86",
  lambda m: f"{g(FS,'Q3','burst1','recovery_s',m):.0f} / {g(FS,'Q3','burst2','recovery_s',m):.0f} / "
            f"{(g(FS,'Q3','burst1','recovery_s',m) + g(FS,'Q3','burst2','recovery_s',m)) / 2:.0f}")
C("F-Static Q3", "engine CPU mean / peak", "2,132 / 3,161",
  lambda m: f"{g(FS,'Q3','overall','cpu_mean_m'):,.0f} / {g(FS,'Q3','overall','cpu_peak_m'):,.0f}")
# ------------------------------------------------------------- F-Static Q4/Q5
for q, ch in (("Q4", ("606 / 6,166", "539 / 1,550", "391 / 590")),
              ("Q5", ("1,806 / 14,066", "523 / 2,743", "389 / 582"))):
    for ph, v in zip(("burst1", "burst2", "steady"), ch):
        C("F-Static Q4/Q5 table", f"{q} {ph} p50 / p95", v, lambda m, q=q, ph=ph: pq(FS, q, ph, m))
C("F-Static Q4/Q5 table", "Q5/Q4 burst 1 p50 / p95 ratio", "2.98 / 2.28",
  lambda m: f"{ratio(g(FS,'Q5','burst1','p50',m), g(FS,'Q4','burst1','p50',m)):.2f} / "
            f"{ratio(g(FS,'Q5','burst1','p95',m), g(FS,'Q4','burst1','p95',m)):.2f}")
C("F-Static Q4/Q5 table", "Q5/Q4 burst 2 p95 ratio", "1.77",
  lambda m: f"{ratio(g(FS,'Q5','burst2','p95',m), g(FS,'Q4','burst2','p95',m)):.2f}")
C("F-Static Q4/Q5", "input tuples Q4 / Q5", "30,261,580 / 30,260,907",
  lambda m: f"{produced(FS, 'Q4'):,} / {produced(FS, 'Q5'):,}")
C("F-Static Q4/Q5", "backlog Q5 b1 / b2; Q4 b1 / b2", "672,480 / 67,198; 15,486 / 7,947",
  lambda m: f"{g(FS,'Q5','burst1','backlog_peak',m):,.0f} / {g(FS,'Q5','burst2','backlog_peak',m):,.0f}; "
            f"{g(FS,'Q4','burst1','backlog_peak',m):,.0f} / {g(FS,'Q4','burst2','backlog_peak',m):,.0f}")
C("F-Static Q4/Q5", "recovery Q5 b1 / b2; Q4 b1 / b2 (s)", "3 / 2; 7 / 9",
  lambda m: f"{g(FS,'Q5','burst1','recovery_s',m):.0f} / {g(FS,'Q5','burst2','recovery_s',m):.0f}; "
            f"{g(FS,'Q4','burst1','recovery_s',m):.0f} / {g(FS,'Q4','burst2','recovery_s',m):.0f}")
# ------------------------------------------------------------- F-Static conclusion + table
C("F-Static conclusion", "recovery range after a burst, excl. Q3 (s)", "5-12",
  lambda m: (lambda v: f"{min(v):.0f}-{max(v):.0f}")(
      [g(FS, q, b, 'recovery_s', m) for q in ('Q1', 'Q2', 'Q4', 'Q5') for b in ('burst1', 'burst2')]))
C("F-Static conclusion", "mean engine CPU range (cores)", "1.32-2.1",
  lambda m: (lambda v: f"{min(v) / 1000:.2f}-{max(v) / 1000:.2f}")([g(FS, q, 'overall', 'cpu_mean_m') for q in Q]))
C("F-Static conclusion", "first burst has higher p50 than second in every query", "yes",
  lambda m: "yes" if all(g(FS, q, 'burst1', 'p50', m) > g(FS, q, 'burst2', 'p50', m) for q in Q)
  else "no: " + ", ".join(q for q in Q if not g(FS, q, 'burst1', 'p50', m) > g(FS, q, 'burst2', 'p50', m)))
for q, b1, b2 in (("Q1", "22", "5"), ("Q2", "6", "7"), ("Q3", "88", "84"), ("Q4", "6", "9"), ("Q5", "8", "12")):
    C("F-Static summary table", f"{q} backlog recovery b1 / b2 (s)", f"{b1} / {b2}",
      lambda m, q=q: f"{g(FS,q,'burst1','recovery_s',m):.0f} / {g(FS,q,'burst2','recovery_s',m):.0f}")
for q, v in (("Q1", "1,551 / 21,263"), ("Q2", "199 / 3,272"), ("Q3", "36,981 / 66,766"),
             ("Q4", "457 / 8,557"), ("Q5", "444 / 12,076")):
    C("F-Static summary table", f"{q} overall p50 / p95", v,
      lambda m, q=q: f"{g(FS,q,'overall','p50'):,.0f} / {g(FS,q,'overall','p95'):,.0f}")
# ------------------------------------------------------------- F-Auto
C("F-Auto intro", "rescale duration range (s)", "57-104",
  lambda m: (lambda v, w: f"{min(v):.0f}-{max(v):.0f} (during load; {min(w):.0f}-{max(w):.0f} incl. post-load)")(
      [e - s for q in Q for s, e in tl[f"{FA}|{q}"]["restarts"] if s < 600],
      [e - s for q in Q for s, e in tl[f"{FA}|{q}"]["restarts"]]))
C("F-Auto Q1", "burst 2 p50 / p95", "59 / 323", lambda m: pq(FA, "Q1", "burst2", m))
C("F-Auto Q1", "no-sink-output duration / end (s)", "71 / 126",
  lambda m: (lambda s, e: f"{e - s:.0f} / {e:.0f}")(
      *max(((s, e) for s, e in tl[f"{FA}|Q1"]["sink_gaps"] if s < 140 and e > 54), key=lambda x: x[1] - x[0])))
C("F-Auto Q1", "burst 1 ended at (s)", "85", lambda m: f"{window(FA, 'Q1', 'burst1', 'end', m):.0f}")
C("F-Auto Q1", "burst 1 p50 (s)", "86", lambda m: f"{g(FA,'Q1','burst1','p50',m) / 1000:.0f}")
C("F-Auto Q1", "engine CPU mean / peak", "2,435 / 6,574",
  lambda m: f"{g(FA,'Q1','overall','cpu_mean_m'):,.0f} / {g(FA,'Q1','overall','cpu_peak_m'):,.0f}")
C("F-Auto Q2", "burst 1 p95", "93,400", lambda m: f"{round(g(FA,'Q2','burst1','p95',m), -2):,.0f}")
C("F-Auto Q2", "output tuples / vs F-Static (%)", "7,602,783 / +8.1",
  lambda m: f"{g(FA,'Q2','overall','output_tuples'):,.0f} / "
            f"{100 * (ratio(g(FA,'Q2','overall','output_tuples'), g(FS,'Q2','overall','output_tuples')) - 1):+.1f}")
C("F-Auto Q2", "no sink output during the 509-582 s restart (s)", "63", lambda m: f"{gap(FA, 'Q2', 509, 582):.0f}")
C("F-Auto Q2", "burst 2 p50 / p95", "117 / 428", lambda m: pq(FA, "Q2", "burst2", m))
C("F-Auto Q2", "engine CPU mean / peak", "1,886 / 3,759",
  lambda m: f"{g(FA,'Q2','overall','cpu_mean_m'):,.0f} / {g(FA,'Q2','overall','cpu_peak_m'):,.0f}")
for (rs, re_), (gs, ge) in zip(((54, 142), (234, 323), (385, 476), (568, 672)),
                               ((55, 133), (235, 315), (385, 458), (569, 660))):
    C("F-Auto Q3 table", f"restart / no sink output starting ~{rs} s", f"{rs}-{re_} / {gs}-{ge}",
      lambda m, rs=rs: (lambda r, s: f"{r[0]:.0f}-{r[1]:.0f} / {s[0]:.0f}-{s[1]:.0f}")(
          next(x for x in tl[f"{FA}|Q3"]["restarts"] if abs(x[0] - rs) < 5),
          max((x for x in tl[f"{FA}|Q3"]["sink_gaps"] if abs(x[0] - rs) < 15), key=lambda x: x[1] - x[0])))
C("F-Auto Q3 table", "last restart", "765- (open at run end)",
  lambda m: f"{tl[f'{FA}|Q3']['restarts'][-1][0]:.0f}-{tl[f'{FA}|Q3']['restarts'][-1][1]:.0f} "
            "(end from the REST poller's first RUNNING)")
C("F-Auto Q3", "burst 1 p50 / p95", "124,284 / 127,916", lambda m: pq(FA, "Q3", "burst1", m))
C("F-Auto Q3", "burst 2 p50 / p95", "206,097 / 369,656", lambda m: pq(FA, "Q3", "burst2", m))
C("F-Auto Q3", "engine CPU mean / peak", "3,572 / 7,533",
  lambda m: f"{g(FA,'Q3','overall','cpu_mean_m'):,.0f} / {g(FA,'Q3','overall','cpu_peak_m'):,.0f}")
C("F-Auto Q4", "no sink output during restart 1 / restart 2 (s)", "66 / 67",
  lambda m: f"{gap(FA, 'Q4', 100, 175):.0f} / {gap(FA, 'Q4', 313, 390):.0f}")
C("F-Auto Q4", "burst 1 p50 / p95", "752 / 91,446", lambda m: pq(FA, "Q4", "burst1", m))
C("F-Auto Q4", "restart 2 starts after burst 2 begins (s)", "15",
  lambda m: f"{tl[f'{FA}|Q4']['restarts'][1][0] - window(FA, 'Q4', 'burst2', 'start', m):.0f}")
C("F-Auto Q4", "burst 2 p50 / p95", "70,883 / 80,600", lambda m: pq(FA, "Q4", "burst2", m))
C("F-Auto Q4", "burst 2 p50 vs F-Static (text says 'F-Static Q2') (x)", "131",
  lambda m: f"{ratio(g(FA,'Q4','burst2','p50',m), g(FS,'Q4','burst2','p50',m)):.0f} vs F-Static Q4 "
            f"({ratio(g(FA,'Q4','burst2','p50',m), g(FS,'Q2','burst2','p50',m)):.0f} vs Q2)")
C("F-Auto Q4", "baseline input rate / burst vs baseline", "51,000 rec/s / 3x",
  lambda m: (lambda dm: f"{dm * 0.3 / 0.7:,.0f} rec/s / {(0.7 / 0.3) / (0.3 / 0.7):.1f}x "
             f"(51k is the period MEAN {dm:,.0f}/s; burst {dm * 0.7 / 0.3:,.0f}/s = 2.3x mean)")(
      meta(FA, 'Q4')['datagen']['data_rate_per_period'] / 300.0))
C("F-Auto Q4", "output vs F-Static (text says 'F-Static Q2') (%)", "+7.3",
  lambda m: f"{100 * (ratio(g(FA,'Q4','overall','output_tuples'), g(FS,'Q4','overall','output_tuples')) - 1):+.1f}")
C("F-Auto Q4", "CPU mean / peak vs F-Static (text says 'F-Static Q2') (%)", "+44 / +35",
  lambda m: f"{100 * (ratio(g(FA,'Q4','overall','cpu_mean_m'), g(FS,'Q4','overall','cpu_mean_m')) - 1):+.0f} / "
            f"{100 * (ratio(g(FA,'Q4','overall','cpu_peak_m'), g(FS,'Q4','overall','cpu_peak_m')) - 1):+.0f}")
C("F-Auto Q5", "restart 1 starts after burst 1 ends (s)", "14",
  lambda m: f"{tl[f'{FA}|Q5']['restarts'][0][0] - window(FA, 'Q5', 'burst1', 'end', m):.0f}")
C("F-Auto Q5", "no sink output during restart 1 (s)", "69", lambda m: f"{gap(FA, 'Q5', 101, 179):.0f}")
C("F-Auto Q5", "burst 1 p50 / change vs F-Static (%)", "1,430 / -26",
  lambda m: f"{g(FA,'Q5','burst1','p50',m):,.0f} / "
            f"{100 * (ratio(g(FA,'Q5','burst1','p50',m), g(FS,'Q5','burst1','p50',m)) - 1):+.0f}")
C("F-Auto Q5", "burst 1 p95 / x vs F-Static", "98,374 / 7",
  lambda m: f"{g(FA,'Q5','burst1','p95',m):,.0f} / {ratio(g(FA,'Q5','burst1','p95',m), g(FS,'Q5','burst1','p95',m)):.0f}")
C("F-Auto Q5", "restart 2 starts after burst 2 begins (s)", "18",
  lambda m: f"{tl[f'{FA}|Q5']['restarts'][1][0] - window(FA, 'Q5', 'burst2', 'start', m):.0f}")
C("F-Auto Q5", "burst 2 p50 (x vs F-Static) / p95 (x)", "89,517 (171) / 95,762 (35)",
  lambda m: f"{g(FA,'Q5','burst2','p50',m):,.0f} ({ratio(g(FA,'Q5','burst2','p50',m), g(FS,'Q5','burst2','p50',m)):.0f}) / "
            f"{g(FA,'Q5','burst2','p95',m):,.0f} ({ratio(g(FA,'Q5','burst2','p95',m), g(FS,'Q5','burst2','p95',m)):.0f})")
C("F-Auto Q5", "steady p50 / p95", "484 / 67,608", lambda m: pq(FA, "Q5", "steady", m))
C("F-Auto Q5", "backlog b1 peak (k) / recovery (s)", "121 / 12",
  lambda m: f"{g(FA,'Q5','burst1','backlog_peak',m) / 1e3:.0f} / {g(FA,'Q5','burst1','recovery_s',m):.0f}")
C("F-Auto Q5", "F-Static Q5 b1 backlog (k) / recovery (s)", "672 / 8",
  lambda m: f"{g(FS,'Q5','burst1','backlog_peak',m) / 1e3:.0f} / {g(FS,'Q5','burst1','recovery_s',m):.0f}")
C("F-Auto Q5", "b2 backlog (M) / recovery (s) / x slower than F-Static b2", "9.79 / 95 / 8",
  lambda m: f"{g(FA,'Q5','burst2','backlog_peak',m) / 1e6:.2f} / {g(FA,'Q5','burst2','recovery_s',m):.0f} / "
            f"{ratio(g(FA,'Q5','burst2','recovery_s',m), g(FS,'Q5','burst2','recovery_s',m)):.0f}")
C("F-Auto conclusion", "outage duration (s)", "65-90",
  lambda m: (lambda r, s: f"restart {min(r):.0f}-{max(r):.0f}; no sink output {min(s):.0f}-{max(s):.0f}")(
      [e - s for q in Q for s, e in tl[f"{FA}|{q}"]["restarts"] if s < 600],
      [e - s for q in Q for s, e in tl[f"{FA}|{q}"]["sink_gaps"] if s < 600 and e - s > 20]))
for q, v in (("Q1", "21.3 / 94.4"), ("Q2", "3.3 / 87.9"), ("Q3", "66.8 / 351.9"), ("Q4", "8.6 / 88.4"),
             ("Q5", "12.1 / 97.7")):
    C("F-Auto table", f"{q} overall p95 F-Static / F-Auto (s)", v,
      lambda m, q=q: f"{g(FS,q,'overall','p95') / 1000:.1f} / {g(FA,q,'overall','p95') / 1000:.1f}")
for q, v in (("Q1", "+3.8"), ("Q2", "+8.1"), ("Q3", "-2.4"), ("Q4", "+7.3"), ("Q5", "+13.6")):
    C("F-Auto table", f"{q} output vs F-Static (%)", v,
      lambda m, q=q: f"{100 * (ratio(g(FA,q,'overall','output_tuples'), g(FS,q,'overall','output_tuples')) - 1):+.1f}")
# ------------------------------------------------------------- NES-Single
for q, b1, b2, st, mean in (("Q1", "15 / 276", "14 / 408", "8 / 72", "47.8"),
                            ("Q2", "15 / 474", "15 / 510", "8 / 57", "52.3"),
                            ("Q3", "352 / 1,433", "303 / 1,215", "224 / 418", "404"),
                            ("Q4", "206 / 506", "208 / 414", "203 / 406", "295"),
                            ("Q5", "203 / 576", "198 / 426", "200 / 390", "320")):
    for ph, v in zip(("burst1", "burst2", "steady"), (b1, b2, st)):
        C("NES-Single table", f"{q} {ph} p50 / p95", v, lambda m, q=q, ph=ph: pq(NS, q, ph, m))
    C("NES-Single table", f"{q} overall mean", mean,
      lambda m, q=q, mean=mean: f"{g(NS,q,'overall','mean'):,.{1 if '.' in mean else 0}f}")
C("NES-Single Q1", "burst 1 / burst 2 / steady mean", "51 / 61 / 17",
  lambda m: f"{g(NS,'Q1','burst1','mean',m):.0f} / {g(NS,'Q1','burst2','mean',m):.0f} / {g(NS,'Q1','steady','mean',m):.0f}")
C("NES-Single Q1", "overall mean in the text", "47", lambda m: f"{g(NS,'Q1','overall','mean'):.0f}")
C("NES-Single Q2", "burst 1 / burst 2 / steady mean", "71 / 66 / 15",
  lambda m: f"{g(NS,'Q2','burst1','mean',m):.0f} / {g(NS,'Q2','burst2','mean',m):.0f} / {g(NS,'Q2','steady','mean',m):.0f}")
C("NES-Single Q2", "memory mean / peak (MiB) (text and table)", "957 / 1,032",
  lambda m: "NA: worker started warm (the table caption itself says not attributable)")
C("NES-Single Q2", "CPU mean vs NES-Single Q1 (%)", "+22",
  lambda m: f"{100 * (ratio(g(NS,'Q2','overall','cpu_mean_m'), g(NS,'Q1','overall','cpu_mean_m')) - 1):+.0f}")
C("NES-Single Q3", "output tuples, 'same as F-Static'", "26,479,787",
  lambda m: f"{g(NS,'Q3','overall','output_tuples'):,.0f} "
            f"({g(NS,'Q3','overall','output_tuples') - g(FS,'Q3','overall','output_tuples'):+,.0f}, see output_counts.md)")
C("NES-Single Q4/Q5", "burst p95 range (ms)", "414-576",
  lambda m: (lambda v: f"{min(v):.0f}-{max(v):.0f}")([g(NS, q, b, 'p95', m) for q in ('Q4', 'Q5')
                                                      for b in ('burst1', 'burst2')]))
C("NES-Single conclusion", "F-Static steady p50, stateless queries (ms)", "20-30",
  lambda m: f"{g(FS,'Q1','steady','p50',m):.0f}-{g(FS,'Q2','steady','p50',m):.0f}")
C("NES-Single conclusion", "burst p95 / steady p95, Q1-Q2 (x)", "6-9",
  lambda m: (lambda v: f"{min(v):.1f}-{max(v):.1f}")(
      [ratio(g(NS, q, b, 'p95', m), g(NS, q, 'steady', 'p95', m)) for q in ('Q1', 'Q2') for b in ('burst1', 'burst2')]))
C("NES-Single conclusion", "burst p95 / steady p95, Q4-Q5 (x)", "1.2-1.5",
  lambda m: (lambda v: f"{min(v):.1f}-{max(v):.1f}")(
      [ratio(g(NS, q, b, 'p95', m), g(NS, q, 'steady', 'p95', m)) for q in ('Q4', 'Q5') for b in ('burst1', 'burst2')]))
# ------------------------------------------------------------- NES-Dist tables (merged baseline phase)
NESD = {"Q1": (("15 / 327", "14 / 407", "8 / 70", "47.8"), ("2 / 5", "1 / 2", "4 / 6", "3.9")),
        "Q2": (("15 / 471", "15 / 535", "8 / 53", "52.3"), ("2 / 5", "2 / 4", "4 / 6", "3.6")),
        "Q3": (("353 / 1,421", "303 / 1,253", "229 / 422", "404.3"), ("6 / 1,207", "3 / 218", "6 / 10", "96.6")),
        "Q4": (("207 / 502", "207 / 416", "204 / 409", "294.8"), ("2 / 4", "2 / 5", "8 / 15", "6.7")),
        "Q5": (("200 / 530", "198 / 428", "199 / 388", "319.5"), ("2 / 5", "2 / 4", "8 / 13", "5.9"))}
for q, (single, dist) in NESD.items():
    for setup, vals in ((NS, single), (ND, dist)):
        for ph, v in zip(("burst1", "burst2", "baseline"), vals[:3]):
            C(f"NES-Dist {q} table", f"{setup} {ph} p50 / p95", v,
              lambda m, q=q, setup=setup, ph=ph: pq(setup, q, ph, m))
        C(f"NES-Dist {q} table", f"{setup} mean", vals[3], lambda m, q=q, setup=setup: f"{g(setup,q,'overall','mean'):.1f}")
C("NES-Dist Q1", "memory mean / peak (MiB), CPU mean", "1,072 / 1,296, 2,308",
  lambda m: f"{g(ND,'Q1','overall','mem_mean_mib'):,.0f} / {g(ND,'Q1','overall','mem_peak_mib'):,.0f}, "
            f"{g(ND,'Q1','overall','cpu_mean_m'):,.0f}")
C("NES-Dist Q1", "burst 2 p95 improvement (text: 202x, table: 203.5)", "203.5",
  lambda m: f"{ratio(g(NS,'Q1','burst2','p95',m), g(ND,'Q1','burst2','p95',m)):.1f}")
C("NES-Dist Q2", "CPU mean / peak, mem mean / peak", "2,256 / 5,394, 1,097 / 1,326",
  lambda m: f"{g(ND,'Q2','overall','cpu_mean_m'):,.0f} / {g(ND,'Q2','overall','cpu_peak_m'):,.0f}, "
            f"{g(ND,'Q2','overall','mem_mean_mib'):,.0f} / {g(ND,'Q2','overall','mem_peak_mib'):,.0f}")


def nums(s):
    return [float(x.replace(",", "")) for x in re.findall(r"-?\d[\d,]*\.?\d*", str(s))]


def decimals(tok):
    return len(tok.split(".")[1]) if "." in tok else 0


def match(chapter, current, slack=0.5):
    toks = re.findall(r"-?\d[\d,]*\.?\d*", str(chapter))
    b = nums(current)
    if not toks or len(b) < len(toks):
        return str(chapter).strip() == str(current).strip()
    return all(abs(float(t.replace(",", "")) - y) <= slack * 10 ** -decimals(t) + 1e-9 for t, y in zip(toks, b))


def fmt(v):
    if v is None:
        return "NA"
    if isinstance(v, float):
        return f"{v:,.2f}".rstrip("0").rstrip(".")
    return str(v)


out_rows, ok = [], 0
for sec, label, chapter, fn, tol in claims:
    try:
        cur = fn(SCHEDULE)
    except Exception as e:  # noqa: BLE001 -- report, don't hide
        cur = f"error: {type(e).__name__}"
    try:
        kaf = fn(BROKER)
    except Exception:  # noqa: BLE001
        kaf = None
    try:
        old = fn(SCHEDULE_META)
    except Exception:  # noqa: BLE001
        old = None
    if isinstance(chapter, (int, float)):
        good = isinstance(cur, float) and abs(cur - chapter) <= tol
        kgood = isinstance(kaf, float) and abs(kaf - chapter) <= tol
        ogood = isinstance(old, float) and abs(old - chapter) <= tol
        rnd = isinstance(cur, float) and abs(cur - chapter) <= 2 * tol
    else:
        good = match(chapter, fmt(cur))
        kgood = kaf is not None and match(chapter, fmt(kaf))
        ogood = old is not None and match(chapter, fmt(old))
        rnd = match(chapter, fmt(cur), slack=1.0)
    if good:
        ok += 1
        continue
    status = "method switch" if (kgood or ogood) else ("rounding" if rnd else "DIFFERS")
    out_rows.append((sec, label, chapter, fmt(cur),
                     fmt(old) if fmt(old) != fmt(cur) else "(same)",
                     fmt(kaf) if fmt(kaf) != fmt(cur) else "(same)", status))

print("# Current chapter vs comparisons/data\n")
print("Chapter values were copied from the text pasted on 2026-11-17 (`thesis_diff.py` lists every "
      "claim checked). *current* = the single phase definition now used everywhere: generator "
      "schedule, records assigned by datagenTimestamp, **t = 0 at the run's first generated record**. "
      "*old anchor* = the same schedule with t = 0 at production_start_epoch (4-6 s late; used until "
      "2026-11-18). *Kafka* = the Kafka-measured burst windows. **method switch**: matches a "
      "reference variant only, must be updated. **rounding**: off by one in the last printed digit. "
      "**DIFFERS**: matches none.\n")
print(f"{ok} of {len(claims)} checked claims match the current values; the {len(out_rows)} below do not.\n")
for status in ("DIFFERS", "rounding", "method switch"):
    sel = [r for r in out_rows if r[6] == status]
    if not sel:
        continue
    print(f"## {status} ({len(sel)})\n")
    print("| section | claim | chapter | current | old anchor | Kafka |")
    print("|---|---|---|---|---|---|")
    for sec, label, chapter, cur, old, kaf, _ in sel:
        print(f"| {sec} | {label} | {chapter} | {cur} | {old} | {kaf} |")
    print()

print("## F-Auto outages per query, two definitions\n")
print("*Restart* = operator `Suspended` event -> `... to RUNNING` event (when the event is missing, "
      "the REST poller's first RUNNING). *No sink output* = consecutive sink receive times more "
      "than 2 s apart (the gap rule of coverage()), from the last record before the gap to the first "
      "after it. Seconds after t = 0 (the first generated record); sink gaps under 10 s are omitted.\n")
print("| query | restarts (duration s) | no sink output (duration s) | sink output span |")
print("|---|---|---|---|")
for q in Q:
    r = ", ".join(f"{s:.0f}-{e:.0f} ({e - s:.0f})" for s, e in tl[f"{FA}|{q}"]["restarts"])
    gp = ", ".join(f"{s:.0f}-{e:.0f} ({e - s:.0f})" for s, e in tl[f"{FA}|{q}"]["sink_gaps"] if e - s >= 10)
    first, last = tl[f"{FA}|{q}"]["sink_first_last"]
    print(f"| {q} | {r} | {gp or '-'} | {first:.0f}-{last:.0f} |")

print()
print("## Latency recovery in the chapter\n")
print("Searched the pasted chapter for every use of \"recover\" (and return / settle / normal). "
      "**No number in the chapter is a latency recovery time** (`latency_recovery_s`, p95 back to "
      "1.5x steady p95). Every recovery value is BACKLOG recovery (`recovery_s`: seconds from the "
      "burst end until pendingRecords falls to 10% of the burst's peak). The places, with the claim "
      "id used above:\n")
print("| chapter place | text | metric | checked above as |")
print("|---|---|---|---|")
for place, text, metric, cid in [
    ("F-Static Q1, latency paragraph", "\"steady state, not baseline, since it includes recovery time\"",
     "none (definition of steady)", "-"),
    ("F-Static Q1, backlog paragraph", "\"recovers and clears the backlog ... 22 and 5 seconds\"", "backlog", "F-Static Q1 backlog recovery"),
    ("F-Static Q1, closing", "\"can still recover rapidly (~22 seconds)\"", "backlog", "F-Static Q1 backlog recovery"),
    ("F-Static Q2", "avg recovery 3.9 vs 13.8 s", "backlog", "F-Static Q2 avg recovery"),
    ("F-Static Q3, steady paragraph", "\"backlog recovery takes longer: 86 seconds\"", "backlog", "F-Static Q3 backlog recovery"),
    ("F-Static Q3, backlog paragraph", "\"falls to 10% of its peak ... 88 and 84 seconds\"", "backlog", "F-Static Q3 backlog recovery"),
    ("F-Static Q3, CPU paragraph", "\"peak during the backlog recovery after the second burst\"", "none (time reference)", "-"),
    ("F-Static Q4/Q5", "\"3 and 2 seconds to recover ... Q4 7 and 9\"", "backlog", "F-Static Q4/Q5 recovery"),
    ("F-Static conclusion", "\"The backlog recovers within seconds\" / range 5-12 s", "backlog", "F-Static conclusion recovery range"),
    ("F-Static conclusion", "\"latency ... decreases when it recovers\"", "qualitative, backlog", "-"),
    ("F-Static summary table", "Burst 1/2 backlog: peak/recovery rows", "backlog", "F-Static summary table"),
    ("F-Auto Q1", "\"After that, the system was draining the backlog\"", "qualitative, backlog", "-"),
    ("F-Auto Q5", "\"recovers ... 12 seconds\", \"recovering in 95 seconds\"", "backlog", "F-Auto Q5 backlog"),
]:
    print(f"| {place} | {text} | {metric} | {cid} |")
print("\nNES-Single and NES-Dist sections use no recovery time at all (no backlog metric exists for "
      "them). If latency recovery was meant to be removed, there is nothing to remove; if backlog "
      "recovery should go, the rows above marked *backlog* are the complete list.")
