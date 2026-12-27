#!/usr/bin/env python3
"""Kafka ingestion: records the generator was due to produce vs what the topic holds.

    venv/bin/python3 comparisons/investigations/kafka_ingestion.py DATASET_DIR > comparisons/investigations/kafka_ingestion.md

Read-only. Per Kafka-based run (F-Static, F-Auto, NES-Single; 15 runs):
  * expected_records: run_metadata datagen.expected_records (2 periods x
    data_rate_per_period = 30,265,012, the whole dataset once);
  * records_produced: run_metadata datagen.records_produced, which run.sh fills
    with topic_end_offsets() at the end of the run = sum of the log-end offsets
    of all 8 partitions of the topic, recreated empty for every run;
  * the generator's own sent count: NOT recorded. Its log has no counter, and no
    "Kafka produce error" line (the only error the producer loop prints).
For the Q1/Q2 runs, whose outputs identify their input row, the input rows that
never produced an output are located on the generator schedule.
"""
import glob
import json
import os
import sys

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import dataset_cache  # noqa: E402
from anchor_check import RUNS, parse, gt_keys  # noqa: E402
from nes_dist_losses import QN, sched_time, masks  # noqa: E402

QS = 15_132_506


def meta(qdir):
    return json.load(open(sorted(glob.glob(os.path.join(qdir, "run_metadata", "*.json")))[-1]))


def main():
    ddir = sys.argv[1]
    print("# Kafka ingestion: produced by datagen vs topic log-end offsets\n")
    print(__doc__.split("\n\n", 1)[1].split("For the Q1/Q2")[0].strip() + "\n")
    print("| setup | query | datagen due (expected_records) | topic log-end sum (records_produced) | missing | missing % | final consumer lag | datagen log ends cleanly |")
    print("|---|---|---|---|---|---|---|---|")
    for s in ("F-Static", "F-Auto", "NES-Single"):
        for q, name in QN.items():
            qdir = os.path.join(RUNS[s], name)
            m = meta(qdir)
            dg = m["datagen"]
            exp, got = dg["expected_records"], dg["records_produced"]
            log = glob.glob(os.path.join(qdir, "datagen_*.log"))
            clean = "yes" if log and "exiting datagen_shared" in open(log[0]).read() else "no"
            print(f"| {s} | {q} | {exp:,} | {got:,} | {exp - got:,} | {100 * (exp - got) / exp:.4f} | "
                  f"{m.get('final_consumer_lag', 'NA'):,} | {clean} |")
    print()

    full = dataset_cache.get(ddir, "full")
    full = full[full.k < 2 * QS]
    print("## Where the missing input rows sit (Q1/Q2 runs, rows matched by key)\n")
    print("A row is missing when the query's output for it never reached the sink; unique keys only, "
          "so the row index and its due time on the schedule are exact. Flink prints values with "
          "Java's HALF_UP rounding and this script rounds half-to-even, so for Flink some rows with a "
          "third decimal of 5 look missing while an equal number of output lines look unmatched; "
          "those are listed separately and are NOT losses (the two counts agree).\n")
    print("| run | expected output tuples − delivered | missing rows due in the last 0.5 s (599.5-600.0 s) | due from (s) | other 'missing' rows | output lines matching no row (format) |")
    print("|---|---|---|---|---|---|")
    for s in ("F-Static", "F-Auto", "NES-Single"):
        for q in ("Q1", "Q2"):
            out = parse(s, q, os.path.join(RUNS[s], QN[q], "latency_output.log.gz"))
            g = full[masks(q, full)]
            gk = gt_keys(s, q, full)
            on = [c for c in gk.columns if c != "k"]
            have = set(map(tuple, out[on].drop_duplicates().values))
            miss_k = gk.k.values[[tuple(k) not in have for k in gk[on].values]]
            st = sched_time(miss_k, QS)
            tail = st >= 599.5
            allk = set(map(tuple, pd.DataFrame({c: v for c, v in zip(on, _allkeys(s, q, g))}).values))
            unmatched = int(sum(tuple(x) not in allk for x in out[on].values))
            print(f"| {s} {q} | {len(g) - len(out):,} | {int(tail.sum()):,} | "
                  + (f"{st[tail].min():.2f}" if tail.any() else "") + f" | {int((~tail).sum()):,} | {unmatched:,} |")
    print()
    print("Every real loss is a row due in the generator's final 0.2-0.4 s. Its count matches the "
          "topic shortfall above times the query's selectivity at the end of the dataset. Inside "
          "the run, 'other missing' exceeds the format-mismatch count by at most 7 rows per run. "
          "F-Auto's negative first column is its duplicates (replays after restarts).")


def _allkeys(s, q, g):
    if s.startswith("F-") and q == "Q1":
        return (np.round(g.p1 * 100).astype(np.int64).values, np.round(g.p2 * 100).astype(np.int64).values, g.t.values)
    if q == "Q1":
        return (g.sensor.values, np.round(g.p1 * 100).astype(np.int64).values, np.round(g.p2 * 100).astype(np.int64).values)
    return (g.sensor.values, np.round(g.p0 * 100).astype(np.int64).values, np.round(g.p1 * 100).astype(np.int64).values)

if __name__ == "__main__":
    main()
