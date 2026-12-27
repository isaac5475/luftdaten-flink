#!/usr/bin/env python3
"""Q3 output count over production time: F-Static and F-Auto against NES-Single.

    venv/bin/python3 comparisons/investigations/q3_counts.py > comparisons/investigations/q3_counts.md

NES-Single Q3 is within 3,470 windows (0.013%) of the dataset ground truth
(output_counts.md), so it serves as the reference curve. Each run's output is
placed on its OWN production clock: datagenTimestamp minus the run's first
datagenTimestamp (run_metadata production_start_epoch is stamped 4-6 s late
by run.sh's offset poll, and by a different amount in every run). Both systems
emit MAX(datagenTimestamp) of the window. Read-only.
"""
import gzip
import os
import sys

import numpy as np

FLINK = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
NES = os.path.join(os.path.dirname(FLINK), "NebulaStreamBenchmarking", "benchmark_results")
Q3 = "Q3TumblingWindowMapSPS30"
RUNS = {"NES-Single": os.path.join(NES, "NES-Single", Q3),
        "F-Static": os.path.join(FLINK, "benchmark_results", "F-Static", Q3),
        "F-Auto": os.path.join(FLINK, "benchmark_results", "F-Auto", Q3)}


def times(path):
    dg = []
    with gzip.open(os.path.join(path, "latency_output.log.gz"), "rt", errors="replace") as fh:
        for line in fh:
            try:
                v = int(line.rsplit(",", 2)[1])
            except (ValueError, IndexError):
                continue
            if 1_000_000_000_000 <= v < 10_000_000_000_000:
                dg.append(v)
    a = np.asarray(dg, dtype=np.int64)
    return (a - a.min()) / 1000.0


t = {k: times(v) for k, v in RUNS.items()}
edges = np.arange(0, 625, 5.0)
h = {k: np.histogram(v, edges)[0] for k, v in t.items()}
ref = h["NES-Single"]

print("# Q3 output count by production time, against NES-Single\n")
print(__doc__.split("\n\n", 1)[1].split("Read-only")[0].strip().replace("\n", " ") + "\n")
print("| run | total | − NES-Single |")
print("|---|---|---|")
for k in t:
    print(f"| {k} | {len(t[k]):,} | {len(t[k]) - len(t['NES-Single']):+,} |")

print("\n## Where the difference sits (cumulative output − cumulative NES-Single, every 30 s)\n")
print("| production time (s) | F-Static | F-Auto |")
print("|---|---|---|")
cs = {k: np.cumsum(v - ref) for k, v in h.items()}
for i in range(5, len(edges) - 1, 6):
    print(f"| {edges[i + 1]:.0f} | {cs['F-Static'][i]:+,} | {cs['F-Auto'][i]:+,} |")

print("\n## F-Static: 5 s bins where it differs from NES-Single by more than 2,000\n")
d = h["F-Static"] - ref
print("| bin (s) | NES-Single | F-Static | diff |")
print("|---|---|---|---|")
for i in np.nonzero(np.abs(d) > 2000)[0]:
    print(f"| {edges[i]:.0f}-{edges[i + 1]:.0f} | {ref[i]:,} | {h['F-Static'][i]:,} | {d[i]:+,} |")

last = t["F-Auto"].max()
after = int((t["NES-Single"] > last).sum())
print(f"\n## F-Auto decomposition\n")
print(f"- Last F-Auto output carries production time {last:.1f} s. NES-Single emitted **{after:,}** "
      "windows from records produced after that point: input F-Auto never processed (the backlog "
      "still undrained when the run ended).")
dup = len(t["F-Auto"]) - (len(t["NES-Single"]) - after)
print(f"- F-Auto output − (NES-Single output − never processed) = {len(t['F-Auto']):,} − "
      f"({len(t['NES-Single']):,} − {after:,}) = **{dup:+,}** windows emitted more than once "
      "(replay from the last checkpoint after each restart), net of any other loss.")
print(f"- So the net {len(t['F-Auto']) - len(t['F-Static']):+,} vs F-Static is NOT the undrained "
      f"backlog alone: about {-after:+,} unprocessed + {dup:+,} duplicates.")
