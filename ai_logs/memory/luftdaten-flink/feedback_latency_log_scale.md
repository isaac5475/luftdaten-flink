---
name: feedback-latency-log-scale
description: Always plot latency on a log-scale y-axis in latency reports/plots
metadata: 
  node_type: memory
  type: feedback
  originSessionId: e87c5b2b-cc32-48fd-a342-1107616ddc8c
  modified: 2026-08-21T17:42:17.197Z
---

Murat wants latency plotted on a **logarithmic y-axis** whenever generating a latency report/plot, not linear.

**Why:** Latency distributions in this benchmark are heavy-tailed (p50 often tens of ms, tails/outliers into the seconds), so a linear axis compresses the interesting low-latency detail into a thin band near zero. Log scale makes both the steady-state latency and the tail spikes readable on the same plot.

**How to apply:** Any script/artifact that plots end-to-end latency (ms) over time should call `ax.set_yscale("log")` on the latency axis and label it "Latency (ms, log scale)". Already applied to:
- `latency-plotter.py` (main latency axis; the percentile-mapped twin axis also set to log so its ticks stay aligned)
- `plot_benchmark_timeline.py` (panel 7, the latency subplot)

Apply the same when building new latency plots (e.g. one-off Artifact charts) — see [[thesis_overview]] and [[benchmark_harness_fixes_2026_07_30]] for report context.
