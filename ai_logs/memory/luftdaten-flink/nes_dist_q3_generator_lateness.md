---
name: nes-dist-q3-generator-lateness
description: "NES-Dist Q3 burst 1 — generators 2/3 fell behind schedule up to 1.8 s (TCP backpressure), hidden from measured latency; all other NES-Dist runs on schedule; bridge lag in NES-Single tiny"
metadata:
  node_type: memory
  type: project
  originSessionId: 651c6ca9-154e-494d-83cf-7a85153b9dae
  modified: 2026-11-23T18:59:57.552Z
---

Found 2026-11-23 by `comparisons/investigations/nes_backlog.py` (output in `nes_backlog.md`, appended to `numbers_for_text.md` as "## NES backlog").

- NES-Dist generators stamp datagenTimestamp right before a blocking TCP write and pace on an absolute schedule, so TCP backpressure shows up as the generator sending late. That wait is NOT in the measured latency.
- In Q3 burst 1, generator 3 (→ worker-3) was up to 1.8 s late at 2–23 s into the burst, and generator 2 up to 0.5 s at 4–7 s. Generator 1 (worker-1, which does the merge) stayed on schedule.
- Every other query/generator stayed within ~35 ms, Q3 burst 2 included. This bears on the "unexplained" Q3 burst-1/burst-2 asymmetry: burst-1 latency is understated. The cause is not established.
- Method:
  - per generator via the row index (Q1/Q2), or by joining on the window averages (Q3–Q5, unique keys only);
  - the expected window counts equal outputs + known losses exactly.
- The "generator runs 8.5 s ahead mid-burst" in anchor_check.md is the generator's programmed schedule (even_split gives 3 rec/slot for the first 30 s of a burst, then 2), not a pacing error.
- NES-Single bridge consumer lag peaks are only 4–20k records (≤0.17 s of burst input). Polled every ~9 s; recovery times are noise. The bridges kept up, so any backlog sits in the TCP buffers or the NES engine. The NES buffer-pool default is unknown: the image is only in the stopped minikube.

**Why:** changes how the NES-Dist Q3 tail can be described, and what "NES backlog" can mean in the thesis.
**How to apply:** don't cite the NES-Dist Q3 burst-1 latency as complete; don't describe the NES-Single bridge lag as the engine backlog. Related: [[nes-flink-query-parity]], [[kafka-bridge-architecture]], [[thesis-text-revision]].
