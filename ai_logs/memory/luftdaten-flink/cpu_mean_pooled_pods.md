---
name: cpu-mean-pooled-pods
description: "analyze_all_results.py \"engine cpu mean\" pools JM+TM per-pod samples -> Flink CPU means ~halved; peak is single-pod max, not sum"
metadata:
  node_type: memory
  type: project
  originSessionId: 651c6ca9-154e-494d-83cf-7a85153b9dae
  modified: 2026-10-31T15:32:45.427Z
---

Found 2026-10-31. `load_resources()` (analyze_all_results.py ~L858) takes `fmean` over every
per-pod CPU row matching `luftdaten-job*`, so JobManager (~100m) and TaskManager samples are
pooled into ONE mean, and `max` is the single-pod max. Reported "engine cpu mean" for Flink
is ~ (TM+JM)/2, roughly HALF the TaskManager's real mean. F-Static Q3: report 1,070m vs TM
2,047m (sum 2,132m); Q1 748 vs TM 1,414. F-Auto (multiple TMs) worse: Q3 peak report 3,994
vs per-timestamp sum 7,533. NES-Single has one worker pod (unaffected); NES-Dist has four
nebula-worker* pods (one idle ~13m), so its pooled mean was ~4x low (Q3 602 -> 2,343). Ratios between Flink queries roughly hold.

Murat's decision 2026-10-31: thesis text cites ONLY engine CPU (sum over engine pods, the
top line of each query in the report), not TaskManager-only -- also the like-for-like metric
vs NES-Dist's summed workers. Check his text uses engine sums for both sides of any ratio.

**Why:** Murat cited "TaskManager uses 1,070m" in the thesis; the number means nothing physical.
**How to apply:** flag every CPU mean in thesis text written before 2026-10-31. FIXED 2026-10-31: load_resources sums per timestamp + per_role breakdown; reports regenerated for F-Static, F-Auto (_v2), NES-Dist, NES-Single (new _v2 files, its markdown report untouched); old ones in _superseded/*_analysis_pre-cpufix_20261031, MANIFEST.sha256 updated. Any CPU number in thesis text written before this date is wrong (NES-Dist ~4x low). Related:
[[thesis-runs]], [[feedback-thesis-writing]].
