---
name: pending-records-subtask-cache
description: F-Auto pendingRecords covers only source subtasks 0-1 after a source scale-up (poller caches metric ids forever) — under-reports backlog by ~2/N
metadata:
  node_type: memory
  type: project
  originSessionId: d1a61c30-90b0-41eb-939c-17dc515250cb
  modified: 2026-11-01T10:03:25.460Z
---

utils/flink_metrics_poll.py `resolve_pending_metric` caches the source vertex's pendingRecords metric ids the first time it finds them (job start, source parallelism 2 → ids `0.` and `1.`) and never re-resolves. After the autoscaler raises source parallelism to N, only subtasks 0-1 are summed, so `pending_records` in throughput_*.csv ≈ 2/N of the true backlog (verified 2026-10-12 on both F-Auto suites: first post-restart value / broker backlog = 0.20 for 2→8, 0.39-0.45 for 2→4; where source parallelism ≤2 the gap is plain catch-up at 73-108k rec/s). Archived F-Auto `.pending_metric_ids.json` show only two ids.

Same investigation established: F-Auto runs use upgradeMode last-state (archived config_snapshot), restores come from the latest completed checkpoint (checkpoint IDs continue across executions: chk-22 on disk for F-Auto Q5), and the committed group offset equals that checkpoint's offsets and stays constant through the restart — so broker lag during a restart = backlog at the restore point.

**Why:** any F-Auto backlog figure/peak-backlog number after a source scale-up is too low; F-Static and NES are unaffected (fixed parallelism).
**How to apply:** don't quote archived F-Auto pendingRecords after a scale-up as "true backlog"; use committed broker lag. Poller FIXED 2026-10-12 (re-resolves ids until they cover every subtask; writes NA unless complete; new `pending_subtasks` column "found/N" in throughput_*.csv). Timeline/overlay figures hide incomplete pendingRecords (legacy: inferred from .pending_metric_ids.json) and draw broker lag dashed there. analyze_all_results.py peak-backlog numbers for archived F-Auto runs are still from the partial values. The 2026-10-28 F-Auto Q3-Q5 reruns HAVE complete pendingRecords (every value 2/2 or 4/4); NA only for the first ~45 s, during restarts, and ~30 s after. But analyze_all_results still flags them "incomplete" and switches the WHOLE run to broker lag, which inflates burst-1 backlog (Q5: lag 4.02M vs pendingRecords 121k @47 s). For thesis text use pendingRecords outside restarts and broker lag only inside restarts (verified 2026-11-01). Related: [[benchmark-harness-fixes-2026-07-30]], [[flink-autoscaler-gotchas]].
