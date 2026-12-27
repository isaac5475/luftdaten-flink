---
name: thesis-text-revision
description: "Progress of rewriting thesis results text after the 2026-10-28 watermark-fix reruns (which sections are reviewed, which are stale)"
metadata:
  node_type: memory
  type: project
  originSessionId: 651c6ca9-154e-494d-83cf-7a85153b9dae
  modified: 2026-11-01T19:59:58.716Z
---

State at end of 2026-10-31 session (Murat rewrites, I review against the reports):

- F-Static Q1, Q2, Q3, Q4+Q5: reviewed, numbers verified; Murat applied fixes (last minor items may remain).
- F-Auto intro + Q1, Q2, Q4: reviewed, essentially final.
- F-Auto Q3: old text described the PRE-FIX run (table at 83/229/383/570 s, "window scales independently"). Must be rewritten: new decisions 54 s src 2->8; 234 s src 8->4 + win 2->1; 384 s src 4->8 + win 1->4; 568 s src 8->4 + win 4->2; 765 s (post-load). CORRECTED 2026-11-01: by pendingRecords the backlog was ~0 (704) at 232 s, so the 234 s scale-down was NOT with undrained backlog (1.5M was broker-lag sawtooth); only the 568 s scale-down had 5.18M pending. Burst-2 peak ~12.3-12.5M around 456-490 s, never drained (2.4M lag at 821 s); net -2.4% output plausibly = unprocessed backlog at run end (unverified). Not yet resubmitted.
- F-Auto Q5: old text also pre-fix ("single window downscale between bursts"). New run mirrors Q4 (src 2->4 @100 s, win 2->1 @316 s hitting burst 2). Needs full rewrite; not yet resubmitted.
- Not started: NES-Single / NES-Dist sections, Flink-vs-NES comparison chapter -- all CPU numbers there predate the CPU fix ([[cpu-mean-pooled-pods]]), NES-Dist CPU ~4x low.

2026-11-01: Murat wants backlog on the same metric as F-Static (pendingRecords). For F-Auto Q3-Q5 reruns that is possible (see [[pending-records-subtask-cache]]); F-Auto Q4 text still cites broker lag (3.43M/132 s, 9.16M/78 s) and should switch: b1 131k@46 s ->0 by 67 s; b2 lag 8.98M@388 at restore, pending 8.26M@392 -> 0 by ~465 s. Q5: b1 121k@47 -> ~0 by 78 s; b2 lag 10.40M@390, pending 9.79M@397 -> 0 by 481 s. F-Auto Q1/Q2 are old runs: broker lag only.

NES-Single section (started 2026-11-01): Murat's DECISION -- do not report kafka-tcp-bridge CPU (bridges are harness-only, no broker at the real fog edge, unoptimised; stated in the testbed chapter). Don't re-raise; at most one threats sentence that Flink's engine CPU includes its Kafka connector. Per-burst NES-Single latency with Flink's Kafka-window method archived at NES-Single/latency_per_burst_broker.txt (his Q1/Q2 numbers match it). NES-Single memory: only Q1, Q4 fresh workers; Q3/Q5 from fresh-worker supplement; Q2 worker started at its 1,032 Mi peak (not attributable).

Recurring checks for his text: engine CPU only (sum); burst-1 backlog peak is a lower bound (pendingRecords appears ~45 s in); F-Auto backlog outside restarts is checkpoint sawtooth; F-Auto output counts include duplicates (net, so lower bound); "% of output records" not "% of time" for steady state.
Related: [[thesis-runs]], [[feedback-thesis-writing]], [[nes-flink-query-parity]].
