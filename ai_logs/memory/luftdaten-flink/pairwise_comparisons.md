---
name: pairwise-comparisons
description: comparisons/ folder (2026-11-17/18) — pairwise A/B/C; t0 = first generated record; generator front-loads bursts by up to 8.5 s; F-Auto Q3 ~4.68M windows never emitted; F-Auto outage 73-104 s
metadata:
  node_type: memory
  type: project
  originSessionId: d0924e24-2841-42ed-95df-dc7783aab5de
  modified: 2026-11-17T16:36:54.128Z
---

Built 2026-11-17 in luftdaten-flink/comparisons/ (extract_metrics.py -> data/metrics.csv, render_comparisons.py, thesis_diff.py). Pairs: A F-Static vs F-Auto, B F-Static vs NES-Single (Kafka-measured phases), C F-Auto vs NES-Dist (datagen schedule for both).

Findings worth remembering:
- Kafka-measured (classify_phases) burst 1 starts 8-25 s after production start in most Flink runs (lag poller needs full polls) -> early burst-1 records unclassified; F-Auto Q3 burst-1 n 5.25M (Kafka) vs 9.32M (schedule).
- pendingRecords first appears 44-47 s into every Flink run -> every burst-1 backlog peak is a lower bound.
- F-Auto outage (operator Suspended -> RUNNING) is 73-104 s during load; thesis 30-47 s counted only REST-unreachable polls (job CREATED ~30 s more).
- Thesis PDF Table 3 NES factors off by 10x (15/8 printed 19x); NES-Single Q2 numbers in the PDF don't match current data.
- Repo-root bachelor_thesis_experiments.pdf is an older draft (pre-watermark, pre-CPU-fix); Murat's current chapter may differ.

Related: [[thesis-runs]], [[thesis-text-revision]], [[pending-records-subtask-cache]].

Update 2026-11-17 (follow-up): schedule phases are now primary for all pairs. Kafka-measured rows and a first-record-anchored variant are kept (primary=False).
- production_start_epoch is stamped by run.sh's 2 s offset poll and lands 4.3-5.5 s after the first datagenTimestamp. With the first-record anchor, burst record counts agree across setups to within a few records. Switching the anchor is pending Murat's decision.
- NES-Dist output gap = rows never sent (3 x 5,040,000 < 15,132,506 per period: 25,012 tail rows of 2022-12-31) + NES-Dist end-of-run losses - NES-Single Kafka shortfall. Reconciles exactly for Q1-Q5.
- F-Static Q3 -28,991 vs NES-Single: 28,487 windows lost in the first 5 s (withIdleness(10s) start-up late records, code-derived) plus ~514 final windows that never fire.
- F-Auto Q3: ~2.54M windows never processed and ~1.88M duplicates.
- Details: comparisons/investigations/FINDINGS.md. Dataset copies (docker cp from the stopped minikube container) live in the session scratchpad only.

Update 2026-11-18: the anchor is now t0 = the first datagenTimestamp (primary), at Murat's request. production_start_epoch is kept as reference rows. See comparisons/investigations/FINDINGS.md.
- **Generator pacing inside a burst is NOT flat.** The generator runs up to 8.5 s ahead of an even spread ~30-45 s into each burst. Burst boundaries are exact to 0.03 s, and the profile is identical in every run. Matters for any per-second rate claim.
- **NES-Dist path losses are all in each generator's last ~2 s.** The upstream channels closed at ~598 s, and nothing arrived after the harness stopped. The 11-11-17 "burst losses" were an ambiguous-key artifact.
- **F-Auto Q3:** about 4.68M windows were never emitted and there are about 4.01M duplicates. 2,390,453 records were still in Kafka. About 0.70M read-and-committed windows were never emitted (late drop vs lost state is not separable: numLateRecordsDropped is never polled). This supersedes 2.54M / 1.88M.
- **Kafka ingestion:** every run is 2.5-4.5k records short. They are all due in the last 0.2-0.4 s. The datagen sent count is not logged.
- **Flink HALF_UP output rounding** makes key-matching against the dataset show phantom misses; compare unmatched output lines.
- The chapter uses no latency recovery; all its recovery numbers are backlog recovery. With pendingRecords polled every ~5.2 s, recoveries under ~5 s are poll noise.
