# Investigations (2026-11-17, revised 2026-11-18)

All scripts are read-only with respect to run data. They read copies of the generator input files
(`docker cp` from the stopped minikube node; cached with `dataset_cache.py DATASET_DIR`). Evidence
files, all next to this one:

| file | question |
|---|---|
| `anchor_check.md` | Is the first datagenTimestamp the first generated record? Does the generator follow its schedule? |
| `nes_dist_losses.md` | NES-Dist tuples lost on its own path: how many, in which phase, never emitted or emitted after the harness stopped? |
| `fauto_q3_split.md` | F-Auto Q3 windows never emitted: still in Kafka vs read but never emitted |
| `kafka_ingestion.md` | Datagen-due records vs topic log-end offsets, 15 Kafka runs |
| `output_counts.md`, `q3_counts.md` | First pass (2026-11-17): NES-Dist vs NES-Single totals; F-Static Q3 deficit |

## 0. Anchor and generator pacing (`anchor_check.md`)

- **The first output is the first generated record.** In every Q1/Q2 run, it is dataset row 0–8, due within 0.2 ms of t = 0. Hence t = 0 = the smallest datagenTimestamp. `production_start_epoch` is 3.5–5.9 s later in all 20 runs.
- **Burst boundaries are exact.** With that anchor, rows due at 90, 300, 390 and 600 s carry datagenTimestamps within 0.03 s of the schedule. This holds in every run and every NES-Dist generator.
- **The rate inside a burst is not flat.** The generator runs ahead of an even spread, by up to 8.5 s around 30–45 s into each burst (and again in burst 2). It is back on schedule at the burst end. The profile is identical in all runs, so it comes from the generator, not the engine. Phase membership is unaffected; the "117,698 rec/s" burst rate is a mean.

## 1. NES-Dist lost tuples (`nes_dist_losses.md`)

The run-configuration part is unchanged from `output_counts.md`: the 25,012 rows never sent, i.e. 3 × 5,040,000 < 15,132,506 per period. The rest:

| query | lost on NES-Dist's path | phase |
|---|---|---|
| Q1 | 5,578 | all due in the last 2.3 s of the run (597.7–600.0 s) |
| Q2 | 11,707 | all due in the last 1.8 s (598.2–600.0 s) |
| Q3 | 45,202 windows | ≥ 590 s (45,007 of them) |
| Q4 | 468 windows | ≥ 590 s |
| Q5 | 73 windows | ≥ 590 s |

- **Q1/Q2: the count is exact, by tuple.** Unique keys are matched to their dataset rows. Q1: 4,247 unique + 1,331 ambiguous; Q2: 6,067 + 5,640. **No unique-key tuple is missing from burst 1, baseline 1, burst 2 or baseline 2.** The 663 / 2,117 "burst" losses in `output_counts.md` were an artifact of assigning ambiguous keys to their first occurrence. Every missing unique-key tuple was due *after* the last delivered tuple of its own generator.
- **Each generator's stream stops ~2 s early, while it is still due to produce.** Generator clocks are measured on delivered tuples in baseline, to ±5 ms. Last delivered tuple per generator vs that generator's schedule end:
  - Q1: 597.91 / 597.91 / 597.72 s vs 600.02 / 600.01 / 599.99 s
  - Q2: 598.41 / 598.21 / 598.64 s vs 600.03 / 600.00 / 599.99 s
- **Workers 2 and 3 closed their channel to the sink worker 0.1 s after their last delivered tuple.** The worker logs show "Channel Closed by software" (sender) / "by other side" (worker 1) at 598.03 / 597.82 s for Q1 and 598.35 / 598.76 s for Q2. That is 1.2–2.2 s before their generators' schedule end. Q3–Q5 show the same 597.8–598.8 s.
- **(b) "emitted after the harness stopped" is ruled out by timestamps.**
  - In every NES-Dist query the last sink receive is at 598.0–598.7 s. The harness stopped 150–279 s later (`end_epoch`), after the rtracker log had been unchanged for ≥ 45 s.
  - NES-Single's end-of-stream window flush (Q3–Q5: 1,559 / 537 / 133 windows) arrives 60.5–61.2 s after the stream ends. NES-Dist shows no such flush in its 150+ s of silence, and none is needed: its window losses are the same final ~2 s of input.
- **So: (a) never emitted.** The records due in each generator's final ~2 s never reached the sink, and the upstream channels were closed before those records were due.
- **What cannot be told apart.** Did the generator stop sending early, or did the NES source drop records after the generator closed? The NES-Dist datagen logs are empty ("too many open files"), so no generator-side count exists. The channel close at ~598 s means the NES source saw end-of-stream there. That fits the generator closing its TCP connection ~2 s before its schedule end. It is not proven.

## 2. NES-Single Q3 vs F-Static Q3 (+28,991): unchanged

- **Start-up late records.** 28,487 windows are lost in the first 5 s, from `withIdleness(10 s)`. Code-derived: nothing polls `numLateRecordsDropped`.
- **Final windows that never fire.** 514 windows, because the source is unbounded. See `q3_counts.md`.

## 3. F-Auto Q3 (`fauto_q3_split.md`): REVISES the 2026-11-17 decomposition

**Method.** Every expected window (sensor × event minute) is placed at the actual production time of its last record, using the measured generator pacing. F-Auto's distinct emitted windows are counted per 0.5 s bin.
- Duplicates are removed on (datagenTimestamp ms, value).
- Datagen stamps whole batches with one millisecond, so that key collides. The collision rate per bin is taken from NES-Single, which emits each window once.
- **Control.** The same method gives F-Static 96k missing vs the known 32k, and 64k "duplicates" vs 0. So the F-Auto numbers carry about ±65k.

**Result:**

| | windows |
|---|---|
| expected (rows sent) | 26,512,249 |
| emitted at least once (est.) | 21.83M |
| **never emitted** | **≈ 4.68M** |
| duplicate sink lines | ≈ 4.01M (25,842,190 lines in total) |

The 2026-11-17 figures (2.54M unprocessed, 1.88M duplicates) assumed nothing was missing before the last output (465.7 s). That assumption is wrong.

**(a) Still in Kafka at the end: 2,390,453 records, exact.** Source: the final per-partition committed offsets, equal to `final_consumer_lag`.
- The job had been suspended for its fifth rescale since 18:01:42 and was still CREATED at the run end. So nothing was reading, and the committed offsets are the restore point.
- Partitions 4 and 7 were fully read. The other six were committed only up to records produced at 380–541 s.
- About **2.02M** of the never-emitted windows lie on those unread partition tails, weighting by each partition's share of production.

**Read and committed, but never emitted: about 2.66M windows**, in two groups.
- **0.70M produced before 380 s.** At the last checkpoint every partition was past 380 s, so the watermark had passed these windows; they were never emitted. They sit in two places:
  - **89k in the first 10 s.** This is the same start-up effect as F-Static's 27.6k, three times larger.
  - **≈ 0.58M at 320–380 s**, just before the third restart (389–480 s). F-Static loses 26k in the same interval.
- **1.96M produced after 380 s** on partitions that were read and committed. The slowest committed partition was at 380 s, so the watermark (minimum over splits) was held there. These windows were in checkpointed state, not yet fired. Whether any of them were also dropped as late cannot be separated.

**Is (b), "dropped as late after a restore", measured?** Only partly.
- **Measured:** about 0.70M windows (± 65k) whose records were read and committed and whose windows were passed by the watermark, yet never reached the sink.
- **Not measurable from the archived data:** whether that is late-record dropping or window state lost in a rescale.
  - `numLateRecordsDropped` was never polled. `utils/flink_metrics_poll.py` polls only numRecordsIn/OutPerSecond, pendingRecords, backpressure, busy time and checkpoints.
  - No TaskManager logs are archived.
  - The start-up part matches the `withIdleness` mechanism (code-derived). The 320–380 s part sits right before a restore, which fits late drops after a restore, but it is not proven.

## 4. Kafka ingestion (`kafka_ingestion.md`)

- **Every Kafka-based run lands 2,545–4,496 records (0.008–0.015%) short** of the 30,265,012 due.
- **The generator's own sent count was never recorded.** Every datagen log ends with the clean-exit line ("exiting datagen_shared", printed after `rd_kafka_flush`) and has no produce-error line.
- **The missing records are the last fraction of a second of the schedule.** Located through Q1/Q2 outputs:
  - F-Static / F-Auto Q1: 2,585 / 2,439 tuples, all due at 599.8–600.0 s.
  - NES-Single Q1/Q2: 1,762 / 165 tuples, due at 599.6–600.0 s.
  - Inside a run, at most 7 rows per run are unaccounted for.
- **Apparent mid-run "missing" Flink tuples are not losses.** They are rows with a third decimal of 5, printed by Flink with HALF_UP rounding (14.545 → 14.55). An equal number of Flink output lines match no row under half-even rounding.
- **NES-Single shares this loss on its own input.** The ~3–4k records never reached its topic either, so this, not the bridge, is its whole deficit vs the dataset.
