# Pairwise comparisons for the evaluation chapter

To regenerate (about 4 minutes, then seconds):

    venv/bin/python3 comparisons/extract_metrics.py --jobs 20   # -> data/
    venv/bin/python3 comparisons/render_comparisons.py           # -> figures/, tables/
    venv/bin/python3 comparisons/thesis_diff.py > comparisons/thesis_diff.md
    venv/bin/python3 comparisons/numbers_for_text.py > comparisons/numbers_for_text.md

Investigations (need the dataset copies; each takes 2-10 minutes):

    venv/bin/python3 comparisons/investigations/dataset_cache.py DATASET_DIR
    for s in anchor_check nes_dist_losses fauto_q3_split kafka_ingestion; do
        venv/bin/python3 comparisons/investigations/$s.py DATASET_DIR > comparisons/investigations/$s.md
    done
    venv/bin/python3 comparisons/investigations/nes_backlog.py DATASET_DIR > comparisons/investigations/nes_backlog.md
    # numbers_for_text.py appends nes_backlog.md as "## NES backlog": rerun it afterwards

Nothing outside `comparisons/` is written. Every number in the figures and in the table comes from
`data/metrics.csv`. `thesis_diff.py` holds the chapter's values (copied by hand from the text pasted on
2026-11-17), because those are what it checks.

## Run directories used

| setup | directory (as resolved) | queries |
|---|---|---|
| F-Static | `luftdaten-flink/benchmark_results/F-Static` = `..._auto_off_..._fixedkeys_q3wm_20260902_175109` | Q1/Q2 from 2026-09-02 (cf29e40); Q3-Q5 from the 2026-10-28 watermark-fix rerun (65ceaf7) |
| F-Auto | `luftdaten-flink/benchmark_results/F-Auto` = `..._auto_on_..._fixedkeys_q3wm_20260828_004129` | Q1/Q2 from 2026-08-28 (c6fe88a); Q3-Q5 from the 2026-10-28 rerun (16a8cf3) |
| NES-Single | `NebulaStreamBenchmarking/benchmark_results/NES-Single` = `datarate_..._20260827_224839` | as in its SUITE_MANIFEST (Q2 rerun 2026-09-29, Q3 2026-08-27, Q4 2026-09-03) |
| NES-Single (memory only, Q3/Q5) | `NES-Single_fresh-worker_Q3-Q5` = `..._workerrestart_20260909_145115` | fresh-worker memory |
| NES-Dist | `NebulaStreamBenchmarking/benchmark_results/NES-Dist` = `NES-Dist_cold_worker_rerun_20261013_104038` | all five |

The 20260801 suites are not used. The per-query paths are in `data/runs_used.tsv`.

## Phase definition: one for all setups and all pairs

Every record is assigned to a phase by its **production time**, its datagenTimestamp (= recv − latency),
against the generator's configured schedule: `datagen_schedule_phases()` → `burst_windows()` in
analyze_all_results.py. This is the method NES-Dist always used (`NES-Dist/analyze_per_burst.py`).

The schedule, from each run's `run_metadata` (`datagen`), identical in all 20 runs:

| | value |
|---|---|
| period | 300 s (`period_ms` 300000), 2 periods (`duration_seconds` 600) |
| burst | first 90 s of each period (`burst_distribution` 0.3) carrying 70% of the period's records (`burst_fraction` 0.7) → **burst 1 = [0, 90) s, burst 2 = [300, 390) s** |
| baseline | [90, 300) s and [390, 600) s, carrying the remaining 30% |
| rates | Flink / NES-Single: 15,132,506 records per period → mean 50,442/s, burst 117,698/s (2.33× mean), baseline 21,618/s. NES-Dist: 3 × 5,040,000 per period → mean 50,400/s, burst 117,600/s, baseline 21,600/s |
| spread | even inside each phase (DATAGEN_SPREAD_BASELINE=1): a two-level step, no silent tail |
| threshold | **none.** The schedule is ground truth from config. The 1.5× / 0.2× design-mean thresholds belong only to the Kafka-measured variant below. `burst_windows()` drops bursts shorter than 20 s, which never applies to 90 s bursts. |
| steady | `steady_state_latency()`: baseline-produced records at least 30 s after a burst end |
| baseline | all baseline-produced records, both intervals merged (what the chapter's NES-Dist tables call "baseline") |
| anchor (t = 0) | **the run's first generated record**: the smallest datagenTimestamp in its sink output. Every relative time in `data/` (windows, restarts, sink gaps, backlog peaks, timelines) is measured from it. See below. |

`metrics.csv` keeps two reference variants as rows with `primary=False`:
- `datagen_schedule, t0 = production_start_epoch (superseded)` is the anchor used until 2026-11-18.
- `kafka_log_end_offset (classify_phases)` is the Kafka-measured method used before that for F-Static, F-Auto and NES-Single.

Filter on `primary == True` for the thesis numbers.

### Anchor: t = 0 at the first generated record (since 2026-11-18)

Evidence is in `investigations/anchor_check.md`:
- **The first output is dataset row 0.** In every Q1 run the first output is the input row with index 0, the first row datagen sends. Q1 and Q2 outputs identify their input row, so this can be checked.
- **The schedule lines up at the boundaries.** With t = 0 there, every phase boundary (90, 300, 390, 600 s) lies within 0.03 s of the schedule. That is the median of datagenTimestamp − t0 − schedule_time(row) over the rows due at each boundary.
- **The generator is not evenly paced inside a burst.** It runs up to 8.5 s ahead of an even spread around 30–45 s into each burst and is back on schedule at the burst end. The boundaries are exact, so phase membership is unaffected. The intra-burst rate is not flat, though: the "117,698 rec/s" in the table above is the burst mean.
- **The old anchor was late.** `production_start_epoch` is stamped by `run.sh` (lines 637–652) with `date +%s`, an integer second, when its 2 s offset poll first sees a record. In every run that is 4.3–5.5 s after the first record.

## Other definitions (all from analyze_all_results.py)

- **burst1/burst2**: records produced in `[start, end)` of that burst window.
- **overall**: the whole latency file. **output_tuples** = valid sink lines (`load_latency` rejects torn lines).
- **CPU/memory**: `load_resources()`, summed over the engine pods per poll (Flink JM+TMs, NES workers). Bridges are excluded. Reported on the `overall` rows.
- **backlog_peak / recovery_s**: `backlog_by_burst()` on pendingRecords, i.e. the peak over the burst plus its drain, and the seconds from the burst END (90 / 390 s after the first generated record) until the backlog falls to 10% of that peak.
- **latency_recovery_s**: `latency_recovery()`, the time until p95 is back to 1.5× the steady-state p95 (5 s bins). Kept in the CSV for completeness. The chapter does not use it (see `thesis_diff.md`), and `numbers_for_text.md` does not quote it.

## Backlog rules

- Flink: pendingRecords only. Polls that did not sum every source subtask are dropped (none of the non-NA values were).
- `backlog_lower_bound = True` when:
  - an F-Auto restart overlaps the burst-plus-drain window (pendingRecords is NA during the restart), or
  - pendingRecords was first reported after the burst started. It appears 44–47 s into every Flink run, so every burst-1 backlog is a lower bound.
- F-Auto Q1/Q2: NA (incomplete pendingRecords, poller bug). NES-Single: NA (only bridge consumer lag exists). NES-Dist: NA (no Kafka).

## F-Auto outage intervals

`data/timelines.json` holds two definitions per query. `thesis_diff.md` tabulates them.
- `restarts`: operator `Suspended` → `... to RUNNING`, as in the existing overlay figures.
- `sink_gaps`: sink receive times more than 2 s apart (the gap rule of `coverage()`).

## Outputs

- `data/metrics.csv`: tidy table with 275 rows. The columns `primary` and `phase_method` say which phase definition each row uses.
- `figures/pair{A,B,C}_*_bars.pdf`: p50 / p95 per phase (one shared log y within a figure), plus engine CPU mean (bar) and peak (tick). No title line in the figure; it goes in the caption.
- `figures/pair{A,B,C}_*_timeline.pdf`: A Q4, B Q1, C Q3. p50/p95 by production time, schedule bursts shaded, F-Auto restarts hatched. Cropped to the last output.
- `tables/summary_table.tex`: booktabs, all four setups × five queries. Needs `\usepackage{booktabs}`.
- `thesis_diff.md`: the current chapter checked against the CSV, with each claim evaluated under the current definition and both reference variants. It also lists every place the chapter uses a recovery time.
- `numbers_for_text.md`: the values to quote, per pair and query.
- `investigations/`: output-count, anchor, ingestion and loss analyses (`FINDINGS.md` is the summary). They read copies of the generator input files (`dataset_cache.py DATASET_DIR`) taken with `docker cp` from the stopped minikube node; those copies are not in the repo.
- Setup colours, fixed in every figure: F-Static blue, F-Auto orange, NES-Single green with `////` hatching, NES-Dist dark green with `\\\\` hatching.

Suggested caption content for the bar figures: "Latency per phase by production time; burst/baseline from the generator schedule (burst 1 = 0–90 s, burst 2 = 300–390 s); steady = baseline records ≥30 s after a burst."
