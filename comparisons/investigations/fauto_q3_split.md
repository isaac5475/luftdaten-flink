# F-Auto Q3: windows never emitted, split by cause

venv/bin/python3 comparisons/investigations/fauto_q3_split.py DATASET_DIR > comparisons/investigations/fauto_q3_split.md

Read-only. Measured inputs:
  * the dataset rows the generator sent -> every expected Q3 window (sensor x
    event minute) and the row index of its last record;
  * the generator's actual timing (datagenTimestamp vs row index, measured on
    F-Static Q1, whose outputs identify their input row; anchor_check.md shows the
    pacing is identical in every Flink run) -> production time of every window;
  * the F-Auto Q3 sink output: (datagenTimestamp ms, value) per window, where
    replayed duplicates repeat both exactly -> distinct windows emitted;
  * the per-partition kafka_lag polls (committed offset, log-end offset) ->
    the records still in Kafka at the end, and the production time at which each
    partition's committed position was written.
The same reconciliation is run on F-Static Q3 and NES-Single Q3 as a control.

Expected windows from the rows sent: 26,512,249.

## 1. Windows emitted at least once, per run (collision-corrected)

| run | sink lines | windows emitted ≥ once (est.) | duplicates (est.) | never emitted (est.) | of which produced in [0, 5) s | [5, 590) s | ≥ 590 s |
|---|---|---|---|---|---|---|---|
| F-Auto | 25,842,190 | 21,834,015 | 4,008,175 | 4,678,234 | 85,430 | 4,395,666 | 190,869 |
| F-Static | 26,479,787 | 26,415,758 | 64,029 | 96,491 | 22,686 | 63,619 | 3,916 |
| NES-Single | 26,508,773 | 26,508,773 | 0 | 3,476 | -5,755 | -485 | 3,446 |

Control: F-Static is known to miss 32,462 windows (28,487 of them in the first 5 s, q3_counts.md) and has no restarts, hence no duplicates; NES-Single is the reference itself (0 by construction). How close the F-Static row comes to that is the precision of the method.

## 2. Kafka at the end of the F-Auto run

Last lag poll 2026-10-28 18:02:37.687999964 UTC (825 s after t0). The job had been suspended for its fifth rescale since 18:01:42 and was still in CREATED when the run ended (18:02:48), so nothing was reading: the committed offsets are the restore point.

| partition | committed | log end | still in Kafka | committed position written at (s after t0) |
|---|---|---|---|---|
| 0 | 3,629,500 | 3,774,837 | 145,337 | 540.7 (poll bracket 537.4-546.1) |
| 1 | 3,168,133 | 3,812,104 | 643,971 | 380.1 (poll bracket 374.5-382.9) |
| 2 | 3,683,032 | 3,897,390 | 214,358 | 519.2 (poll bracket 511.7-520.3) |
| 3 | 3,243,091 | 3,753,691 | 510,600 | 402.2 (poll bracket 400.3-408.9) |
| 4 | 3,786,159 | 3,786,159 | 0 | fully read |
| 5 | 3,293,953 | 3,753,670 | 459,717 | 428.7 (poll bracket 426.0-434.4) |
| 6 | 3,341,397 | 3,757,867 | 416,470 | 444.0 (poll bracket 442.9-451.6) |
| 7 | 3,725,234 | 3,725,234 | 0 | fully read |
| **total** | | | **2,390,453** | |

run_metadata final_consumer_lag = 2,390,453; records in the topic (log end) = 30,260,952.

## 3. The split

- Windows expected: 26,512,249. Windows emitted at least once by F-Auto (est.): 21,834,015. Never emitted (est.): **4,678,234**. Sink lines 25,842,190, so **4,008,175 duplicates** (est.).
- Earliest committed position among the lagging partitions: 380.1 s. Last F-Auto output carries production time 465.7 s.

| production-time region | expected | distinct emitted | never emitted | of which on a partition not read past it (pending in Kafka) | rest (read and committed, never emitted) |
|---|---|---|---|---|---|
| A: before every lagging partition's committed position (t < 380.1 s) | 21,660,592 | 20,963,020 | 697,572 | 0 | 697,572 |
| B: between the committed positions and the last output | 2,300,657 | 869,793 | 1,430,864 | 418,330 | 1,012,534 |
| C: after the last output (t > 465.7 s) | 2,551,000 | 1,202 | 2,549,798 | 1,598,645 | 951,152 |
| total | 26,512,249 | 21,834,015 | 4,678,234 | 2,016,975 | 2,661,259 |

Region A, never emitted per 10 s of production time (F-Auto vs F-Static, same method):

| t (s) | F-Auto | F-Static |
|---|---|---|
| 0-10 | 88,993 | 27,594 |
| 10-20 | 1,324 | 6,369 |
| 20-30 | -1,435 | -2,532 |
| 30-40 | 8,895 | 8,561 |
| 40-50 | 3,068 | -240 |
| 50-60 | 1,836 | 2,474 |
| 60-70 | 865 | 871 |
| 70-80 | 3,779 | 4,333 |
| 80-90 | 619 | 483 |
| 90-100 | -83 | -119 |
| 100-110 | -35 | 59 |
| 110-120 | -9 | -18 |
| 120-130 | 15 | -14 |
| 130-140 | -33 | -23 |
| 140-150 | -11 | 61 |
| 150-160 | -130 | 2 |
| 160-170 | 28 | 58 |
| 170-180 | 21 | 35 |
| 180-190 | 14 | -2 |
| 190-200 | 46 | 26 |
| 200-210 | -9 | 4 |
| 210-220 | 70 | 4 |
| 220-230 | -22 | 14 |
| 230-240 | -23 | -17 |
| 240-250 | -35 | -2 |
| 250-260 | 46 | -19 |
| 260-270 | 51 | -19 |
| 270-280 | 11 | -11 |
| 280-290 | -55 | 14 |
| 290-300 | 3,105 | 3,217 |
| 300-310 | 4,201 | 5,352 |
| 310-320 | -5,338 | 783 |
| 320-330 | 24,350 | 1,226 |
| 330-340 | -11,328 | 10,837 |
| 340-350 | 28,273 | 2,183 |
| 350-360 | 178,443 | 3,193 |
| 360-370 | 185,060 | 8,453 |
| 370-380 | 176,737 | -104 |
