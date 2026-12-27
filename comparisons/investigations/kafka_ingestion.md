# Kafka ingestion: produced by datagen vs topic log-end offsets

venv/bin/python3 comparisons/investigations/kafka_ingestion.py DATASET_DIR > comparisons/investigations/kafka_ingestion.md

Read-only. Per Kafka-based run (F-Static, F-Auto, NES-Single; 15 runs):
  * expected_records: run_metadata datagen.expected_records (2 periods x
    data_rate_per_period = 30,265,012, the whole dataset once);
  * records_produced: run_metadata datagen.records_produced, which run.sh fills
    with topic_end_offsets() at the end of the run = sum of the log-end offsets
    of all 8 partitions of the topic, recreated empty for every run;
  * the generator's own sent count: NOT recorded. Its log has no counter, and no
    "Kafka produce error" line (the only error the producer loop prints).

| setup | query | datagen due (expected_records) | topic log-end sum (records_produced) | missing | missing % | final consumer lag | datagen log ends cleanly |
|---|---|---|---|---|---|---|---|
| F-Static | Q1 | 30,265,012 | 30,260,833 | 4,179 | 0.0138 | 0 | yes |
| F-Static | Q2 | 30,265,012 | 30,261,930 | 3,082 | 0.0102 | 0 | yes |
| F-Static | Q3 | 30,265,012 | 30,260,516 | 4,496 | 0.0149 | 0 | yes |
| F-Static | Q4 | 30,265,012 | 30,261,580 | 3,432 | 0.0113 | 0 | yes |
| F-Static | Q5 | 30,265,012 | 30,260,907 | 4,105 | 0.0136 | 0 | yes |
| F-Auto | Q1 | 30,265,012 | 30,261,124 | 3,888 | 0.0128 | 0 | yes |
| F-Auto | Q2 | 30,265,012 | 30,261,892 | 3,120 | 0.0103 | 0 | yes |
| F-Auto | Q3 | 30,265,012 | 30,260,952 | 4,060 | 0.0134 | 2,390,453 | yes |
| F-Auto | Q4 | 30,265,012 | 30,262,467 | 2,545 | 0.0084 | 0 | yes |
| F-Auto | Q5 | 30,265,012 | 30,261,709 | 3,303 | 0.0109 | 0 | yes |
| NES-Single | Q1 | 30,265,012 | 30,261,118 | 3,894 | 0.0129 | 689 | yes |
| NES-Single | Q2 | 30,265,012 | 30,261,801 | 3,211 | 0.0106 | 858 | yes |
| NES-Single | Q3 | 30,265,012 | 30,261,205 | 3,807 | 0.0126 | 980 | yes |
| NES-Single | Q4 | 30,265,012 | 30,262,272 | 2,740 | 0.0091 | 446 | yes |
| NES-Single | Q5 | 30,265,012 | 30,261,589 | 3,423 | 0.0113 | 563 | yes |

## Where the missing input rows sit (Q1/Q2 runs, rows matched by key)

A row is missing when the query's output for it never reached the sink; unique keys only, so the row index and its due time on the schedule are exact. Flink prints values with Java's HALF_UP rounding and this script rounds half-to-even, so for Flink some rows with a third decimal of 5 look missing while an equal number of output lines look unmatched; those are listed separately and are NOT losses (the two counts agree).

| run | expected output tuples − delivered | missing rows due in the last 0.5 s (599.5-600.0 s) | due from (s) | other 'missing' rows | output lines matching no row (format) |
|---|---|---|---|---|---|
| F-Static Q1 | 2,588 | 2,585 | 599.81 | 2,288 | 2,285 |
| F-Static Q2 | 202 | 151 | 599.86 | 643 | 636 |
| F-Auto Q1 | -273,704 | 2,439 | 599.82 | 2,288 | 2,285 |
| F-Auto Q2 | -567,590 | 154 | 599.86 | 643 | 644 |
| NES-Single Q1 | 2,489 | 1,762 | 599.60 | 0 | 0 |
| NES-Single Q2 | 227 | 165 | 599.69 | 0 | 0 |

Every real loss is a row due in the generator's final 0.2-0.4 s. Its count matches the topic shortfall above times the query's selectivity at the end of the dataset. Inside the run, 'other missing' exceeds the format-mismatch count by at most 7 rows per run. F-Auto's negative first column is its duplicates (replays after restarts).
