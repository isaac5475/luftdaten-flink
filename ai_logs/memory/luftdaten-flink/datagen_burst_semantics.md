---
name: datagen-burst-semantics
description: "Verified (source + live measurement) meaning of datagen's burst-pattern parameters, the realized load profile, and the silent-tail defect"
metadata:
  node_type: memory
  type: project
  originSessionId: 82478b60-b818-490f-af7d-8a00a3b1df43
  modified: 2026-07-30T21:17:04.201Z
---

datagen (supervisor-provided load generator, submodule `infra/datagen_parallel`, binary
`datagen_shared`). The table below was read out of `datagen_batch_shared.cpp` AND confirmed by
live Kafka-offset measurement on 2026-07-30. **The earlier version of this note had `fraction`
and `distribution` wrong** — it was derived from the doc comments of `handle_client_burst_period`,
which is DEAD CODE describing a different bucket formula than the live path uses.

| Parameter | Actual meaning (source + measurement) |
|---|---|
| data_rate | records per PERIOD, not per second. Mean rate = data_rate / (period/1000) |
| period | length of one burst→baseline cycle, ms |
| duration | total generation time, s — the timer starts AFTER the CSV load, not at pod start |
| fraction | share of the period's RECORDS placed inside the burst (0.7 = 70 % of records) |
| distribution | share of the PERIOD the burst occupies (0.3 = the first 30 % of the period) |
| chunk_size | **dead on the live path** — never read; the live path sets buckets = data_rate |

Live path: `main` → `run_shared_generator`. All eight `handle_client*` functions are unused.
One Kafka message per TUPLE. buckets = data_rate, tick = period/data_rate (19.824 µs standard).

**Realized profile per 300 s period at data_rate 15,132,506 / fraction 0.7 / distribution 0.3:**
30 s @ 151,332/s → 60 s @ 100,888/s → 90 s @ 50,444/s → **120 s @ 0/s**.

The silence is a defect: the non-burst records go through `even_split`, which puts its remainder
in the FIRST buckets, so 4.54 M records land one-per-bucket right after the burst and the last
6.05 M buckets get zero. In general the last `1 − distribution − (1 − fraction)` of every period
is silent whenever distribution < fraction. **This is why archived runs cover only ~479 s of a
"600 s" run — the last record is emitted at t≈480 s by construction, not by truncation.** Fixed
via `DATAGEN_SPREAD_BASELINE=1` (Bresenham spread; patch at
`infra/datagen_baseline_spread.patch`, enabled in `k8s/DatagenJob.yaml`; the generator's own
default is unchanged so pre-patch runs stay reproducible). Verified after patching: baseline a
sustained 43 k/s, burst peak 306 k/s, zero silent samples in 33.

Other verified properties: the Kafka publisher **re-stamps** every message at dequeue time, so
datagen's internal `std::queue` delay is excluded from measured latency (librdkafka's buffering
IS included); pacing uses an absolute `next += tick` deadline, so transient overruns self-correct
but sustained ones accumulate with no warning; the CSV load costs 9.1 s and 5,857 MB RSS for the
30,265,012-row / 3.77 GB file, inside the same Minikube node as the system under test.

Hard constraint: the generator walks the CSV circularly and event time comes from the dataset's
own timestamp column, so emitted records must stay ≤ 30,265,013 or event time jumps ~2 years
backwards mid-run and every windowed query silently drops everything after the wrap. run.sh now
preflights this. Also note the replay compresses event time by **105,120×** (2 years in 600 s),
so Q3's 1-minute window is 0.57 ms of wall clock — see [[dataset-sps30]].

**Why:** getting these wrong silently invalidates a run, and the dead code's comments actively
mislead (they already did once, in this very note).
**How to apply:** before designing or interpreting any run, check data_rate/period/duration
against this table, compute the expected silent fraction, and verify emitted ≤ dataset rows.
See [[empirical-findings]], [[benchmark-harness-fixes-2026-07-30]].
