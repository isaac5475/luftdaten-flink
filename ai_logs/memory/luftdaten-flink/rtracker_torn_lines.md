---
name: rtracker-torn-lines
description: "rtracker's 16 writer threads occasionally splice one line into another; two bad lines in 26.5M destroyed a query's reported mean and max"
metadata:
  type: project
---

rtracker writes from 16 worker threads into one log, and two of them
occasionally interleave inside a single line, splicing one record's timestamp
into another's.

The NebulaStream Q3 log of suite `..._20260827_224839` contains exactly **two**
such lines in 26,508,791. Two samples cannot move a percentile — and they took
that query's reported **mean to -674,308,795 ms and its max to
1,787,851,116,610 ms**, an epoch printed as a latency. The multiquery logs were
worse: reported spans of 1.79e15 seconds.

**The obvious check does not work.** rtracker DERIVES the latency from the two
timestamps, so a spliced timestamp keeps `latency == recv - datagen` true. Both
bad lines pass it. What catches them is range-checking the timestamps
themselves: a millisecond epoch has 13 digits between 2001 and 2286, and the two
bad lines carry 17 and 8. Negative latencies go too — a sink cannot emit before
the generator produced.

Implemented in luftdaten-flink `24efa06` (first, insufficient attempt) and
`348ba51` (the working range check). Rejected lines are reported as an integrity
warning naming the count.

**The Flink logs of `..._20260902_175109` contain none** — 0 bad lines across all
five queries. The defect only appears at the output rates the NebulaStream runs
reach, which is why it survived until the Flink-side analysis was first pointed
at NES data. Any archived report showing an absurd mean or max predates the fix;
regenerate it.
