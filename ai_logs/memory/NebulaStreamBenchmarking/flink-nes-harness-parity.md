---
name: flink-nes-harness-parity
description: "The NES benchmark harness must stay a mirror of luftdaten-flink's; that repo is the reference"
metadata: 
  node_type: memory
  type: project
  originSessionId: 83be4fba-0f3a-417a-84d1-ce90bec05092
  modified: 2026-08-03T13:07:49.448Z
---

`/home/mzaydullin/luftdaten-flink` is the **reference implementation** of the
benchmarking process. Its `run.sh` / `run_all_queries.sh` were reviewed and
approved by the supervisor; the NebulaStream harness was rebuilt on 2026-08-01
to mirror them flag-for-flag and field-for-field.

Shared core, which must not drift:
- window = `datagen duration + DRAIN_MARGIN`, anchored at the **first record in
  Kafka**, ended by a **drain gate** (latency log stable 45s), never a fixed sleep
- preflights for dataset wrap (`expected_records` vs 30,265,013 rows) and silent
  tail (`1 - distribution - (1 - fraction)`)
- `records_produced` from Kafka end offsets reconciled against `expected_records`
- `--run-dir` / `--skip-infra` / `--skip-build`; suite flags `--isolate`,
  `--queries`, `--allow-dirty`, derived `--config-name`
- `INCOMPLETE` marker, gzipped latency log, `SUITE_MANIFEST.md` + `MANIFEST.sha256`
- identical `k8s/*DatagenConfig.yaml` `config.kafka.yaml` key and DatagenJob timings
- latency is **field 0**; `--isolate` scales the *other* system to zero

Legitimate differences only: NES has no operator/CRD (query goes in via
`nes-cli`, so no "wait for RUNNING" and no `flink_metrics_logging.sh`), and it
has the `kafka-tcp-bridge` StatefulSet, so lag aggregates over per-partition
groups `kafka-tcp-bridge-partition-N` instead of one group.

**Why:** the thesis compares the two systems directly, so a harness difference
would read as a system difference.

**How to apply:** before changing anything in the NES harness, diff it against
the flink file and change both, or record why it cannot be changed. Never patch
`infra/datagen_parallel` for one side — both repos check out the same commit.

**Drift found 2026-08-03:** the submodule got a real fix (`spread_even()` /
`spread_baseline_enabled()`, commit `934756f`, opt-in via `DATAGEN_SPREAD_BASELINE=1`)
that eliminates the silent tail described above — but it only got wired into
`luftdaten-flink/k8s/DatagenJob.yaml`'s `env:` block, not
`k8s/NebulaDatagenJob.yaml`'s. Both pin the same submodule commit, so the code
was present on the NES side the whole time; the container just never saw the
env var, silently fell back to the old `even_split()` behavior, and every NES
suite run before this date (including the one literally named
`..._DATAGEN_SPREAD_BASELINE=1_20260803_115606`, where that string was only a
`--config-name` label, never forwarded to the pod) still has the ~30% silent-tail
coverage problem despite believing it was fixed. Fixed by adding the identical
`DATAGEN_SPREAD_BASELINE=1` env entry to `k8s/NebulaDatagenJob.yaml`. Lesson:
env blocks in the two `*DatagenJob.yaml` files are exactly the kind of silent
drift point this memory warns about — diff them explicitly when the submodule
gains a new opt-in flag, don't assume a directory-name label proves a run flag
was live.

**2026-08-22: the NES side has DELIBERATELY diverged and is no longer a
mirror.** It now runs 3 workers over TCP with no Kafka, a sensor-partitioned
dataset and `data_rate` 5,040,000 (99.92% of the baseline load); the lag panel
and the Kafka poller are gone because there is no broker. The shared rule still
holds and was re-confirmed the hard way today: `infra/datagen_parallel` was NOT
patched, the partitioning is done outside it by `utils/split_dataset.sh`, and
the two `DatagenJob.yaml` env blocks were again the drift point (`DATAGEN_BIN`
and `DATAGEN_SPREAD_BASELINE` both regressed and were restored to match flink).
Any NES-vs-Flink comparison must now state the topology and load difference
rather than assume parity. See [[nes-3worker-distributed-topology]].

Related: [[nes-benchmark-results-invalid]], [[nes-3worker-distributed-topology]]
