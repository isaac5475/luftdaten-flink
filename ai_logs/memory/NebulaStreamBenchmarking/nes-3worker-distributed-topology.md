---
name: nes-3worker-distributed-topology
description: NES runs 3 workers over TCP (no Kafka) with one distributed UNION query and a sensor-partitioned dataset; the four traps that cost a day
metadata: 
  node_type: memory
  type: project
  originSessionId: 8ec63f95-cf56-4a95-a05d-7aa732e242c0
  modified: 2026-08-22T20:12:18.806Z
---

As of 2026-08-22 the NES side is **3 workers, no Kafka**: three generators each
serve one worker over plain TCP, and each query is ONE distributed query with N
logical sources + an explicit N-branch `UNION` and `downstream:` links, so every
worker filters/windows its own data and worker-1 additionally hosts the union
and the rtracker sink. Commits `64a476f`, `eb4e82e`, `af5d63a`, `2b64eee`,
`93e72b6` on `k8s_distributed`.

Four traps, all reproduced and each costing a failed run — the code comments
explain them at the site, this is the index:

1. **`data_address` must match byte-for-byte** between a worker's
   `--data_address` and its `data_address:` in the topology. A mismatch does not
   error: `nes-cli` reports `RESOURCE_EXHAUSTED` (the real error is too big for
   gRPC trailing metadata) and the upstream workers **SIGSEGV**. Workers wait
   for their own DNS name before binding it.
2. **One logical source + N physical sources does NOT distribute work.**
   `LogicalSourceExpansionRule` puts `UnionWith` directly above the sources, a
   union runs only where its inputs converge, and this build has **no
   predicate-pushdown rule and only `BottomUpPlacement`** (verified against the
   binary). Hence the hand-written UNION. Always confirm with `nes-cli -t <f> dump`.
3. **`DATAGEN_BIN` must be `datagen_shared`, not `datagen`** — different
   programs (`datagen_batch_shared.cpp` vs `datagen_batch_new.cpp`). Only the
   shared one honours `DATAGEN_SPREAD_BASELINE` and idles while no client is
   attached. Using `datagen` silently delivered 180s of a 600s run, twice, with
   a byte-identical record count (that identical count is what exposed it).
4. **Children inherit the flock fd (200)** on `/tmp/nes-run.lock`. One orphaned
   `kubectl port-forward` made every future run abort with "another instance of
   run.sh is already running" while none existed.

Partitioning is by **sensor_id**, not by row, because every stateful query
groups by sensor_id — each worker then sees every row of each of its windows and
the union merges disjoint key sets. Plain `sensor_id % 3` is unusable (11.7M /
7.3M / 11.3M rows; the small part wraps), so `utils/split_dataset.sh` assigns
whole sensors greedily and balances to ~28 rows. `data_rate` is 5,040,000 (not
5,044,168) so the smallest part cannot wrap = **99.92% of the baseline load,
quote it when comparing**.

**Why:** these are conclusions from a long debugging session; three of the four
traps fail silently or with an error naming the wrong subsystem.

**How to apply:** before blaming NES for a distributed-query problem, check the
`dump` placement and the two address strings. Before trusting a run, check its
`SUMMARY.txt`/coverage span — a plausible-looking latency curve over 180s of a
600s window is the signature failure here.

Related: [[nes-benchmark-results-invalid]], [[flink-nes-harness-parity]],
[[kafka-bridge-k8s-migration]]
