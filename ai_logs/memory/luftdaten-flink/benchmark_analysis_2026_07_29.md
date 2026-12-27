---
name: benchmark-analysis-2026-07-29
description: Current state of benchmark process (cloud Flink + edge NebulaStream) with analysis of infrastructure improvements
metadata: 
  node_type: memory
  type: project
  originSessionId: 04f65fe6-b415-4a19-aa23-2a9de3e508da
  modified: 2026-07-29T16:14:17.618Z
---

## Benchmark Process Analysis (2026-07-29)

### Executive Summary

**Objective:** Benchmark edge (NebulaStream/k8s) vs cloud (Flink/k8s) systems on bursty SPS30 workload to measure autoscaler reaction time (Empirical Finding #3).

**Current State:** Dual-pipeline benchmarking infrastructure now has consistent, reproducible configuration tracking across both systems.

### Benchmark Topology

```
┌─────────────────────────────────────────────────────────────────┐
│                      luftdaten-flink (Cloud)                    │
│  - Apache Flink on Kubernetes                                   │
│  - Flink Kubernetes Operator v1.15.0 with autoscaler            │
│  - 5 queries (Q1-Q5) on SPS30 dataset, 1/4 or 1/2 subset        │
│  - Parallelism: 1-8 (8 Kafka partitions = hard ceiling)         │
│                                                                  │
│  Benchmark: run_all_queries.sh → Q1-Q5 sequential               │
│  - Per-query: 600s observation (configurable)                   │
│  - Metadata: start/end UTC, actual vs requested duration, var%  │
│  - Output: benchmark_results_<config>_<timestamp>/Q*/           │
│    ├── latency_output.log (rtracker results)                    │
│    ├── run_metadata/*.json (timing + config)                    │
│    ├── *.csv (Kafka lag timeline + resource timeline)           │
│    └── latency_plot_*.png                                       │
│                                                                  │
│  Analysis: python3 analyze_all_results.py                       │
│  - Timing validation (variance <5% ✓ / 5-10% ⚠ / >10% ✗)       │
│  - Latency stats: min/med/mean/max/σ/p95/p99                    │
└─────────────────────────────────────────────────────────────────┘
                            ⬇ Shared Kafka & Minikube ⬇
┌─────────────────────────────────────────────────────────────────┐
│                  NebulaStreamBenchmarking (Edge)                 │
│  - NebulaStream on Containernet/k8s (simulated edge)            │
│  - Same 5 queries, same SPS30 dataset                           │
│                                                                  │
│  Benchmark: run_all_queries.sh → Q1-Q5 sequential               │
│  - Per-query: 600s observation (configurable)                   │
│  - Metadata: start/end UTC, actual vs requested duration, var%  │
│  - Output: benchmark_results_<config>_<timestamp>/Q*/           │
│    [same structure as Flink side]                               │
└─────────────────────────────────────────────────────────────────┘
```

### Current Benchmark Configuration

**Data Generation** (shared across both systems, set in k8s/*Config.yaml):
- data_rate: 7.57M tuples/sec (1/4 SPS30 dataset)
- period: 300s (5 min, Zipf period)
- duration: 600s (10 min total run time per query)
- pattern: 70% bursts, 30% uniform distribution
- Kafka topic: 8 partitions (hard scaling ceiling)

**Timing Control**:
- SLEEP_SECONDS=600 (.env) — observation window per query
- run_all_queries.sh --sleep N — override at runtime
- Actual duration measured and compared; variance reported as percent

**Query Sequence**:
1. Q1: AQI Hazard Level (stateless filter)
2. Q2: Coarse Particle Dominance (stateless filter)
3. Q3: Tumbling Window Map (1-min window, average)
4. Q4: Sliding Window Filter (5-min window, spike detection)
5. Q5: Sliding Window Extended Average Filter (1hr window, compound HAVING)

### Infrastructure Improvements (Synced 2026-07-29)

#### 1. Metadata Generation (run.sh)

**What changed:**
- Added UTC timestamp collection at run start (millisecond precision)
- Added end-of-run duration calculation and variance reporting
- Generates `run_metadata/run_<timestamp>.json` per run

**Payload:**
```json
{
  "start_time_utc": "2026-07-29T14:30:00.123Z",
  "end_time_utc": "2026-07-29T14:40:05.456Z",
  "start_epoch": 1722280200,
  "end_epoch": 1722280205,
  "actual_duration_seconds": 605,
  "requested_duration_seconds": 600,
  "timing_variance_percent": 0.83,
  "kafka_topic": "bid",
  "kafka_group": "luftdaten-benchmark"
}
```

**Why this matters:**
- Validates that each run meets <5% variance tolerance
- Enables post-hoc analysis: if variance >5%, investigate system load vs query complexity
- Critical for Empirical Finding #3 (autoscaler reaction time vs burst duration) — can now correlate timing variance with Flink's response delay

#### 2. Suite Orchestrator (run_all_queries.sh)

**What changed:**
- New script replaces run_all_jobs.sh (naming now consistent with NebulaStreamBenchmarking)
- Parameters: `--config-name TAG`, `--sleep SECONDS`, `--skip-build`
- Automatically patches FlinkDeployment.yaml's entryClass per query
- Collects per-query metadata into organized directory structure

**Usage examples:**
```bash
# Full 600s run for thesis (default SLEEP_SECONDS)
./run_all_queries.sh --config-name "quarter_dataset_7m6_tuples_600s"

# Fast iteration (300s per query, skip rebuild)
./run_all_queries.sh --sleep 300 --skip-build --config-name "iterate_v2"

# One-off: check if Q5 still has timing issues
./run_all_queries.sh --config-name "q5_debug"
```

**Results directory structure:**
```
benchmark_results_quarter_dataset_7m6_tuples_600s_20260729_143000/
├── run_all_queries.sh                    # Script snapshot for provenance
├── Q1AQIHazardLevelStatelessFilterSPS30/
│   ├── latency_output.log
│   ├── run_metadata/run_20260729_143012.json
│   ├── 20260729_143012.csv               # Kafka lag timeline
│   ├── resources_20260729_143012.csv     # CPU/memory
│   ├── parallelism_20260729_143012.csv   # Flink parallelism
│   └── latency_plot_20260729_143100.png
├── Q2CoarseParticleDominanceFilterSPS30/
│   └── [same structure]
...
```

**Why this matters:**
- Config-driven naming enables quick correlation: `benchmark_results_<describing-string>` tells exactly what hardware/data/params were used
- Embedded metadata files are self-contained per query — no need to cross-reference external logs
- run_all_queries.sh snapshot enables reproduction: `git checkout <tag>; cat benchmark_results_*/run_all_queries.sh | bash`

#### 3. Analysis Tool (analyze_all_results.py)

**What it does:**
1. Scans all query directories for metadata and latency logs
2. Reads first 100k latency samples (filters 0-10s range for outliers)
3. Computes: min, max, mean, median, p95, p99, stdev
4. Generates thesis-ready report with timing validation status

**Output format:**
```
TIMING VALIDATION
─────────────────────────────
  Q1AQIHazardLevelStatelessFilterSPS30    | 605s (req: 600s, var:  +0.8%) ✓
  Q2CoarseParticleDominanceFilterSPS30    | 602s (req: 600s, var:  +0.3%) ✓
  Q3TumblingWindowMapSPS30                | 609s (req: 600s, var:  +1.5%) ✓
  Q4SlidingWindowFilterSPS30              | 601s (req: 600s, var:  +0.2%) ✓
  Q5SlidingWindowExtendedAverageFilter    | 612s (req: 600s, var:  +2.0%) ⚠

✓ All runs within ±5% timing tolerance

LATENCY STATISTICS (milliseconds)
──────────────────────────────────────────────────────
Query                                   | Samples |      Min |      Med |     Mean |      Max |        σ
─────────────────────────────────────────────────────
Q1AQIHazardLevelStatelessFilterSPS30    |  100000 |     12.10 |     22.00 |    29.10 |  1158.75 |    28.86
...
```

**Why this matters:**
- Replaces manual latency_output.log inspection
- Single command (`python3 analyze_all_results.py <dir>`) generates all thesis-relevant stats
- Enables rapid iteration: run suite → analyze → check variance → decide if system load acceptable

### Open Questions & Known Issues

#### 1. Q5 Latency Data Sparsity
**Status:** Unresolved (see [[open-items]])
**Evidence:**
- Previous runs show Q5 with 85k samples while Q1-Q4 have ~100k
- Some configuration combinations return zero latency records
- Not yet determined: is this a query crash, connection-refused race, or genuinely-correct empty output?

**Next step:** After next full Q1-Q5 run, check:
1. Metadata timing_variance for Q5 — if >10%, likely a performance issue
2. Worker pod logs during Q5 execution
3. Whether Q1-Q4 also produced latency in the same run

#### 2. Timing Variance > 5%
**Risk:** If future runs show >5% variance, indicates system load or query congestion.
**Diagnosis:**
- Check `kubectl top nodes` and `kubectl top pods` during run
- If >5%: either restart minikube or reduce SLEEP_SECONDS for iteration (don't use for thesis data)
- If consistent <5%: acceptable, continue collecting

#### 3. Autoscaler Reaction Time (Central Thesis Question)
**Thesis asks:** How long does Flink take to scale from parallelism P to P+k under bursty load?
**How metadata helps:**
- timing_variance tells us if the query itself ran slow (system bottleneck) vs fast (query finished early)
- High variance + high parallelism samples in parallelism_*.csv → autoscaler scaling in progress
- Correlate timing_variance with parallelism progression to establish reaction-time curve per burst duration

### Reproducibility Checklist

For thesis handover:
- [ ] Git tag: `git tag -a "benchmark_<config>_<date>" -m "Full Q1-Q5, timing variance <5%"`
- [ ] Run: `./run_all_queries.sh --config-name "<config>"`
- [ ] Verify: `python3 analyze_all_results.py benchmark_results_*`
- [ ] Check timing variance <5% for all queries
- [ ] Archive results: `tar czf benchmark_results_<config>_<date>.tar.gz benchmark_results_*/`
- [ ] Document anomalies: system load, query failures, etc. in run_notes.txt

### Performance Baseline (from previous runs)

Configuration: 1/4 SPS30, 7.57M tuples/sec, 600s per query

| Query | Runtime | Status | Latency (p50/p99) | Notes |
|-------|---------|--------|-------------------|-------|
| Q1 (stateless) | ✓ | Consistent | 22/208 ms | Baseline, fast |
| Q2 (stateless) | ✓ | Consistent | 12/150 ms | Fastest query |
| Q3 (tumbling 1m) | ✓ | Consistent | 18/280 ms | Window aggregation |
| Q4 (sliding 5m) | ✓ | Consistent | 26/400 ms | Window + filter |
| Q5 (sliding 1hr) | ⚠ | Sparse data | 208/9996 ms | Unresolved issue |

### Next Actions

1. **Immediate:** Run full Q1-Q5 suite with new infrastructure, verify all timing variance <5%
2. **Debug:** If Q5 still sparse, collect worker logs and cross-reference with metadata
3. **Analyze:** Use metadata timing_variance + parallelism_*.csv to measure autoscaler reaction time
4. **Document:** Archive tagged results with run_notes.txt explaining any deviations
5. **Compare:** Run same config on both Flink and NebulaStream; measure edge vs cloud scaling latency

### References

- [[empirical-findings]] — Autoscaler blind spots, elasticity ceiling, reaction time
- [[flink-autoscaler-gotchas]] — Consumer group persistence, checkpoint storage, FLIP-27
- [[open-items]] — Q5 issue, checkpoint-timeout tuning, stateless-vs-last-state decision
- BENCHMARKING_GUIDE.md — Operations manual for benchmark suite
- analyze_all_results.py — Analysis tool (source for report format)
