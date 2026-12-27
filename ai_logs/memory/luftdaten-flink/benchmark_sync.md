---
name: benchmark-infrastructure-sync
description: Sync of benchmark infrastructure from NebulaStreamBenchmarking to luftdaten-flink for consistent reproducibility
metadata: 
  node_type: memory
  type: project
  originSessionId: 04f65fe6-b415-4a19-aa23-2a9de3e508da
  modified: 2026-07-29T16:08:24.186Z
---

## Benchmark Infrastructure Sync (2026-07-29)

### Changes Synced to luftdaten-flink

**Goal:** Bring luftdaten-flink's benchmarking to feature parity with NebulaStreamBenchmarking for thesis reproducibility.

#### 1. Enhanced run.sh with Metadata Generation
- Added UTC timestamp collection at run start: `RUN_START_TIME=$(date -u +"%Y-%m-%dT%H:%M:%S.%3NZ")`
- Added end-of-run timing calculations and variance reporting
- Generates `run_metadata/run_<timestamp>.json` with:
  - start_time_utc, end_time_utc (ISO 8601 with millisecond precision)
  - start_epoch, end_epoch (Unix timestamps for cross-platform compatibility)
  - actual_duration_seconds vs requested_duration_seconds
  - timing_variance_percent (computed via bc)
  - kafka_topic, kafka_group

**Why:** Metadata JSON is the foundation for run reproducibility and thesis validation. Timing variance is critical for understanding autoscaler reaction speed vs burst duration (Empirical Finding #3).

#### 2. New run_all_queries.sh Orchestrator
- Replaces run_all_jobs.sh naming convention (now consistent with NebulaStreamBenchmarking)
- Parameters: `--sleep SECONDS`, `--skip-build`, `--config-name TAG`
- Automatically patches FlinkDeployment.yaml's entryClass for each job
- Collects per-query results into organized directory structure
- Copies run_metadata from each query run into per-query result folder
- Preserves run_all_queries.sh script itself in results folder (for provenance)

**Why:** Better parameterization enables config-driven benchmarks (e.g., `run_all_queries.sh --config-name quarter_dataset_7m6tuples_600s`). Results remain self-contained and reproducible.

#### 3. New analyze_all_results.py Analysis Tool
- Reads metadata JSON files and latency logs across all queries
- Produces thesis-ready reports with:
  - **TIMING VALIDATION** section showing variance status (✓ <5%, ⚠ 5-10%, ✗ >10%)
  - **LATENCY STATISTICS** (count, min, median, mean, max, stdev)
  - **PERCENTILE LATENCIES** (p95, p99) per query
- Filters outliers (0-10s range) to suppress rtracker transient errors

**Why:** Comprehensive reporting replaces manual latency-plotter.py log inspection. Metadata + latency together tell the full story of each run.

#### 4. New BENCHMARKING_GUIDE.md
- Quick-start commands for common scenarios
- Configuration reference (DatagenConfig.yaml, .env)
- Expected runtimes and optimization tricks
- Troubleshooting section (Minikube slow, Kafka delays, Q5 issues)
- Reproducibility checklist with git tagging examples
- References to all relevant scripts and config files

**Why:** Operational guide prevents tribal knowledge loss and ensures consistency across runs by different team members.

### Compatibility Notes

- **run_all_jobs.sh still exists** — kept for backwards compatibility, but run_all_queries.sh is the new standard
- **Metadata generation is additive** — no breaking changes to run.sh output format, just adds run_metadata/ folder
- **analyze_all_results.py expects run_metadata/** — older benchmark_results directories without metadata can still be analyzed manually

### Testing & Validation

1. Verify run.sh generates `run_metadata/run_*.json` — **next benchmark run**
2. Verify run_all_queries.sh correctly iterates Q1-Q5 — **first full suite run**
3. Verify analyze_all_results.py correctly parses metadata and generates report — **after first suite completion**

### Next Steps (from open-items)

1. Run full Q1-Q5 suite with new infrastructure, verify timing variance <5%
2. Analyze Q5 latency-data issue (currently sparse/missing) — check if metadata helps identify timing variance root cause
3. Consider checkpoint-timeout tuning if runs exceed variance threshold
4. Document results in thesis run notes and git tag for reproducibility

### Git Status
- Modified: run.sh (timing metadata generation)
- Added: run_all_queries.sh, analyze_all_results.py, BENCHMARKING_GUIDE.md
- Staged: k8s/DatagenConfig.yaml, k8s/DatagenDeployment.yaml (pre-existing changes)

**Why:** This is a one-time infrastructure improvement to enable reproducible benchmarking. The changes are backwards-compatible and additive.
