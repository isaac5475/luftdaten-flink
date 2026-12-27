# Luftdaten Flink container setup

## Bachelor thesis artifacts

This repository is the Flink side of the thesis comparing Apache Flink and NebulaStream under bursty
load. The NebulaStream side is
[NebulaStreamBenchmarking](https://github.com/isaac5475/NebulaStreamBenchmarking).

**Code.** The thesis runs used branch `experiments_bursty`. Each run records its commit in
`run_metadata/*.json`:

| setup | queries | commit |
|---|---|---|
| F-Static (autoscaler off) | Q1, Q2 | `cf29e40` |
| F-Static | Q3–Q5 (watermark-fix rerun, 2026-10-28) | `65ceaf7` |
| F-Auto (autoscaler on) | Q1, Q2 | `c6fe88a` |
| F-Auto | Q3–Q5 (watermark-fix rerun, 2026-10-28) | `16a8cf3` |

Later commits only change analysis and plotting.

**Results.** `benchmark_results/` is not in git. The thesis runs (`F-Static`, `F-Auto`, and
`THESIS_RUNS.md`, which lists what each run is and the caveats for citing it) are attached to the
[`thesis` release](https://github.com/isaac5475/luftdaten-flink/releases/tag/thesis) as
`luftdaten-flink_benchmark_results_thesis.tar.gz`, with `SHA256SUMS`. Unpack the archive in the
repository root; each run directory has its own `MANIFEST.sha256`.

**Analysis.** `analyze_all_results.py` produces the per-run reports; `render_thesis_figures.py` and
`restart_report.py` produce the per-setup figures and restart tables. `comparisons/` holds the
cross-system comparison figures, tables and investigations; see `comparisons/README.md`.

**AI assistance.** `ai_logs/` holds the Claude Code session transcripts for this work; see
`ai_logs/README.md`.

This repository provides a Docker Compose environment for an end-to-end Luftdaten stream processing demo.

It uses two git submodules:

- `infra/datagen_parallel` for data generation
- `infra/latency-tracker` for latency tracking

Both submodules are wired into the top-level Compose stack and use the configuration files under `./config`.

## End-to-end flow

1. `datagen` reads `config/datagen/config.yaml`
2. The generated records are annotated with a timestamp
3. Flink ingests and processes the stream
4. The result is written to the latency tracker sink
5. `rtracker` calculates the latency and writes the output to `./latency-logs`

The relevant config files are:

- `config/datagen/config.yaml`
- `config/datagen/config.mqtt.yaml`
- `config/datagen/config.kafka.yaml`
- `config/rtracker/rtracker-config.yaml`

## Setup

Before starting the stack, create a `.env` file in the repository root.

Use `.env.example` as the starting point:

```bash
cp .env.example .env
```

Adjust the values in `.env` if needed for your local setup.

## Build the job jar

From the repository root:

```bash
mvn -Dmaven.test.skip=true clean package
```

The compose setup expects this jar by default:

- `target/luftdaten-flink-0.1.jar`

If your build creates a different jar name, update `JOB_JAR` in `docker-compose.yml`.

## Start the stack

```bash
docker compose up --build
```

The Compose stack starts:

- Flink JobManager and TaskManager
- `datagen` for stream input
- `rtracker` for latency measurement
- `job-submitter`, which waits for the services to be ready and submits the job automatically on startup

## Notes on configuration

- The job submitter uses the `.env` values for source and sink host/port settings.
- `datagen` is exposed on the source port defined in `.env`.
- `rtracker` listens on the sink port defined in `.env` and writes results to `./latency-logs`.
- If you switch the data source or broker backend, use the matching file in `config/datagen/`.

## Flink UI

When the stack is running, open:

- http://localhost:8081

## Stop everything

```bash
docker compose down
```


## Generate latency plot
After stopping the stack, you can generate a latency plot from the logs:

### Create virtual environment and install dependencies

```bash
python3 -m venv venv && source venv/bin/activate && pip install -r requirements.txt
TIMESTAMP=$(date +%Y%m%d_%H%M%S)
```

### Download monthly SPS30 readings as CSV files. 

```bash
python3 fetch_sps30_data_for_month.py <year-month, e.g.: 2021-03>
```

### Run the plotting script

```bash
python3 ./latency-plotter.py --summary \
    latency-logs/latency_output.log \
    -o "plots/${TIMESTAMP}.png"
```

### Run the script to start the stack, wait for 60 seconds, stop the stack, and generate the latency plot
```bash
/bin/bash /home/murat/BA/luftdaten-flink/run.sh
```