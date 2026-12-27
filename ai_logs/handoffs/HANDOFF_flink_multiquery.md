# Handoff: implement a Flink concurrent multi-query run

Written 2026-09-29 for a fresh session picking this up cold. `MEMORY.md` in
this project's Claude memory directory loads automatically and covers
long-running context (thesis background, engine gotchas, harness history) —
this file covers only what's specific to *this* task and what was verified
today. Don't re-derive the memory-file content; read the files named below
directly when you need depth.

## The task

NebulaStream (edge side, repo `/home/mzaydullin/NebulaStreamBenchmarking`)
already has a **concurrent multi-query** benchmark mode: Q1-Q5 run at once on
one shared engine deployment, competing for the same CPU/memory pool, instead
of the normal one-query-at-a-time sequential suite. Flink (cloud side, this
repo) has no equivalent yet. The task is to build it, so the thesis can
compare "5 queries sharing one resource pool" symmetrically on both systems —
not just "5 queries run one after another" on both.

This is new engineering, not a rerun: nothing below is a rote checklist,
it's what's known so far. Expect to make real design decisions.

## Current Flink architecture (this repo)

- `k8s/FlinkDeployment.yaml`: one CR, **Application Mode** — `spec.job.entryClass`
  names exactly one query class, and the Flink K8s Operator gives it its own
  dedicated JobManager + TaskManager pods. `run.sh` reads `entryClass` out of
  this file at deploy time (`ENTRY_CLASS=$(awk ... entryClass:.../)`, run.sh:384).
- `run_all_queries.sh` loops the 5 queries **sequentially**, patching
  `entryClass` and reapplying between each — its own header comment says
  explicitly "they must stay sequential — one query at a time owns the
  cluster, and run.sh's flock enforces that." There is currently no code path
  that runs two queries concurrently at all.
- Every query class (`src/main/java/.../Q{1..5}*.java`) takes the same 4 args:
  `<kafka bootstrap> <topic> <sink host> <sink port>`, currently always
  `bid`, `rtracker`, `9000` (from `k8s/FlinkDeployment.yaml`'s `job.args`).
- Kafka source construction is centralized in `BenchmarkKafkaSource.java` —
  see blocker 1 below.
- rtracker (the latency-measurement TCP sink) is one shared
  `Deployment`/`Service`/`ConfigMap` (`k8s/RTracker{Config,Deployment,Service}.yaml`)
  — see blocker 2 below.

## What NES already built (read this before designing the Flink version)

Branch `k8s_multiquery` in `NebulaStreamBenchmarking`. `run.sh --query
Q1... --query Q2... ...` runs all named queries concurrently on one shared
`nebula-worker` deployment. Latest archived+corrected run:
`benchmark_results/multiquery_q1_q2_q3_q4_q5_20260906_002905/` — its
`RERUN_NOTE.md` (written today) documents three bugs found and fixed in that
suite, all instructive here:

1. A cross-system query-predicate bug (NES-specific, not relevant to Flink).
2. **`RESTART_WORKER_BETWEEN_QUERIES=false`** meant one worker process served
   all 5 queries without a restart between them, so per-query *memory*
   readings were not attributable to the query that reported them (CPU, being
   a rate, was fine). See project memory `nes-worker-pod-reuse`. **Check
   whether Flink's TaskManagers have an equivalent risk** — Session Mode (see
   below) reuses a fixed TM pool across job submissions; whether a
   long-running TM's heap/GC state meaningfully carries state between one
   query's job and the next is worth verifying empirically before trusting
   per-query memory numbers, the same way NES's warm-heap problem was only
   caught by noticing the numbers, not assumed away.
3. **Flink was not isolated** (`co_tenant_pods: 1`) in the original run. The
   user's explicit instruction when this was fixed today: *"мне нужен
   изолированный прогон, остальное не имеет смысла"* — isolation of the
   other system takes priority over faithfully reproducing an old run's
   conditions. Apply the same standard here: when benchmarking Flink's
   concurrent mode, NES should be scaled to 0, not just "not currently running
   a job."

Also read project memory `kafka-bridge-architecture` in full — it documents
NES's own concurrent-multi-query fan-out problem (5 queries can't share one
Kafka-to-TCP bridge or one rtracker) and states explicitly (line 43): *"N
concurrent NES queries read the Kafka topic N times over — exactly as N
independent Flink jobs with N consumer groups would on the cloud side. This
amplification is symmetric across both systems."* That line was written
anticipating this exact task — it's confirmation that giving each Flink query
its own consumer group (blocker 1) is the methodologically correct symmetric
design, not a workaround.

## Platform capability confirmed today

`FlinkSessionJob` CRD is installed and the operator supports it:

```
$ kubectl get crd | grep flink
flinkbluegreendeployments.flink.apache.org
flinkdeployments.flink.apache.org
flinksessionjobs.flink.apache.org
flinkstatesnapshots.flink.apache.org
$ helm list -A | grep flink
flink-kubernetes-operator   default   flink-kubernetes-operator-1.15.0
```

This makes **Session Mode** (one `FlinkDeployment` with `mode: session`
providing a shared JobManager + TaskManager pool, plus 5 `FlinkSessionJob` CRs
submitted into it concurrently) the direct architectural analog of NES's "one
shared worker process serving 5 queries" — no new operator install needed.
This is a recommendation, not a mandate: the alternative (hand-writing one
Flink job whose JobGraph contains all 5 pipelines as parallel subgraphs) is a
much bigger Java change and — more importantly — stops being "5 independent
jobs sharing a resource pool," which is the actual shape being compared
against NES. Session Mode preserves that shape. Decide for yourself once
you've looked, but that's the reasoning so far.

Open questions worth resolving before committing to this, not yet checked:
- Does the operator's autoscaler operate per-`FlinkSessionJob` independently
  in session mode, or does it behave differently there? Check before turning
  the autoscaler on for this run — consider an autoscaler-off baseline first,
  matching how NES's own multiquery baseline was measured.
- Total TaskManager slot / CPU / memory budget for 5 concurrent jobs — decide
  what's a fair comparison point against NES's own resource budget for its
  multiquery suite (check that suite's `SUITE_MANIFEST.md` if it records one).

## Two concrete blockers found today (verified, not guessed)

### 1. Shared Kafka consumer group id

`src/main/java/com/yourname/luftdaten/BenchmarkKafkaSource.java`:

```java
public static final String GROUP_ID = "luftdaten-benchmark";
...
.setGroupId(GROUP_ID)
```

Every one of Q1-Q5 calls `BenchmarkKafkaSource.create(...)`, which hardcodes
this one group id. Run two of them concurrently against the same topic
unmodified and Kafka treats them as two consumers in **one** consumer group —
it splits the topic's partitions between them. Each query would silently see
only a fraction of the stream, not the full replay, which would invalidate
every downstream number without any obvious error. This is exactly the shape
of bug that cost a day of debugging on the NES side this week (`nes-flink-
query-parity`, `nes-worker-pod-reuse` memories) — catch it before running, not
after.

Fix direction: parameterize the group id per query (e.g. append the query
name / an env var), so each of the 5 jobs gets its own independent consumer
group reading the same topic (`bid`) from the start — see the
`kafka-bridge-architecture` quote above for why this is the *correct* design,
not just a patch.

### 2. Single shared rtracker

`k8s/RTrackerConfig.yaml` / `RTrackerDeployment.yaml` / `RTrackerService.yaml`
are one `ConfigMap`+`Deployment`+`Service`, one TCP port (9000), one output
file (`/app/latency-logs/latency_output.log`), with no per-query
parameterization anywhere. 5 concurrent Flink jobs `writeToSocket`-ing into
the same rtracker instance would interleave their records into one
indistinguishable log — the exact NUL-byte/torn-write corruption failure mode
already documented in project memory `rtracker-torn-lines` and in this repo's
own `RTrackerDeployment.yaml` comment (a *sequential* rolling-update race that
corrupted a log this same way, before `strategy: Recreate` fixed it — a
concurrent multi-writer scenario is the same failure mode at a lower bar to
trigger).

**NES already solved this exact problem — copy the pattern, don't redesign
it.** `NebulaStreamBenchmarking/k8s/multiquery/RtrackerNebula-q{1..5}.yaml`:
five independent `ConfigMap`+`Deployment`+`Service` sets, named
`rtracker-nebula-qN`, each with its own `latency_output_qN.log` and its own
`Service` DNS name (so each query's sink-host arg points at a different
address, `rtracker-nebula-q1` vs `rtracker-nebula-q2` etc., same port 9000
internally). That YAML's own header comment says it was "Adapted from
luftdaten-flink/k8s/RTrackerConfig.yaml" — so porting it back to this repo as
`rtracker-flink-q{1..5}` (or similar) is a near-direct reverse-port, not new
design. Each `QN...java` job's `sinkHost` arg then becomes `rtracker-flink-qN`
instead of the shared `rtracker`.

## Analysis tooling needs no changes

`analyze_all_results.py`'s `main()` (this repo, ~line 1340-1360) already
auto-detects a flat multi-query layout: when a run directory has no
per-query subdirectories, it globs `latency_output_*.log*` directly and
labels each by the query-name suffix, printing a note that "load, phases and
CPU are shared, not measured per query." This is engine-agnostic — it was
exercised again today re-analyzing NES's corrected multiquery rerun — so once
the harness produces correctly-separated, correctly-named per-query latency
logs (`latency_output_q1.log` etc., matching what rtracker-flink-qN would
produce), analysis already works with no script changes.

One thing NOT relevant here: today's other change to this same script
(`datagen_schedule_phases`, a schedule-derived burst/baseline fallback for
topologies with no Kafka lag signal) is NES-only — Flink always has Kafka, so
the existing `kafka_lag`-curve path already covers it. Ignore that fallback
for this task.

## Environment snapshot at handoff (2026-09-29, ~16:00)

- minikube: control plane / kubelet / apiserver all Running.
- `flink-kubernetes-operator`: 1/1 Running. No `FlinkDeployment` currently
  applied — `kubectl get flinkdeployments -A` is empty, cluster is idle on the
  Flink side, free to start from scratch.
- NES side has leftover state from today's work, safe to ignore or reuse:
  `nebula-worker-1/2/3` (the 3-worker distributed topology) scaled to **0/0**
  replicas — leave at 0 unless someone resumes that specific suite.
  `nebula-worker`, `rtracker-nebula`, and `rtracker-nebula-q1..q5` are still
  **1/1 Running** — these are what just produced the corrected multiquery
  rerun; their task is done and archived, so they're the first thing to scale
  down if this task hits CPU contention (`kubectl describe node minikube` to
  check current allocation before assuming that's needed).
- This repo (`luftdaten-flink`): branch `experiments_bursty`. Working tree has
  an uncommitted, unrelated change (`analyze_all_results.py` — the
  schedule-phase fallback mentioned above, not yet committed) plus some
  already-staged/untracked files from earlier thesis work
  (`bachelor_thesis_experiments.pdf`, `config_snapshot/`, `run_metadata/`).
  None of it blocks this task; don't get confused by it, and don't discard it.
- `NebulaStreamBenchmarking`: branch `k8s_multiquery`, clean.

## Memory files worth reading before designing

- `kafka-bridge-architecture` — full detail on NES's own concurrent
  fan-out solution; the direct template for blocker 2 and the justification
  for blocker 1's fix.
- `nes-worker-pod-reuse` — the warm-heap/memory-attribution trap; check
  Flink's TaskManagers for the same risk in session mode.
- `nes-flink-query-parity` — which of Q1-Q5 are already cross-system
  comparable (Q3 still diverges) — relevant once real numbers start coming
  out of this run.
- `benchmark-harness-fixes-2026-07-30`, `flink-autoscaler-gotchas`,
  `environment-gotchas` — standing Flink-side gotchas (consumer-group id,
  checkpoint storage, watermark bugs, autoscaler restart costs, cloud-40
  quirks) that apply to any new Flink deployment work, concurrent or not.
- `datagen-burst-semantics` — burst/baseline schedule semantics, needed if
  writing up results afterward.
