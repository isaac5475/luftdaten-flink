---
name: open-items
description: Snapshot (2026-07-25) of open TODOs and unresolved issues on the luftdaten-flink benchmark — verify still current before acting
metadata: 
  node_type: memory
  type: project
  originSessionId: 82478b60-b818-490f-af7d-8a00a3b1df43
  modified: 2026-07-29T15:15:50.553Z
---

As of 2026-07-25, working: full cloud-side stack reproducible via run.sh on cloud-40; stable Kafka consumer group with autoscaler reaching parallelism 8; three parallel logging streams (lag/resources/parallelism) with UTC-aligned timestamps; run_all_jobs.sh runs all 5 queries in one session.

Open items:
- Immediate goal: run all 5 queries (Q1-Q5) end-to-end and collect a clean comparable result set.
- Checkpoint timeout under load (execution.checkpointing.timeout not yet set/validated) — see [[flink-autoscaler-gotchas]].
- Decide stateless vs last-state upgradeMode and document the choice — see [[flink-autoscaler-gotchas]].
- Verify the hostPath checkpoint fix is actually present in the live FlinkDeployment.yaml (podTemplate: null in the reconciled spec means it's missing).
- Verify entryClass appears exactly once in FlinkDeployment.yaml (sed -i can silently no-op and leave run_all_jobs.sh repeating the same query).
- Consider setting job.autoscaler.target.utilization.boundary (or utilization.min/max on newer operator versions) to control the scale-down threshold; currently only target.utilization: 0.7 is set.

NS/nebula k8s side, updated 2026-07-29 (was "only partially set up" as of the 2026-07-25 snapshot — now has a working end-to-end pipeline, see [[system-architecture]] and [[nebula-pipeline-gotchas]]):
- Unresolved: Q5 (1hr sliding window, compound HAVING filter) sometimes produces zero latency records — not yet determined whether this is the connection-refused race recurring or genuinely-correct empty output for this dataset/duration/filter combination. Check nebula-worker logs for Q5's query id, and whether Q1-Q4 got latency data in the same run.
- AVX-512 SIGILL compatibility on cloud-40 not yet re-checked for the NES worker image (see [[environment-gotchas]]) — hasn't resurfaced during this session's live testing, but wasn't specifically re-verified either.
- Both luftdaten-flink and NS currently target the same shared Minikube/Kafka cluster by design — a standing constraint, not a TODO, but easy to forget when debugging (see [[nebula-pipeline-gotchas]]).

**Why:** this is a point-in-time snapshot from the 2026-07-25 handover — treat as possibly stale.
**How to apply:** before acting on any item here, verify against current repo/cluster state (git log, current FlinkDeployment.yaml, run history) since this list decays quickly. Update or remove entries once resolved.
