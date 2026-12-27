---
name: kafka-bridge-architecture
description: "Full architecture/implementation of the kafka-tcp-bridge in NebulaStreamBenchmarking (/home/mzaydullin/NebulaStreamBenchmarking) — why it exists, how it works, lifecycle, multi-query fan-out, threats to validity for thesis writeup"
metadata: 
  node_type: memory
  type: project
  originSessionId: 42f8df53-4692-4cfd-8d2c-8a314f5e7eb7
  modified: 2026-09-05T20:59:04.181Z
---

## Why it exists

NebulaStream has no native Kafka source — it only compiles in TCP/File/Generator physical sources. The thesis design requires both Flink (cloud) and NES (edge) to consume the SAME Kafka topic for architectural parity, so a latency/throughput delta reflects a genuine cloud-vs-edge effect rather than "one reads Kafka, one reads a raw socket." `bridge/kafka_tcp_bridge.py` is harness-built plumbing that consumes one Kafka partition and re-serves it over plain TCP for NES's native TCP source to attach to. **It is not part of NES or Flink — name it explicitly as a methodological artifact in the thesis**, see Threats to validity below.

## Deployment topology

- One StatefulSet replica per Kafka partition (8 replicas for the 8-partition `bid-nebula` topic), `k8s/KafkaTcpBridge.yaml`. Replica ordinal N → hostname suffix `-N` → bridge consumes partition N (`resolve_partition()` regexes the ordinal off `socket.gethostname()`, override via `KAFKA_PARTITION`).
- Fronted by a headless Service (`clusterIP: None`), giving each replica a stable per-pod DNS name (`kafka-tcp-bridge-N.kafka-tcp-bridge.kafka.svc.cluster.local`). NES query YAML wires up 8 separate `physical` TCP sources (one per bridge pod) all mapped to one `logical` schema (`SPS30_SOURCE`) — this is how NES gets partition-level ingest parallelism without a native Kafka source.
- `podManagementPolicy: Parallel` governs creation/scaling only, NOT rolling updates (see lifecycle below).
- `terminationGracePeriodSeconds: 2` — safe because `enable.auto.commit=false`, nothing to flush on shutdown; default 30s was pure dead time × 8 replicas per restart.

## Bridge process mechanics (bridge/kafka_tcp_bridge.py)

- **Single-client design**: `accept_loop` replaces `_conn` on every new TCP connection — a second client silently steals the first client's data stream. This constraint drove the whole multi-query fan-out design.
- Manual partition assignment, always `OFFSET_BEGINNING` on (re)start — no consumer-group rebalancing, no real offset persistence driving what's read.
- Commits are cosmetic: `enable.auto.commit=False` + periodic `consumer.commit(asynchronous=True)` (every 200 msgs / 2s) exist only so `kafka-consumer-groups.sh --describe` has something to report for lag monitoring; they don't affect what's consumed (always restarts at `OFFSET_BEGINNING`).
- Backpressure via non-consumption: the poll loop refuses `consumer.poll()` while no TCP client is attached, so backlog shows up as real, visible Kafka consumer lag instead of being silently drained. (Earlier version polled+dropped+committed regardless — invisible data loss, near-zero lag even with no downstream consumer.)
- Explicit drop accounting: messages lost to a vanished client mid-poll or `BrokenPipeError`/`ConnectionResetError` on send are counted and logged, not silently swallowed.
- Readiness via file, not TCP probe: touches `/tmp/kafka-tcp-bridge-ready` once `consumer.assign()` ran and the socket is listening; k8s readinessProbe is `exec: test -f <file>`. A `tcpSocket` probe was rejected deliberately — because of the single-client design, every probe connection would itself become "the client" and tear down the live NES connection on the next probe interval.
- `BRIDGE_SET` env var namespaces the consumer group id (`kafka-tcp-bridge-{BRIDGE_SET}-partition-N`) so concurrent bridge sets don't collide in Kafka telemetry — doesn't change what's read (still always `OFFSET_BEGINNING`), purely a lag-monitoring correctness fix.
- PID 1 needs explicit `SIGTERM` handler (`sys.exit(0)`) — Python as container PID 1 ignores default signal disposition; without this every pod delete burned the full grace period before SIGKILL.

## Lifecycle in run.sh

- Built/loaded alongside datagen and rtracker images, all three in parallel (`docker build` concurrently, then `minikube image load` concurrently) — no shared layers/context, so serial building just adds durations.
- Restarted every run (topic deleted+recreated fresh per query) because `consumer.assign()` runs once at process start and doesn't survive the topic disappearing underneath it.
- Deletes all 8 pods at once (`kubectl delete pod -l app=kafka-tcp-bridge`) rather than `kubectl rollout restart` — StatefulSet `RollingUpdate` walks pods strictly one-at-a-time regardless of `podManagementPolicy: Parallel` (that flag only affects initial scale-up), which cost 6–8 min/query before this fix; delete-all + poll-for-`readyReplicas` gets it to ~30s. Deliberately a blocking delete (not `--wait=false`) so the readiness poll can't pass against stale pods.

## Multi-query fan-out (utils/make_multiquery.py)

Because a bridge serves exactly one TCP client, concurrent queries cannot share a bridge set — running Q1–Q5 concurrently required generating a fully separate bridge StatefulSet+Service per query (`k8s/multiquery/KafkaTcpBridge-q{1..5}.yaml`), each with its own `BRIDGE_SET` slug and its own 8 replicas. Each query also gets its own rtracker instance for the same single-client-style reason (one latency_output.log per rtracker, no interleaving).

**Thesis-relevant consequence to state explicitly**: N concurrent NES queries read the Kafka topic N times over — exactly as N independent Flink jobs with N consumer groups would on the cloud side. This amplification is symmetric across both systems, so it's not a cloud/edge confound — it's a property of "N independent stream jobs on one topic" in general.

## Observability integration

`consumer_lag()` in run.sh sums lag across ALL groups matching the `kafka-tcp-bridge-partition-` prefix (vs. Flink's single `luftdaten-benchmark` group) — the NES-side equivalent of Flink's consumer-lag timeline, but structurally summing 8 independent per-partition groups rather than one group's aggregate. `KAFKA_EXEC_TIMEOUT` was bumped 3s→20s after ~half of archived lag samples came back empty/NA, preferentially during bursts (broker busy) — exactly when peak lag mattered most.

## Threats to validity (for thesis limitations section)

1. **The bridge is an extra hop absent from either system's native architecture** — Kafka-consume → TCP-reserialize → NES-TCP-source, with its own buffering (`socket_buffer_size: 65536`, `flush_interval_ms: 100`) that could contribute latency Flink's direct FLIP-27 KafkaSource doesn't pay. Disclose this if comparing tail latencies.
2. **Single-client constraint forced an artificial N× resource multiplication** for concurrent multi-query runs (N full bridge sets), not necessarily how a production NES deployment would be architected.
3. **Manual always-`OFFSET_BEGINNING` assignment** means the bridge does no real consumer-group rebalancing/fault tolerance — a bridge pod restart mid-run always restarts from topic start, a semantic difference from Flink's checkpointed offset resumption. Usually moot since the topic is fresh per run, but matters if discussing fault-tolerance semantics comparatively.

## Evolution (git history, bridge/ and k8s/KafkaTcpBridge*.yaml)

`83ae299` newline/hostname fixes → `0688924` initial benchmark-automation add → `9890d9e` "kafka bridge fix" (the auto-commit/backpressure/drop-accounting fixes described above) → `6387b20` renamed topic `bid`→`bid-nebula` (to stop colliding with the Flink side's `bid` topic on the shared cluster, see [[nebula-pipeline-gotchas]]) → `2ea1ed3` generated the multi-query per-query fan-out.

**Why:** consolidates everything learned about the bridge from reading the live source (bridge/kafka_tcp_bridge.py, k8s/KafkaTcpBridge*.yaml, run.sh, utils/make_multiquery.py) on 2026-09-05, superseding the shorter/older mentions in [[nebula-pipeline-gotchas]].
**How to apply:** pull from this directly when writing the implementation/methodology chapter section on the NES ingest path, and reuse the "Threats to validity" bullets verbatim/adapted for the limitations section. See also [[system-architecture]] for how this fits the overall cloud-vs-edge topology.
