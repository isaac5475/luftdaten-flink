---
name: kafka-bridge-k8s-migration
description: "SUPERSEDED 2026-08-22 — the Kafka bridge was removed; kept for the newline/hostname bugs and why NES needed a bridge at all"
metadata: 
  node_type: memory
  type: project
  originSessionId: 5c2b5c40-e99e-456f-91f0-bd502f8c5322
  modified: 2026-07-27T22:04:04.310Z
---

> **SUPERSEDED 2026-08-22.** Kafka and the bridge were REMOVED: the manifests
> (`KafkaCluster/KafkaTopic/KafkaTcpBridge*.yaml`) are deleted and generators
> now feed workers directly over TCP — see
> [[nes-3worker-distributed-topology]]. `bridge/kafka_tcp_bridge.py` still
> exists but nothing builds or deploys it. Retained because the underlying
> reason (NES has no native Kafka source) and the two bugs below still explain
> archived results and would recur if Kafka were reintroduced. The
> compose-hostname note is stale twice over: the Service is now
> `nebula-worker-N`, and `rtracker-nebula` DOES have a Service/Deployment.

The k8s migration of this NebulaStream (NES) + SPS30 sensor pipeline (docker-compose → Minikube) reached a working, verified state as of 2026-07-27/28: Strimzi Kafka cluster, the 8-replica `kafka-tcp-bridge` StatefulSet, the NES worker, and `nes-cli` all run together on one Minikube instance, with `datagen` writing to the `bid` topic and a Kafka-sourced query (`queries/Q1KafkaBridgeTest.yaml`) consuming it correctly end-to-end.

**Why this matters**: NES has no native Kafka source (only TCP/File/Generator are compiled into the worker), so `bridge/kafka_tcp_bridge.py` (one process per Kafka partition, run as `k8s/KafkaTcpBridge.yaml`) re-serves each partition as a TCP stream that NES connects to like any other TCP source.

**Bug found and fixed**: the bridge was appending its own tuple delimiter (`\n`) after `msg.value()`, but datagen's Kafka messages already end in `\n` (confirmed by direct inspection: `msg.value()` ends `b'...1062\n'`). The double delimiter produced a blank line between every real record, which NES's CSV parser rejected ("parsed 1 vs 18 schema fields"), crash-looping the query. Fix: `msg.value().rstrip(TUPLE_DELIMITER) + TUPLE_DELIMITER` in `bridge/kafka_tcp_bridge.py`.

**Separate bug found and fixed across all of `queries/*.yaml`**: every query file was written for docker-compose network aliases (`worker:8080`, `datagen-nebula`) which don't resolve in k8s — the real Service names are `nebula-worker` (k8s/NebulaWorkerService.yaml) and `datagen`. All query files were updated to the real Service names. **Not yet fixed**: `rtracker-nebula` (the latency-tracker TCP sink used by Q1–Q5 and DailyTemperature) has no k8s Service/Deployment at all yet — those queries' sinks will still fail DNS resolution in-cluster until a latency-tracker manifest is added to `k8s/`.

**How to apply**: when adding or debugging a new query file for this k8s setup, always use `nebula-worker:8080`/`datagen`, never the compose-era aliases. When touching `bridge/kafka_tcp_bridge.py`, remember Kafka message values here are not raw/undelimited — they already carry the same trailing newline the direct-TCP `datagen` path produces (confirmed in `infra/datagen_parallel/datagen_batch_new.cpp`: the exact same buffer is written to both the TCP socket and the Kafka producer via `publish_tcp_tuples_now`).

**Also learned**: the real `nes-cli` invocation is `nes-cli -t <file> start` / `status <id>` / `stop <id>` — the `register -x -i` form previously in the README doesn't exist in the current CLI build (was stale from an older version); this has been corrected in README.md.

Related: [[docker-build-network-sandbox]]
