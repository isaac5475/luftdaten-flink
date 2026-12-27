---
name: system-architecture
description: Cloud (Flink/K8s) vs edge (NebulaStream/Containernet) system setup being compared in the thesis benchmark
metadata: 
  node_type: memory
  type: project
  originSessionId: 82478b60-b818-490f-af7d-8a00a3b1df43
  modified: 2026-07-29T15:15:17.661Z
---

Cloud side (primary focus, most mature): datagen (k8s Job) → Kafka (Strimzi, KRaft, topic "bid", 8 partitions, single broker `my-cluster-dual-role-0`) → Flink job (FLIP-27 KafkaSource) → parse/filter/watermark/keyBy/window/aggregate → rtracker (TCP sink port 9000, computes latency from embedded datagenTimestamp). Runs on Minikube (docker driver) + Flink Kubernetes Operator 1.15.0 (Helm, needs cert-manager) + Flink 1.19, deployed as FlinkDeployment CR `luftdaten-job` with the autoscaler enabled — the autoscaler is the object of study, not incidental.

Edge side, Containernet variant (less mature): NebulaStream on Containernet (Mininet+Docker) — 3 NES workers (node1-3, 10.1.1.1-3) + nebuli CLI node (10.1.1.10) on an OVS switch, TCLink for injecting latency/bandwidth constraints. Queries submitted via nes-cli with YAML query/topology files.

Edge side, k8s variant (as of 2026-07-29, now substantially more mature): a full benchmark-automation pipeline was built at `/home/murat/BA/NS`, mirroring the cloud side's run.sh/run_all_jobs.sh/utils/*.sh structure and the same Q1-Q5 label naming for cross-project comparability. Stack: Minikube + Strimzi Kafka (same cluster name/namespace as the cloud side, see below) + nebula-worker/nebula-cli (Deployments, public `nebulastream/worker`/`nebulastream/nes-cli` images) + a new kafka-tcp-bridge StatefulSet (8 replicas, one Kafka partition each, re-served as TCP since NES has no native Kafka source — required because NES only compiles in TCP/File/Generator sources) + rtracker-nebula (same latency-tracker submodule/binary as the cloud side's rtracker, just renamed and given its own hostPath so logs don't collide). Q1-Q5 were ported to NES query YAML earlier and are now routed through the Kafka bridge (previously sourced directly from datagen via TCP) for architectural parity with the cloud side's always-Kafka pipeline. **Both projects currently target the SAME shared Minikube cluster and Kafka cluster name/namespace by design — never run both projects' run.sh concurrently, they will fight over the same "bid" topic.** See [[nebula-pipeline-gotchas]] for the concrete bugs found getting this working (several only surfaced via live testing, not static review) and [[open-items]] for what's still unresolved.

Both datagen and rtracker are supervisor-provided, imported as git submodules (infra/datagen_parallel, infra/latency-tracker) — not authored by Murat, so their internal behavior isn't always documented and sometimes needs empirical reverse-engineering (see [[datagen-burst-semantics]]). Both submodules are pinned to the identical commit in both luftdaten-flink and NS repos with byte-identical Dockerfiles, so images built for one project are safe to retag and reuse for the other in a pinch (see [[nebula-pipeline-gotchas]]).

**Why:** the cloud side used to be far more developed/tested than the edge side — this gap has narrowed significantly on the k8s variant specifically, but the Containernet variant's maturity is unchanged.
**How to apply:** if asked to extend the benchmark, check which side (cloud/edge) AND which edge variant (k8s/Containernet) an idea targets before calibrating effort expectations — the k8s edge variant now has a working end-to-end pipeline (Q1-Q4 confirmed via live runs; Q5 still has an open latency-data issue), while Containernet and NES SQL-dialect exploratory work remains less mature.
