---
name: environment-gotchas
description: cloud-40 server and tooling quirks that cost hours to diagnose — check before assuming a systemic/architectural problem
metadata: 
  node_type: memory
  type: project
  originSessionId: 82478b60-b818-490f-af7d-8a00a3b1df43
  modified: 2026-07-25T10:48:08.967Z
---

Working environment: shared university server `cloud-40.dima.tu-berlin.de` (1.5TB RAM, 48 CPU), 947-day uptime. Migrated here from a local laptop (15.6GB RAM) after repeated OOM freezes running Minikube+IntelliJ+browser together.

- **Minikube is Docker-in-Docker — check `docker stats minikube`, not host `free -h`, when the cluster misbehaves broadly.** Cascading pod failures across Kafka/Strimzi/everything simultaneously were traced to the *inner* Docker daemon OOM-killing under the outer container's own memory limit, even though the host itself was fine. Fix in place: `minikube start --cpus=16 --memory=32g`.
- **`docker build` hangs indefinitely on this server** (stalls on trivial steps like loading .dockerignore) due to BuildKit instability + orphaned `docker-buildx` processes (some owned by root) competing for the shared builder. Standing fix: `DOCKER_BUILDKIT=0` on every build (hardcoded in run.sh). Check `ps aux | grep buildx` and kill stragglers before building if issues recur.
- **Shared server — don't assume high load average is yours.** Other users' processes are visible in `top`.
- **PID-file locking is unsafe here** — 947-day uptime means PIDs recycle, so a naive `kill -0 $(cat pidfile)` guard can match an unrelated live process. Use `flock` (kernel-level, tied to an open fd) instead — this is what run.sh's single-instance guard uses.
- **Default login shell was `sh` not `bash`** on this account — fixed via `chsh -s /bin/bash`; if a fresh shell shows `source: not found` or `.bashrc` full of `shopt` errors, this is why.
- **User-level tool installs** live in `~/bin` and `~/.local/bin` — PATH does not search recursively, so nested extraction (e.g. helm unpacked to `~/bin/helm/helm`) silently fails to be found.
- **Never measure throughput through a component that is itself rate-limited by the system under test** — measuring bandwidth via `dd` through the rate-limited datagen showed "10MB/s" and was wrongly read as a Minikube network ceiling; `iperf3` between pods showed 33.3 Gbit/s, network was never the bottleneck.
- Kafka: CLI tool renamed in Kafka 4.x (`kafka.tools.GetOffsetShell` → `bin/kafka-get-offsets.sh`); Strimzi CRDs on this cluster use `apiVersion: kafka.strimzi.io/v1` (not v1beta2); `kubectl` discovery cache (`~/.kube/cache/discovery/`) must be cleared after installing new CRDs or "no matches for kind" persists.
- NebulaStream prebuilt worker images can SIGILL instantly with no log output on AVX-512-incapable CPUs (image appears built with `-march=native` on an AVX-512 machine) — check `lscpu | grep -i avx512` before debugging further. Not yet re-verified on cloud-40.

Standing operational invariants (still true as of 2026-07-25, check before every run):
- Topic recreation always implies deleting the consumer group and redeploying Flink, in that order.
- Every sink `String.format` must end with `\n` (writeToSocket has no record separator).
- `DOCKER_BUILDKIT=0` for all builds.
- All logging timestamps in UTC (k8s event `.lastTimestamp` is UTC; local script timestamps must match or correlation breaks).
- `set +e` as the first line inside every background monitoring subshell (`set -e` is inherited into background subshells and a single failed early `kubectl exec` silently kills the whole logging loop).
- After `minikube delete`, everything must be reinstalled from scratch: images, ServiceAccount, Flink Operator, Strimzi, Kafka cluster, topic.
- Pre-run checklist: no orphaned `run.sh`/`kafka-consumer-groups` processes; `docker stats minikube` well under limit; no pods in CrashLoop/high restarts; `grep -c entryClass k8s/FlinkDeployment.yaml` == 1; `kubectl logs job/datagen-run | head -5` shows the effective config and confirms the dataset actually loaded.

**Why:** these gotchas look like architecture/capacity problems at first glance but are actually server/tooling quirks specific to cloud-40 — misdiagnosing them wastes hours (this happened repeatedly).
**How to apply:** when something fails in a way that "shouldn't happen" (cascading pod failures, hung builds, phantom orphaned processes, throughput ceilings), check this list before proposing an architectural fix.
