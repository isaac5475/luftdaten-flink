---
name: thesis-overview
description: "Core identity and research question of Murat's BA thesis on edge processing for bursty stream workloads"
metadata: 
  node_type: memory
  type: project
  originSessionId: 82478b60-b818-490f-af7d-8a00a3b1df43
  modified: 2026-07-25T10:46:34.374Z
---

Thesis: "Evaluating the Role of Edge Processing for Mitigating Bursty Workloads in Adaptive Stream Processing" — Bachelor's thesis, TU Berlin DIMA group. University server: cloud-40.dima.tu-berlin.de. Supervisor is involved with NebulaStream development.

Research question: cloud-side reactive autoscaling has an inherent reaction delay (detect → average metrics → decide → restart with new parallelism). If a burst is shorter than that cycle, the autoscaler can't help. The thesis asks whether/how edge processing mitigates demand spikes that cloud-only autoscaling handles poorly, via a benchmark comparing cloud-only vs. edge processing on semantically-matched queries.

Gap filled: existing autoscaler comparisons (DS2, Dhalion, Varga) are cloud-only/Flink-centric. Novel contribution here: benchmark comparing cloud-only vs. edge processing of demand spikes.

Related work already reviewed — don't re-research unless asked: Theodorakis et al. "Measuring stream processing systems adaptability under dynamic workloads" (AI-SPS index, closest methodological match); Karimov/Rabl/Katsifodimos "Benchmarking Distributed Stream Processing Engines" (ICDE 2018); Geldenhuys et al. "Daedalus"; Floratou et al. "Dhalion"; edge-specific: RASK (arXiv 2510.06882), proactive GRU/transfer-learning edge autoscaling (arXiv 2507.14597), EDGEWISE (USENIX ATC 2019), resource-aware edge scheduling (arXiv 1912.09088), Node-RED edge→cloud offloading (arXiv 1810.11287).

Systems compared in detail: [[system-architecture]]. Reverse-engineered load-generator semantics: [[datagen-burst-semantics]]. Dataset: [[dataset-sps30]]. Results so far: [[empirical-findings]].

**Why:** this framing is what every experiment design and metric choice should be justified against.
**How to apply:** when Murat asks about experiment design, metric choice, or "is X worth measuring," check it against the RQ (does it illuminate the burst-duration-vs-autoscaler-reaction-cycle relationship?) before suggesting scope expansions.
