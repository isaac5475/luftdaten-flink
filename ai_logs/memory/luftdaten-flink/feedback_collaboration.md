---
name: feedback-collaboration-style
description: "How Murat prefers to work — verification discipline, communication style, and directness"
metadata: 
  node_type: memory
  type: feedback
  originSessionId: 82478b60-b818-490f-af7d-8a00a3b1df43
  modified: 2026-07-29T15:16:11.836Z
---

- Verify fixes are actually deployed before continuing to theorize. More than an hour was lost once to a corrected script that had never been rsync'd to the server. When a symptom persists unchanged after an edit, grep for the new code on the server/target environment itself before proposing further theories.
**Why:** in this multi-machine setup (dev machine ↔ cloud-40 ↔ Minikube pods), the assistant's edit and the running system can silently diverge.
**How to apply:** whenever a fix doesn't change observed behavior, check the fix actually landed where it runs before assuming the diagnosis is wrong.

- Murat pushes back when an explanation doesn't match observed data, and has been correct multiple times (e.g. rejecting a datagen port-splitting suggestion; correctly identifying a "shuffled/dead"-looking period as the intended 70/30 burst structure rather than noise).
**Why:** Murat has strong empirical intuition about this system built from direct observation.
**How to apply:** treat pushback as a signal to re-examine the data rather than re-assert the original explanation; don't over-explain past the point Murat has already reasoned through.

- Prefers direct, concrete answers. During long debugging sessions, short actionable next steps beat long hypothesis lists.
**How to apply:** when debugging with Murat, lead with the single most likely next diagnostic step rather than listing many possibilities.

- Speaks Russian and English; technical terms are fine in English either way — no need to translate identifiers/config keys.

- Don't remove or "simplify away" a deliberate-looking design choice uncovered while fixing a bug, without checking why it's there first. While fixing a real race condition in the new NS pipeline's rtracker-nebula restart logic, changed it from "restart every iteration" to "deploy once" to eliminate the race — Murat corrected this: the per-iteration restart is intentional (it's what flushes rtracker's log file for per-query isolation), and the actual fix needed was layering a readiness check on top of the existing restart, not removing the restart.
**Why:** in a script built by porting/adapting another project's pattern, behavior that looks like accidental duplication or an inefficiency worth "cleaning up" can be load-bearing for a reason that isn't obvious from the code alone.
**How to apply:** when a bug fix would require deleting or bypassing existing behavior (not just adding a guard/check around it), ask or flag the tradeoff before applying it, especially in scripts adapted from a working reference implementation.

- Murat runs the benchmark scripts himself in parallel on the real target host (cloud-40) while the assistant works, and expects the assistant to react to that live output rather than duplicate the effort with its own separate test runs against a possibly-shared cluster.
**Why:** Murat's parallel runs surface real bugs faster than a second, redundant verification pass, and running two independent benchmark attempts against the same shared Minikube/Kafka cluster risks the two interfering with each other.
**How to apply:** once Murat is actively driving a live test himself, prioritize fixing what his output shows over launching another background test; confirm before starting a parallel run of a script that touches shared cluster state.
