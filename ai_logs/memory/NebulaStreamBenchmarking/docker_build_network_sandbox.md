---
name: docker-build-network-sandbox
description: "docker build RUN steps (pip install etc.) fail with DNS resolution errors in this environment, even with sandbox disabled — workaround is to layer FROM an already-built image instead of rebuilding from scratch"
metadata: 
  node_type: memory
  type: project
  originSessionId: 5c2b5c40-e99e-456f-91f0-bd502f8c5322
  modified: 2026-07-27T22:04:17.831Z
---

In this environment, `docker build` steps that need network access (e.g. `pip install confluent-kafka` in `bridge/Dockerfile`) reliably fail with `Temporary failure in name resolution`, even when the Bash tool call sets `dangerouslyDisableSandbox: true`. Confirmed this is not Bash-tool sandboxing: a plain `docker run python:3.12-slim pip install ...` fails identically. DNS itself resolves (`getent hosts pypi.org` / `files.pythonhosted.org` succeed) but only returns IPv6 (`2a04:4e42:...`) addresses — Docker's default bridge network has no IPv6 route, so containers can't actually connect.

**Why this matters**: any Dockerfile change here that touches a `RUN pip/apt/npm install` step will fail to rebuild via a normal `docker build`, wasting time on retries (`--no-cache` doesn't help — it's not a cache problem).

**How to apply**: when only the non-install parts of a Dockerfile changed (e.g. just the `COPY`ed application code), don't rebuild from the original base image — write a tiny throwaway Dockerfile `FROM <already-built-image-with-deps-installed>` that just does the `COPY`, and build that instead. This reuses the already-installed dependency layer without needing network access at all. Only reach for a full rebuild-from-scratch if the dependency list itself changed, and expect to need actual network troubleshooting (or ask the user to run the build themselves) at that point.

Related: [[kafka-bridge-k8s-migration]]
