#!/usr/bin/env python3
"""Re-render every thesis figure for the datarate_* suites of both systems.

    venv/bin/python3 render_thesis_figures.py [--jobs 6] [--only F-Auto]

Presentation only: every figure is drawn by the existing plot scripts, from the
same archived data, through the same loaders. This script decides WHICH figure
is drawn from WHICH run directory, names the file after what it shows, and
checks that the two agree.

Output goes to <suite>/figures/:
    <setup>_<Q>_timeline.pdf          one query, e.g. F-Static_Q1_timeline.pdf
    <setup>_Q4-Q5_timeline.pdf        the two sliding-window queries overlaid
    <setup>_shared_conditions.pdf     offered load / parallelism / memory, once
                                      per suite (Flink suites only)
plus MANIFEST.tsv: file -> source run directory -> query, so a figure's
provenance can be checked without opening it.

Setup and query are read from each run's run_metadata, not from the directory
name, and the two are required to agree: a draft once captioned a Q3 figure as
Q2 and a Q4/Q5 overlay as Q2, and the file name is the last place that kind of
mix-up can still be caught mechanically.
"""
import argparse
import glob
import json
import os
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))
NES_REPO = os.path.join(os.path.dirname(HERE), "NebulaStreamBenchmarking")

REPOS = {
    "flink": HERE,
    "nes": NES_REPO,
}

# Under a fixed parallelism, parallelism and memory are drawn once per suite by
# plot_suite_common.py, so the per-query Flink-static figure leaves them out --
# the same panel set the draft used. Under the autoscaler they vary per query
# and stay in.
STATIC_PANELS = "input,backlog,backpressure,cpu,latency"


def python_for(repo):
    venv = os.path.join(repo, "venv", "bin", "python3")
    return venv if os.path.exists(venv) else sys.executable


def metadata(qdir):
    files = sorted(glob.glob(os.path.join(qdir, "run_metadata", "*.json")))
    if not files:
        return {}
    with open(files[-1]) as fh:
        return json.load(fh) or {}


def query_of(meta):
    name = meta.get("query_name") or meta.get("entry_class", "").rsplit(".", 1)[-1]
    return name or None


def setup_of(system, meta, qdir):
    if system == "flink":
        flag = meta.get("autoscaler_enabled")
        if flag is None:
            return None
        return "F-Auto" if flag else "F-Static"
    # NebulaStream: the distributed topology names its workers
    # nebula-worker-<N>-<rs>-<id>; the single-worker one nebula-worker-<rs>-<id>.
    res = sorted(glob.glob(os.path.join(qdir, "resources*.csv")))
    numbered = False
    if res:
        with open(res[-1]) as fh:
            numbered = any(re.search(r",nebula-worker-\d+-[a-z0-9]+-[a-z0-9]+,", line)
                           for line in fh)
    return "NES-Dist" if numbered else "NES-Single"


def has_latency(qdir):
    return any(os.path.exists(os.path.join(qdir, n))
               for n in ("latency_output.log", "latency_output.log.gz"))


def plan(only, subdir="figures", suites=None):
    """[(label, cmd, cwd, out, sources, query)] for every figure to draw."""
    jobs, problems = [], []
    for system, repo in REPOS.items():
        found = sorted(glob.glob(os.path.join(repo, "benchmark_results", "datarate_*")))
        if suites:
            found = [os.path.join(repo, "benchmark_results", n) for n in suites
                     if os.path.isdir(os.path.join(repo, "benchmark_results", n))]
        for suite in found:
            if not os.path.isdir(suite):
                continue
            outdir = os.path.join(suite, subdir)
            per_q = {}
            setups = set()
            for qdir in sorted(glob.glob(os.path.join(suite, "Q*"))):
                if not os.path.isdir(qdir):
                    continue
                if not has_latency(qdir):
                    problems.append(f"skipped (no latency data): {qdir}")
                    continue
                meta = metadata(qdir)
                query = query_of(meta)
                if query != os.path.basename(qdir):
                    problems.append(f"MISMATCH: {qdir} holds run_metadata for {query!r}")
                    continue
                setup = setup_of(system, meta, qdir)
                if setup is None:
                    problems.append(f"skipped (cannot tell setup): {qdir}")
                    continue
                setups.add(setup)
                q = query[:2]
                per_q[q] = qdir
                out = os.path.join(outdir, f"{setup}_{q}_timeline.pdf")
                cmd = [python_for(repo), os.path.join(repo, "plot_benchmark_timeline.py"),
                       qdir, "-o", out]
                if setup == "F-Static":
                    cmd += ["--panels", STATIC_PANELS]
                jobs.append((setup, cmd, repo, out, [qdir], query))
            if len(setups) > 1:
                problems.append(f"MIXED SETUPS in one suite {suite}: {sorted(setups)}")
                continue
            if not setups:
                continue
            setup = setups.pop()
            if "Q4" in per_q and "Q5" in per_q:
                out = os.path.join(outdir, f"{setup}_Q4-Q5_timeline.pdf")
                # The overlay lives in the Flink repo and reads either system.
                cmd = [python_for(HERE), os.path.join(HERE, "plot_query_overlay.py"),
                       per_q["Q4"], per_q["Q5"], "-o", out]
                jobs.append((setup, cmd, HERE, out, [per_q["Q4"], per_q["Q5"]],
                             "Q4SlidingWindowFilterSPS30+Q5SlidingWindowExtendedAverageFilter"))
            if system == "flink" and len(per_q) >= 2:
                out = os.path.join(outdir, f"{setup}_shared_conditions.pdf")
                cmd = [python_for(HERE), os.path.join(HERE, "plot_suite_common.py"),
                       suite, "-o", out]
                jobs.append((setup, cmd, HERE, out, [suite], "+".join(sorted(per_q))))
    if only:
        jobs = [j for j in jobs if j[0] in only]
    return jobs, problems


def run(job):
    setup, cmd, cwd, out, sources, query = job
    os.makedirs(os.path.dirname(out), exist_ok=True)
    proc = subprocess.run(cmd, cwd=cwd, capture_output=True, text=True)
    return job, proc.returncode, (proc.stdout + proc.stderr).strip()


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--jobs", type=int, default=6)
    ap.add_argument("--only", nargs="*", default=None,
                    help="restrict to these setups (F-Static F-Auto NES-Single NES-Dist)")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--suite", nargs="*", default=None,
                    help="suite directory names under benchmark_results/ (either repo) "
                    "instead of every datarate_* suite, e.g. a nes_3worker_* suite")
    ap.add_argument("--subdir", default="figures",
                    help="output directory inside each suite (default: figures). "
                    "Use another name to keep a previous set for comparison.")
    args = ap.parse_args()

    jobs, problems = plan(args.only, args.subdir, args.suite)
    for p in problems:
        print(p)
    if args.dry_run:
        for setup, cmd, cwd, out, sources, query in jobs:
            print(f"{out}\n    <- {query} from {', '.join(sources)}")
        return

    manifests = {}
    failed = 0
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        for job, rc, log in pool.map(run, jobs):
            setup, cmd, cwd, out, sources, query = job
            ok = rc == 0 and os.path.exists(out) and os.path.getsize(out) > 0
            failed += not ok
            size = os.path.getsize(out) // 1024 if os.path.exists(out) else 0
            print(f"{'ok  ' if ok else 'FAIL'} {size:6d} KB  {out}", flush=True)
            if log and (not ok or "warning" in log):
                print("      " + log.replace("\n", "\n      "))
            if ok:
                manifests.setdefault(os.path.dirname(out), []).append(
                    (os.path.basename(out), query, ";".join(sources)))
    for outdir, rows in manifests.items():
        with open(os.path.join(outdir, "MANIFEST.tsv"), "w") as fh:
            fh.write("file\tquery\tsource\n")
            for row in sorted(rows):
                fh.write("\t".join(row) + "\n")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
