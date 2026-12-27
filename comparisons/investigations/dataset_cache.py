#!/usr/bin/env python3
"""Load the generator input files once and cache the columns the investigations need.

    venv/bin/python3 comparisons/investigations/dataset_cache.py DATASET_DIR

DATASET_DIR holds copies of /home/docker/dataset from the stopped minikube node
(`docker cp`). Writes DATASET_DIR/cache_{full,part0,part1,part2}.npz with
columns sensor,p1,p2,p0,n1,n05,ts,t,k where k is the 0-based index among the rows
the generator SENDS (line 1 of every file is discarded by datagen). Read-only
with respect to run data.
"""
import os
import sys

import numpy as np
import pandas as pd

COLS = {0: "sensor", 6: "p1", 8: "p2", 9: "p0", 13: "n1", 14: "n05", 15: "ts", 16: "t"}


def load(path):
    df = pd.read_csv(path, header=None, usecols=list(COLS), dtype={0: np.int64, 16: np.int64},
                     float_precision="round_trip")
    df.columns = [COLS[c] for c in sorted(COLS)]
    df = df.iloc[1:].reset_index(drop=True)  # datagen discards line 1
    df["k"] = np.arange(len(df), dtype=np.int64)
    return df


def get(ddir, name):
    """name: 'full' (data.csv) or 'part0'..'part2' (data_0..2.csv)."""
    cache = os.path.join(ddir, f"cache_{name}.npz")
    if os.path.exists(cache):
        z = np.load(cache)
        return pd.DataFrame({c: z[c] for c in z.files})
    src = "data.csv" if name == "full" else f"data_{name[-1]}.csv"
    df = load(os.path.join(ddir, src))
    np.savez(cache, **{c: df[c].to_numpy() for c in df.columns})
    return df


if __name__ == "__main__":
    for n in ("full", "part0", "part1", "part2"):
        d = get(sys.argv[1], n)
        print(n, len(d))
