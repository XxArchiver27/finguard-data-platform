"""Sensitivity across repeat simulations, not holdout real-world evidence."""

import argparse
import json
import subprocess
import sys

import pandas as pd

from lab import OUT, ROOT

SEEDS = (17, 31, 43, 59, 71)


def run(size, seed):
    subprocess.run(
        [
            sys.executable,
            str(ROOT / "lab.py"),
            "--size",
            str(size),
            "--seed",
            str(seed),
        ],
        check=True,
    )
    folder = OUT / "labs" / (OUT / "current.txt").read_text()
    result = json.loads((folder / "metrics.json").read_text())
    assert (result["seed"], result["size"]) == (seed, size)
    df = pd.read_csv(folder / "policy_daily.csv")
    rows = []
    for k, g in df.groupby("capacity"):
        daily = g.pivot(index="day", columns="strategy", values="reviews")
        if not daily.eq(daily.amount, axis=0).all().all():
            raise ValueError("Unequal workload")
        by = g.groupby("strategy").sum(numeric_only=True)
        row = {
            "seed": seed,
            "capacity": k,
            "operations": size * 28,
            "reviews": int(by.loc["network", "reviews"]),
        }
        for phase, start, end in [
            ("all", 0, 28),
            ("normal", 0, 14),
            ("shared", 14, 21),
            ("rotation", 21, 28),
        ]:
            mat = g.pivot(
                index="day", columns="strategy", values="selected_fraud_kop"
            ).iloc[start:end]
            row[phase] = round(float((mat.network - mat.exposure).sum()) * 0.7 / 100, 2)
        row["extra_tp"] = int(by.loc["network", "tp"] - by.loc["exposure", "tp"])
        rows.append(row)
    return rows


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--size", type=int, default=3000)
    args = p.parse_args()
    results = []
    # Finish on the canonical run so the desk opens there.
    for seed in (*SEEDS[1:], SEEDS[0]):
        results.extend(run(args.size, seed))
    table = pd.DataFrame(results).sort_values(["capacity", "seed"])
    table.to_csv(OUT / "robustness.csv", index=False)
    print(table.to_string(index=False))
