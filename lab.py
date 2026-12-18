"""Build the April replay and publish only completed runs."""

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from time import perf_counter

import duckdb
from catboost import CatBoostClassifier

from engine import SCHEMA, apply_batch, reconcile
from scenarios import PERIOD, WARM, deliveries

ROOT = Path(__file__).resolve().parent
OUT = ROOT / "out"


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def save(path, content):
    tmp = path.with_suffix(path.suffix + ".partial")
    tmp.write_text(content, encoding="utf8")
    os.replace(tmp, path)


def replay(folder, size, seed, model, fail_day=None):
    added = 0
    with duckdb.connect(str(folder / "lab.duckdb")) as c:
        c.execute("SET threads=4")
        c.execute(SCHEMA)
        for d, raw, truth in deliveries(size, seed):
            added += apply_batch(
                c, d, raw, truth, model, fail_before_commit=(d == fail_day)
            )
            if d in (-1, 6, 13, 20, 27):
                print("Processing day", d + 1, "of", PERIOD, flush=True)
        reconcile(c, (WARM + PERIOD) * size)
        print("New partitions:", added)
        print(
            c.sql("""select count(*) as batches,sum(received) as received,sum(accepted) as accepted,
            sum(rejected) as rejected,sum(duplicates) as duplicates from offsets""")
        )
    return added


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--size", type=int, default=3000, help="Payments/day (500..50000)"
    )
    parser.add_argument("--seed", type=int, default=17)
    parser.add_argument(
        "--fail-day",
        type=int,
        help="Inject failure before commit of a new partition (0..27)",
    )
    args = parser.parse_args()
    if not 500 <= args.size <= 50000 or not 0 <= args.seed <= 75:
        parser.error("Expected 500..50000 payments/day and seed 0..75")
    if args.fail_day is not None and args.fail_day not in range(PERIOD):
        parser.error("Expected fail-day 0..27")
    cbm = OUT / "fraud.cbm"
    if not cbm.exists():
        subprocess.run([sys.executable, str(ROOT / "run.py")], check=True)
    # A changed source contract, engine or serialized model starts a new line of history.
    identity = {
        "size": args.size,
        "seed": args.seed,
        "model": sha(cbm),
        "code": {
            p: sha(ROOT / p)
            for p in [
                "scenarios.py",
                "bank.py",
                "report.py",
                "engine.py",
                "asof.sql",
                "lab.py",
                "evaluation.py",
            ]
        },
    }
    key = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()[:16]
    folder = OUT / "labs" / key
    folder.mkdir(parents=True, exist_ok=True)
    print("Run", key, flush=True)
    frozen = folder / "frozen.cbm"
    if not frozen.exists():
        shutil.copyfile(cbm, frozen)
    if sha(frozen) != identity["model"]:
        raise ValueError("Unexpected model checksum")
    save(folder / "manifest.json", json.dumps(identity, indent=2))
    started = perf_counter()
    model = CatBoostClassifier().load_model(str(frozen))
    added = replay(folder, args.size, args.seed, model, args.fail_day)
    elapsed = perf_counter() - started
    print("Replay and reconciliation:", round(elapsed, 2), "s", flush=True)
    from evaluation import publish

    with duckdb.connect(str(folder / "lab.duckdb"), read_only=True) as c:
        c.execute("SET threads=4")
        html = publish(c, folder, key, identity)
    save(folder / "Control.html", html)
    save(
        folder / "last_run.json",
        json.dumps({"new_partitions": added, "replay_seconds": elapsed}),
    )
    save(OUT / "Control.html", html)
    save(OUT / "current.txt", key)
    print("Open", OUT / "Control.html")


if __name__ == "__main__":
    main()
