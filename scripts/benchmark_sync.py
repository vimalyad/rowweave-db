"""Measure serialized two-peer sync through the local RowWeave adapter."""

import argparse
import json
import math
from pathlib import Path
import statistics
import sys
from time import perf_counter_ns

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from adapter.adapter import Engine, _find_binary


def measure(size, samples, warmup, write):
    engine = Engine()
    try:
        schema = [
            "CREATE TABLE items (id TEXT PRIMARY KEY, revision INTEGER)",
            "CREATE INDEX by_revision ON items(revision)",
            "CREATE TABLE archive (id TEXT PRIMARY KEY, label TEXT)",
            "CREATE INDEX by_label ON archive(label)",
        ]
        for peer in ("a", "b"):
            engine.open_peer(peer)
            engine.apply_schema(peer, schema)
        for i in range(size):
            engine.execute("a", f"INSERT INTO items (id, revision) VALUES ('r{i}', 0)")
            engine.execute("a", f"INSERT INTO archive (id, label) VALUES ('r{i}', 'x{i}')")
        engine.sync("a", "b")

        durations = []
        for step in range(1, warmup + samples + 1):
            if write:
                engine.execute("a", f"UPDATE items SET revision = {step} WHERE id = 'r0'")
            start = perf_counter_ns()
            engine.sync("a", "b")
            elapsed = perf_counter_ns() - start
            if step > warmup:
                durations.append(elapsed)

        if engine.snapshot_hash("a") != engine.snapshot_hash("b"):
            raise RuntimeError("replicas diverged")
        state = engine.snapshot_state("b")
        if any(len(state[table]) != size for table in ("items", "archive")):
            raise RuntimeError("unexpected row count")
        row = next(r for r in state["items"] if r["id"] == "r0")
        if row["revision"] != (warmup + samples if write else 0):
            raise RuntimeError("missing revision")
        durations.sort()
        return {
            "profile": Path(_find_binary()).parent.name,
            "rows_per_table": size,
            "workload": "one_update" if write else "no_op",
            "samples": samples,
            "warmup": warmup,
            "median_us": round(statistics.median(durations) / 1000, 2),
            "p95_us": round(durations[math.ceil(samples * 0.95) - 1] / 1000, 2),
            "syncs_per_second": round(samples * 1e9 / sum(durations), 2),
        }
    finally:
        engine.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", nargs="+", type=int, default=[100, 1000])
    parser.add_argument("--samples", type=int, default=100)
    parser.add_argument("--warmup", type=int, default=10)
    args = parser.parse_args()
    if min(args.sizes) < 1 or args.samples < 1 or args.warmup < 0:
        parser.error("sizes and samples must be positive, warmup must be nonnegative")
    for size in args.sizes:
        for write in (False, True):
            print(json.dumps(measure(size, args.samples, args.warmup, write)))


if __name__ == "__main__":
    main()
