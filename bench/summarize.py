"""Summarizes ferrite-bench JSON lines: median (min-max) per configuration.

Runs with different client thread counts are separate configurations. Schema 1
reports have no `threads` field; they were all single-threaded. Runs with
--txn, --settle or --ferrite-opt get their own column per combination.

Usage: python bench/summarize.py RESULTS.jsonl
"""

import json
import statistics
import sys
from collections import defaultdict


def label(r):
    """Column name: the engine plus every flag that makes runs incomparable."""
    name = r["engine"]
    if r.get("txn"):
        name += " (txn)"
    if r.get("settle"):
        name += " (settle)"
    opts = r.get("ferrite_opts")
    if opts:
        name += " (" + ", ".join(f"{k}={v}" for k, v in sorted(opts.items())) + ")"
    return name


def main(path):
    runs = defaultdict(list)
    with open(path, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            key = (r["workload"], r["durability"], r["num_keys"], r.get("threads", 1))
            runs[key, label(r)].append(r)

    engines = sorted({engine for _, engine in runs})
    for title, pick, fmt in [
        ("Throughput, ops/s", lambda r: r["throughput_ops_per_sec"], "{:,.0f}"),
        ("p99 latency, us", lambda r: max(s["p99_ns"] for s in r["latency"].values()) / 1e3, "{:,.1f}"),
        ("Disk usage, MiB", lambda r: r["disk_bytes"] / 2**20, "{:,.1f}"),
    ]:
        print(f"\n## {title}\n")
        print("| workload | durability | keys | threads | " + " | ".join(engines) + " |")
        print("|---|---|---|---|" + "---|" * len(engines))
        for key in sorted({key for key, _ in runs}, key=lambda k: (k[1], k[2], k[0], k[3])):
            cells = []
            for engine in engines:
                values = [pick(r) for r in runs.get((key, engine), [])]
                if not values:
                    cells.append("-")
                    continue
                cell = fmt.format(statistics.median(values))
                if title.startswith("Throughput"):
                    cell += f" ({fmt.format(min(values))}-{fmt.format(max(values))})"
                cells.append(cell)
            print(f"| {key[0]} | {key[1]} | {key[2]:,} | {key[3]} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    main(sys.argv[1])
