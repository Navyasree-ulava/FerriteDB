"""Summarizes ferrite-bench JSON lines: median (min-max) per configuration.

Runs with different client thread counts are separate configurations. Schema 1
reports have no `threads` field; they were all single-threaded. Runs with
--txn, --settle or --ferrite-opt get their own column per combination.

Usage: python bench/summarize.py RESULTS.jsonl
       python bench/summarize.py --paired RESULTS.jsonl

--paired prints, for every configuration that has a baseline of the same
engine without overrides (e.g. ferritedb with blob_value_threshold against
plain ferritedb), the median of the per-repetition ratios. The n-th run of a
configuration is paired with the n-th run of its baseline, so results must
come from one interleaved file (bench/run-blobs.sh). Ratios above 1 are
better for throughput and worse for p99, disk and write amplification. Every
row is printed, losses included.
"""

import json
import statistics
import sys
from collections import defaultdict


def label(r, with_opts=True):
    """Column name: the engine plus every flag that makes runs incomparable.
    Without the engine options it names the baseline a run is paired with."""
    name = r["engine"]
    if r.get("txn"):
        name += " (txn)"
    if r.get("settle"):
        name += " (settle)"
    if r.get("compressibility"):
        name += f" (compressibility={r['compressibility']})"
    for field in ("ferrite_opts", "rocksdb_opts") if with_opts else ():
        opts = r.get(field)
        if opts:
            name += " (" + ", ".join(f"{k}={v}" for k, v in sorted(opts.items())) + ")"
    return name


def group_key(r):
    """Runs that measure the same workload; value size and compressibility are part of it."""
    return (
        r["workload"],
        r["durability"],
        r["num_keys"],
        r.get("threads", 1),
        r.get("value_size"),
        r.get("compressibility", 0.0),
    )


def p99_us(r):
    return max(s["p99_ns"] for s in r["latency"].values()) / 1e3


def space_amp(r):
    """Disk bytes per logical byte (keys x (key + value)). Overstated for
    fillrandom, whose repeated keys make the live data smaller."""
    logical = r["num_keys"] * (r["key_size"] + r["value_size"])
    return r["disk_bytes"] / logical


def paired(path):
    runs = defaultdict(list)  # (group, label) -> runs in file order
    with open(path, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            runs[group_key(r), label(r)].append(r)
    metrics = [
        ("throughput", lambda r: r["throughput_ops_per_sec"]),
        ("p99", p99_us),
        ("disk", lambda r: r["disk_bytes"]),
        ("space amp", space_amp),
        ("write amp", lambda r: r.get("write_amplification")),
    ]
    print("| workload | value B | keys | engine / config | n | "
          + " | ".join(f"{m} x" for m, _ in metrics)
          + " | blob garbage MiB | peak RSS x |")
    print("|---|---|---|---|---|" + "---|" * (len(metrics) + 2))
    for (group, name), rs in sorted(
        runs.items(), key=lambda kv: (kv[0][0][0], kv[0][0][4] or 0, kv[0][1])
    ):
        base_name = label(rs[0], with_opts=False)
        if name == base_name or (group, base_name) not in runs:
            continue  # the baseline itself, or nothing to compare against
        base = runs[group, base_name]
        cells = []
        for _, pick in metrics + [("rss", lambda r: r.get("peak_rss_bytes"))]:
            ratios = []
            for a, b in zip(rs, base):
                x, y = pick(a), pick(b)
                if x is not None and y:
                    ratios.append(x / y)
            cells.append(f"{statistics.median(ratios):.2f}" if ratios else "-")
        rss = cells.pop()
        garbage = [
            r["engine_stats"]["blob_garbage_bytes"] / 2**20
            for r in rs
            if r.get("engine_stats")
        ]
        garbage_cell = f"{statistics.median(garbage):,.1f}" if garbage else "-"
        print(f"| {group[0]} | {group[4]} | {group[2]:,} | {name} | {min(len(rs), len(base))} | "
              + " | ".join(cells) + f" | {garbage_cell} | {rss} |")


def main(path):
    runs = defaultdict(list)
    with open(path, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            key = group_key(r)
            runs[key, label(r)].append(r)

    engines = sorted({engine for _, engine in runs})
    for title, pick, fmt in [
        ("Throughput, ops/s", lambda r: r["throughput_ops_per_sec"], "{:,.0f}"),
        ("p99 latency, us", p99_us, "{:,.1f}"),
        ("Disk usage, MiB", lambda r: r["disk_bytes"] / 2**20, "{:,.1f}"),
    ]:
        print(f"\n## {title}\n")
        print("| workload | durability | keys | threads | value B | " + " | ".join(engines) + " |")
        print("|---|---|---|---|---|" + "---|" * len(engines))
        for key in sorted({key for key, _ in runs}, key=lambda k: (k[1], k[2], k[0], k[3], k[4] or 0)):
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
            print(f"| {key[0]} | {key[1]} | {key[2]:,} | {key[3]} | {key[4]} | " + " | ".join(cells) + " |")


if __name__ == "__main__":
    if sys.argv[1] == "--paired":
        paired(sys.argv[2])
    else:
        main(sys.argv[1])
