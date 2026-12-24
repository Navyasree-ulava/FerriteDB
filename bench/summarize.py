"""Summarizes ferrite-bench JSON lines: median (min-max) per configuration.

Runs with different client thread counts are separate configurations. Schema 1
reports have no `threads` field; they were all single-threaded. Runs with
--txn, --settle or --ferrite-opt get their own column per combination.

Usage: python -B bench/summarize.py RESULTS.jsonl
       python bench/summarize.py --paired RESULTS.jsonl
       python bench/summarize.py --versus BASELINE RESULTS.jsonl

--versus compares every configuration, of any engine, against BASELINE, given
as ENGINE or ENGINE:key=value,key=value (the engine options of the baseline
runs), for example rocksdb:block_cache_bytes=67108864,bloom_bits_per_key=10.
Runs are paired as in --paired.

--paired prints, for every configuration that has a baseline of the same
engine without overrides (e.g. ferritedb with blob_value_threshold against
plain ferritedb), the median of the per-repetition ratios. The n-th run of a
configuration is paired with the n-th run of its baseline, so results must
come from one interleaved file (bench/run-blobs.sh). Ratios above 1 are
better for throughput and worse for p99, disk and write amplification. Every
row is printed, losses included.

--timeline FILE [N] prints a compact text view of the per-interval timeline
(`--interval-ms`) of one run: the Nth line of FILE that has one (default: the
last), as per-second summaries, the intervals where write p99 or stall time
spiked, and the total time stalled.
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


def p999_us(r):
    return max(s["p999_ns"] for s in r["latency"].values()) / 1e3


def space_amp(r):
    """Disk bytes per logical byte (keys x (key + value)). Overstated for
    fillrandom, whose repeated keys make the live data smaller."""
    logical = r["num_keys"] * (r["key_size"] + r["value_size"])
    return r["disk_bytes"] / logical


def paired(path, versus=None):
    runs = defaultdict(list)  # (group, label) -> runs in file order
    with open(path, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            runs[group_key(r), label(r)].append(r)
    metrics = [
        ("throughput", lambda r: r["throughput_ops_per_sec"]),
        ("p99", p99_us),
        ("p99.9", p999_us),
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
        if versus:
            engine, _, opts = versus.partition(":")
            key = "rocksdb_opts" if engine == "rocksdb" else "ferrite_opts"
            base_run = dict(rs[0], engine=engine, ferrite_opts=None, rocksdb_opts=None)
            base_run[key] = dict(o.split("=", 1) for o in opts.split(",") if o)
            base_name = label(base_run)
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


def timeline(path, which=-1):
    """Prints one run's timeline. See the module docstring."""
    runs = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            r = json.loads(line)
            if r.get("timeline"):
                runs.append(r)
    if not runs:
        sys.exit(f"{path}: no run with a timeline (run ferrite-bench with --interval-ms)")
    r = runs[which]
    t = r["timeline"]
    ms = t["interval_ms"]
    ops = t["ops"]
    p99 = t["write_p99_us"]
    mx = t["write_max_us"]
    l0 = t.get("l0_files", [])
    stall = t.get("stall_micros", [])
    n = len(ops)
    print(f"{label(r)} / {r['workload']}  threads={r.get('threads', 1)}  "
          f"{n} intervals of {ms} ms  {r['throughput_ops_per_sec']:,.0f} ops/s")

    per = max(1, round(1000 / ms))
    cols = "sec | ops/s | write p99 us | write max us"
    if l0:
        cols += " | L0 max"
    if stall:
        cols += " | stall ms"
    print("\n" + cols)
    for s0 in range(0, n, per):
        sl = slice(s0, s0 + per)
        row = [f"{s0 * ms / 1000:g}", f"{sum(ops[sl]) * 1000 / (ms * len(ops[sl])):,.0f}",
               f"{max(p99[sl]):,}", f"{max(mx[sl]):,}"]
        if l0:
            row.append(str(max(l0[sl])))
        if stall:
            row.append(f"{sum(stall[sl]) / 1000:,.1f}")
        print(" | ".join(row))

    positive = sorted(v for v in p99 if v)
    p99_med = positive[len(positive) // 2] if positive else 0
    spikes = [i for i in range(n)
              if (p99_med and p99[i] > 5 * p99_med) or (stall and stall[i] > 0)]
    print(f"\nSpikes: intervals with write p99 > 5x the median ({p99_med:,} us)"
          + (" or any stall" if stall else ""))
    for i in spikes[:30]:
        extra = f"  stall {stall[i] / 1000:,.1f} ms" if stall else ""
        extra += f"  L0 {l0[i]}" if l0 else ""
        print(f"  t={i * ms / 1000:7.2f}s  ops {ops[i]:>7,}  p99 {p99[i]:>9,} us  "
              f"max {mx[i]:>9,} us{extra}")
    if len(spikes) > 30:
        print(f"  ... and {len(spikes) - 30} more")
    if not spikes:
        print("  none")

    empty = sum(1 for o in ops if o == 0)
    med = sorted(ops)[n // 2]
    print(f"\nEmpty intervals: {empty} of {n}.  "
          f"Worst interval ops / median: {min(ops) / med if med else 0:.2f}.  "
          f"Largest write p99: {max(p99):,} us.")
    if stall:
        print(f"Total time stalled: {sum(stall) / 1000:,.1f} ms "
              f"({sum(stall) / 1e6 / r['elapsed_secs']:.1%} of the timed phase)")
    else:
        print("Total time stalled: not available for this engine")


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
    if sys.argv[1] == "--timeline":
        timeline(sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else -1)
    elif sys.argv[1] == "--versus":
        paired(sys.argv[3], versus=sys.argv[2])
    elif sys.argv[1] == "--paired":
        paired(sys.argv[2])
    else:
        main(sys.argv[1])
