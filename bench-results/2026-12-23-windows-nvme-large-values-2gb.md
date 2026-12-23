# Large values at 2 GB: blobs off against on, 2026-12-23

**Not a publishable result**, for the same reasons as the
[Phase 1 baseline](2026-12-08-windows-nvme.md), and only 3 repetitions.
Power source not verified during the run (the charger has dropped to battery
between runs on this laptop before), so absolute speeds are indicative only and
the paired, interleaved ratios are what to read. `main` at `6906371`, 16 KiB values, 130,944 keys (2 GB of logical
data), buffered writes, `blob_value_threshold=512` against off, the two
interleaved. Raw reports: `2026-12-23-windows-nvme-large-values-2gb.jsonl`.

This follows the [256 MB run](2026-12-23-windows-nvme-large-values.md), which
could not show any benefit because the data was too small to need much
compaction (write amplification was already at its floor of 2.0). A first
attempt at 4 GB was stopped by the operating system for low memory after one
run and was discarded.

Ratios are the median (min-max) of the three per-repetition ratios of on to off.

| workload | ops/s off | ops/s on | throughput | p99 | write amplification | disk |
|---|---|---|---|---|---|---|
| fillrandom | 4,330 | 7,953 | **1.50** (1.35-1.84) | **0.24** (0.23-0.26) | **0.73** (0.73-0.74) | 1.05 |
| overwrite, settled | 4,165 | 3,412 | **0.83** (0.80-1.35) | 1.11 (1.05-1.14) | 0.88 (0.88-0.91) | 0.91 |
| readrandom, settled | 8,069 | 11,430 | **1.46** (1.42-1.86) | 0.88 (0.85-0.88) | n/a | 1.00 |

Write amplification in absolute terms: fillrandom 3.4-3.5 off, 2.5-2.6 on;
overwrite 4.1-4.3 off, 3.7 on.

## What this shows

- **The expected effect appears once there is enough data.** Writes are 50%
  faster with a quarter less write amplification and a p99 four times lower,
  consistent across all three repetitions. Random reads are 46% faster.
- **Overwrites got slower, not faster.** Throughput is 17% lower in two of three
  repetitions (the third was 1.35), and p99 is 11% higher, even though write
  amplification fell 12%. The engine stats point at garbage collection: one
  overwrite run relocated 3.6 GB of values for about 3 GB of live blob data,
  wrote 5.7 GB of blob files, ended with 77 blob files and 0.5 GB of garbage,
  and spent 24 s stalled. Garbage collection is working hard here, probably too
  hard at the default `blob_gc_age_cutoff` of 0.25. This is a cost to publish
  next to the win, and the cutoff is the first thing to tune.
- **Only against ourselves.** The target in the roadmap (T2) is a comparison
  with RocksDB, default and BlobDB configurations. That has not been run, so T2
  is **not claimed**.
- One value size, one dataset size, three repetitions, Windows only. Smaller
  values, larger data and Linux are still open.
