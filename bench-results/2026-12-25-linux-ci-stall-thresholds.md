# Write stall thresholds, 2026-12-25 (Linux)

How much of FerriteDB's write gap to RocksDB comes from stalling earlier?
FerriteDB slows writers at 8 files in L0 and stops them at 12; RocksDB at 20 and
36. The other relevant defaults match (64 MiB write buffer, compaction at 4
files, 256 MiB first level).

GitHub-hosted runners (4 vCPU, 16 GiB, ext4), one machine per value size, 2 GiB
of data, **2 GiB memory limit** (the earlier comparison used 1 GiB, so do not
mix numbers), buffered writes, one client thread, 5 repetitions. RocksDB is at
its defaults. Ratios are throughput, median (min-max) of per-repetition ratios.
Raw reports: `2026-12-25-linux-ci-stall-thresholds.jsonl`. Shared virtual machines: treat as indicative.

| value | workload | large-value storage | 20/36 against 8/12 | 8/12 against RocksDB | 20/36 against RocksDB | stalled s (8/12 -> 20/36) | write amp (8/12 -> 20/36) |
|---|---|---|---|---|---|---|---|
| 1 KiB | fillrandom | off | 1.23 (1.16-1.34) | 0.57 (0.56-0.62) | 0.68 (0.67-0.84) | 13.0 -> 8.3 | 3.75 -> 3.17 |
| 1 KiB | fillrandom | on | 1.01 (0.99-1.02) | 0.95 (0.90-1.14) | 0.94 (0.91-1.16) | 5.1 -> 5.0 | 2.29 -> 2.29 |
| 1 KiB | overwrite | off | 1.34 (1.11-1.39) | 0.44 (0.41-0.55) | 0.59 (0.56-0.61) | 19.8 -> 10.6 | 4.19 -> 3.30 |
| 1 KiB | overwrite | on | 1.34 (1.30-1.38) | 0.59 (0.55-0.60) | 0.77 (0.76-0.80) | 12.5 -> 5.4 | 2.89 -> 2.47 |
| 1 KiB | ycsb-a | off | 0.89 (0.49-1.36) | 0.67 (0.40-0.68) | 0.59 (0.33-0.62) | 0.0 -> 0.0 | 2.04 -> 2.08 |
| 1 KiB | ycsb-a | on | 0.99 (0.97-1.09) | 0.97 (0.92-1.04) | 0.96 (0.89-1.13) | 0.0 -> 0.0 | 2.08 -> 2.08 |
| 4 KiB | fillrandom | off | 1.34 (1.33-1.40) | 0.53 (0.48-0.54) | 0.72 (0.64-0.74) | 18.0 -> 10.6 | 3.77 -> 2.95 |
| 4 KiB | fillrandom | on | 1.00 (0.99-1.08) | 0.93 (0.83-1.01) | 0.93 (0.85-1.01) | 6.6 -> 6.7 | 2.20 -> 2.20 |
| 4 KiB | overwrite | off | 1.51 (1.26-1.55) | 0.48 (0.37-0.51) | 0.66 (0.58-0.74) | 27.1 -> 16.0 | 4.27 -> 3.24 |
| 4 KiB | overwrite | on | 1.33 (1.17-1.43) | 0.67 (0.63-0.92) | 0.92 (0.84-1.08) | 15.3 -> 7.9 | 2.73 -> 2.36 |
| 4 KiB | ycsb-a | off | 0.79 (0.74-1.11) | 0.58 (0.54-0.88) | 0.55 (0.44-0.65) | 0.0 -> 0.0 | 4.07 -> 4.54 |
| 4 KiB | ycsb-a | on | 1.08 (0.93-1.31) | 0.83 (0.61-1.16) | 0.90 (0.80-1.08) | 0.0 -> 0.0 | 2.87 -> 2.88 |
| 16 KiB | fillrandom | off | 1.22 (1.20-1.26) | 0.53 (0.51-0.56) | 0.65 (0.64-0.68) | 7.3 -> 5.1 | 3.38 -> 2.83 |
| 16 KiB | fillrandom | on | 1.00 (1.00-1.00) | 0.86 (0.83-0.90) | 0.86 (0.83-0.90) | 3.4 -> 3.4 | 2.18 -> 2.18 |
| 16 KiB | overwrite | off | 1.59 (1.39-1.61) | 0.38 (0.36-0.42) | 0.59 (0.58-0.61) | 15.1 -> 6.8 | 4.13 -> 2.81 |
| 16 KiB | overwrite | on | 1.41 (1.40-1.41) | 0.44 (0.44-0.46) | 0.62 (0.61-0.65) | 12.4 -> 6.1 | 2.82 -> 2.37 |
| 16 KiB | ycsb-a | off | 1.23 (1.17-1.25) | 0.41 (0.40-0.41) | 0.50 (0.48-0.51) | 0.3 -> 0.0 | 4.44 -> 3.80 |
| 16 KiB | ycsb-a | on | 1.03 (1.02-1.04) | 0.48 (0.47-0.49) | 0.50 (0.49-0.51) | 0.3 -> 0.0 | 3.03 -> 2.96 |

## What this shows

- **Later stalling helps writes.** In all six write rows without large-value
  storage, 20/36 is 1.2-1.6x faster than 8/12, with about half the stall time
  and less write amplification. With large-value storage it helps overwrites
  (1.3-1.4x) and makes no difference to inserts.
- **It explains only part of the gap.** Without large-value storage FerriteDB at
  its defaults runs at 0.38-0.57x of RocksDB on writes here; with 20/36 it is
  still only 0.59-0.72x.
- **Mixed reads and writes (ycsb-a) are inconclusive** at 1 and 4 KiB (the
  ranges include 1.0, with medians below it) and better at 16 KiB without
  large-value storage. Read p99 barely moves.
- **Not measured:** the cost of letting more L0 files pile up on reads during a
  long burst of writes. ycsb-a here hardly ever built a backlog.
