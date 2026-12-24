# Proportional write delay: tried, not kept, 2026-12-23

**Not a publishable result**, and a negative one. Tag `attempt/write-delay`
(`bdca48c`) replaced the fixed 1 ms sleep in the write path with a delay
proportional to the bytes written and to the compaction backlog (design in
[WRITE-LATENCY.md](../docs/WRITE-LATENCY.md)). It was measured against `main` at
`8b7b5e7`, 3 repetitions, interleaved, 100 ms timelines recorded. The branch was
**not merged**. Raw reports: `2026-12-23-windows-nvme-write-delay-attempt.jsonl`.

Power source during the run: battery, Offline at 16% when it began and 7% by the
third repetition, Online at 8% when it ended. Absolute speeds are therefore low
(about half the plugged-in runs); read the paired ratios. The first attempt was
stopped by the operating system for low memory after one repetition and resumed
from the second, so repetition 1 ran at a different battery level.

Ratios are the median (min-max) of per-repetition ratios of new to current.

| workload | ops/s before -> after | throughput | p99 | time stalled |
|---|---|---|---|---|
| overwrite, 16 KiB, 2 GB | 2,256 -> 2,488 | 1.05 (1.01-1.24) | **1.62 (1.54-1.63)** | 31.9 s -> 28.8 s |
| same, delay rate 32 MiB/s | 2,256 -> 2,500 | 1.02 (0.84-1.33) | **1.63 (1.57-1.90)** | 31.9 s -> 28.1 s |
| same, large-value storage on | 3,337 -> 3,354 | 1.01 (0.99-1.04) | **1.71 (1.70-1.72)** | 15.5 s -> 16.4 s |
| fillrandom 100 B, 1 thread | 46,166 -> 45,777 | 1.00 (0.97-1.12) | 1.03 | none |
| fillrandom 100 B, 4 threads | 38,720 -> 40,770 | 1.11 (1.04-1.34) | 0.79 (0.27-1.03) | none |
| fillrandom 1 KiB, 4 threads | 23,090 -> 21,879 | 0.91 (0.91-1.10) | 1.05 | none |

Timelines of the overwrite workload (per run, 100 ms intervals):

| | L0 at 8 files or more | p99 per run | slowest write |
|---|---|---|---|
| current | 58%, 64%, 63% of the time | 2.5 ms | 0.29-1.43 s |
| new delay | 55%, 61%, 59% | 3.8-4.2 ms | 0.34-0.73 s |

## What this shows

- **The change does not do what it was designed to do.** The database spends
  about 60% of the run at 8 or more L0 files with or without it, and the time
  stalled barely moves. Throughput gains are within noise (the 1.05 median has a
  range from 1.01 to 1.24).
- **p99 got worse, by 60-70%, wherever there is a backlog.** The delay sleeps
  at least 2 ms at a time (Windows cannot sleep for less), so every write that
  does get delayed waits longer than under the old 1 ms sleep.
- **The cause is compaction speed, not write speed.** Slowing writers cannot
  clear L0 faster. The next change to try is the one the design lists third:
  compact the backed-up level first.
- With no backlog (small values) nothing is delayed and results are within noise.
