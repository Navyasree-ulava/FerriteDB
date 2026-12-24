# Parallel compaction: tried, not kept, 2026-12-24

**A negative result.** `max_subcompactions` splits one compaction into key ranges
that run on separate threads (tag `attempt/subcompaction`). Measured with 1, 2
and 4 threads on the same GitHub runners and settings as the
[RocksDB comparison](2026-12-24-linux-ci-rocksdb.md): 4 vCPU, 1 GiB memory limit, 2 GiB of
data, 5 repetitions. Ratios are the median (min-max) of per-repetition ratios
against 1 thread. Raw reports: `2026-12-24-linux-ci-subcompaction.jsonl`.

| value | workload | large-value storage | threads | throughput | write amp | stalled s (1 -> n) |
|---|---|---|---|---|---|---|
| 1 KiB | fillrandom | off | 2 | 0.98 (0.97-0.99) | 1.02 | 16.4 -> 14.7 |
| 1 KiB | fillrandom | off | 4 | 0.95 (0.91-0.95) | 1.08 | 16.4 -> 14.1 |
| 1 KiB | fillrandom | on | 2 | 1.00 (0.99-1.00) | 1.01 | 6.7 -> 6.6 |
| 1 KiB | fillrandom | on | 4 | 0.99 (0.98-1.01) | 1.01 | 6.7 -> 6.4 |
| 1 KiB | overwrite | off | 2 | 0.89 (0.86-0.94) | 1.12 | 22.4 -> 22.5 |
| 1 KiB | overwrite | off | 4 | 0.80 (0.77-0.85) | 1.25 | 22.4 -> 23.2 |
| 1 KiB | overwrite | on | 2 | 0.97 (0.96-0.98) | 1.03 | 11.3 -> 11.3 |
| 1 KiB | overwrite | on | 4 | 0.97 (0.95-0.97) | 1.04 | 11.3 -> 11.1 |
| 4 KiB | fillrandom | off | 2 | 1.05 (0.97-1.09) | 0.99 | 27.9 -> 25.0 |
| 4 KiB | fillrandom | off | 4 | 1.06 (0.92-1.14) | 1.00 | 27.9 -> 23.1 |
| 4 KiB | fillrandom | on | 2 | 1.01 (0.98-1.03) | 1.00 | 8.8 -> 8.9 |
| 4 KiB | fillrandom | on | 4 | 1.01 (0.99-1.06) | 1.00 | 8.8 -> 9.2 |
| 4 KiB | overwrite | off | 2 | 1.00 (0.96-1.06) | 1.01 | 45.7 -> 45.4 |
| 4 KiB | overwrite | off | 4 | 1.00 (0.87-1.06) | 1.01 | 45.7 -> 44.0 |
| 4 KiB | overwrite | on | 2 | 1.00 (1.00-1.01) | 1.00 | 21.8 -> 20.5 |
| 4 KiB | overwrite | on | 4 | 0.98 (0.92-1.02) | 1.00 | 21.8 -> 20.0 |
| 16 KiB | fillrandom | off | 2 | 0.97 (0.92-1.00) | 1.04 | 19.5 -> 17.6 |
| 16 KiB | fillrandom | off | 4 | 0.94 (0.91-0.96) | 1.09 | 19.5 -> 17.5 |
| 16 KiB | fillrandom | on | 2 | 1.00 (1.00-1.00) | 1.00 | 8.8 -> 8.8 |
| 16 KiB | fillrandom | on | 4 | 1.00 (1.00-1.00) | 1.00 | 8.8 -> 8.7 |
| 16 KiB | overwrite | off | 2 | 0.90 (0.86-0.95) | 1.11 | 24.6 -> 25.3 |
| 16 KiB | overwrite | off | 4 | 0.86 (0.80-0.87) | 1.16 | 24.6 -> 26.3 |
| 16 KiB | overwrite | on | 2 | 1.00 (0.98-1.00) | 1.00 | 13.5 -> 12.6 |
| 16 KiB | overwrite | on | 4 | 0.99 (0.99-1.00) | 1.00 | 13.5 -> 12.9 |

## What this shows

- **No throughput gain.** No median is above 1.06, and every range that high
  includes 1.0.
- **A clear loss in places:** overwrites without large-value storage drop to
  0.80x at 1 KiB and 0.86x at 16 KiB with 4 threads, with 16-25% more write
  amplification (splitting leaves extra small files).
- **Stall time hardly moves**, although splits did happen. The likely reason is
  that compaction on these machines is limited by the disk and not the CPU; that
  was not measured.
- A laptop run had suggested less stalling with large-value storage on. This run
  does not confirm it.
- p99 ratios vary wildly in some rows (0.1x or 1.0x) because p99 sits right at
  the 1 ms write delay and flips to either side of it, so they are not listed.

The code was correct in testing (357 tests, 600 crash kills) and is not merged
because it does not pay for its complexity.
