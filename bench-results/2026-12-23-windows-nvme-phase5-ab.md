# Phase 5: checksums, spinning waits and fewer allocations, 2026-12-23

**Not a publishable result**, for the same reasons as the
[Phase 1 baseline](2026-12-08-windows-nvme.md), and with one more: **this run
was on battery power.** The charger was not delivering power (Windows reported
the line as offline, battery 70% falling to 64%), so absolute speeds are about
35% below the plugged-in runs (46k against 74k single-thread writes). The
comparison is still paired and interleaved, but treat differences under about
5% as noise.

Each change was applied to `main` at `0439c32` and compared with that `main`:
`9164eb5` (hardware CRC32C), `ef7578a` (spin before parking) and `9daef76`
(allocation trims). Clean trees, `fillrandom` or `readrandom` (2,000,000 keys,
settled), buffered unless noted, 5 repetitions, the order alternating. Raw
reports: `2026-12-23-windows-nvme-phase5-ab.jsonl`. The ratio is the median (min-max) of the five
per-repetition ratios of new to old throughput.

| change | workload | threads | before, ops/s | after, ops/s | after / before | p99 us |
|---|---|---|---|---|---|---|
| hardware CRC32C | readrandom | 1 | 28,237 | 32,259 | 1.14 (1.11-1.17) | 121 -> 115 |
| hardware CRC32C | fillrandom | 1 | 46,366 | 47,780 | 1.03 (1.02-1.08) | 61 -> 67 |
| spin, then park | fillrandom | 2 | 42,489 | 41,399 | 0.98 (0.94-1.06) | 568 -> 385 |
| spin, then park | fillrandom | 4 | 39,776 | 41,714 | 1.10 (0.96-1.15) | 1995 -> 905 |
| spin, then park | fillrandom | 8 | 42,377 | 58,191 | 1.36 (1.19-1.44) | 3371 -> 538 |
| spin, then park | fillrandom, sync | 8 | 2,642 | 2,721 | 1.06 (0.76-1.31) | 10060 -> 5927 |
| fewer allocations | fillrandom | 1 | 45,668 | 49,335 | 1.08 (1.05-1.34) | 69 -> 65 |
| fewer allocations | fillrandom | 4 | 41,539 | 44,670 | 1.11 (0.47-1.27) | 1989 -> 1150 |
| fewer allocations | readrandom | 1 | 27,443 | 28,255 | 1.03 (1.00-1.05) | 129 -> 126 |

All three were kept. What the numbers do and do not show:

- **Hardware CRC32C** is the clearest result: reads are 11-17% faster in every
  repetition. The micro-benchmark showed 4.6x on the checksum alone.
- **Spinning** is a clear win at 8 threads and cuts p99 at 4 and 8 threads, but
  it does nothing at 2 threads, and the 4-thread and synced-write results
  overlap 1.0, so they are inconclusive. The 2-thread write p99 (568 us)
  against the plugged-in runs (118 us) shows how noisy this machine was.
- **Allocation trims** are small. One 4-thread repetition ran at 0.47, which is
  why its range is wide; the median is 1.11.
- Nothing here was run with large values, on Linux, or on AC power. The first
  two are covered by the large-value benchmarks still to run, and Linux numbers
  are still owed.
