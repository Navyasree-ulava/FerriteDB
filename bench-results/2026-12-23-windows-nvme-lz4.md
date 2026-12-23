# LZ4 block compression, 2026-12-23

**Not a publishable result**, for the same reasons as the
[Phase 1 baseline](2026-12-08-windows-nvme.md), and only 3 repetitions. Power source not verified during the run (the charger has dropped to battery
between runs on this laptop before), so absolute speeds are indicative only and
the paired, interleaved ratios are what to read. `main` at `a29e222`, 1 KiB values, 500,000 keys (about 500 MB), buffered
writes, one thread. `compression=lz4` against the default (none), interleaved.
`--compressibility` is the fraction of each value that is a repeating filler:
0.0 is random bytes that cannot be compressed (the worst case), 0.5 is half
filler. Real data will compress differently, so 0.5 is a knob and not a
prediction. Raw reports: `2026-12-23-windows-nvme-lz4.jsonl`. A first attempt with 1 million keys was
stopped by the operating system for low memory after 5 runs and discarded.

Throughput is the median (min-max) of the per-repetition ratios of lz4 to none.

| workload | compressibility | ops/s none | ops/s lz4 | throughput | p99 | disk MiB none -> lz4 | write amplification none -> lz4 |
|---|---|---|---|---|---|---|---|
| fillrandom | 0.0 | 33,964 | 33,646 | 1.02 (0.87-1.26) | 1.00 | 450 -> 449 | 2.44 -> 2.44 |
| fillrandom | 0.5 | 33,466 | 33,378 | 1.01 (1.00-1.01) | 0.98 | 450 -> **237** | 2.44 -> **1.77** |
| readrandom, settled | 0.0 | 31,248 | 28,902 | **0.94** (0.92-0.98) | 1.06 | 503 -> 502 | n/a |
| readrandom, settled | 0.5 | 30,627 | 27,723 | 1.02 (0.91-1.02) | 0.85 | 503 -> **264** | n/a |

## What this shows

- **The space saving is real:** with half-compressible values the database is
  47% smaller and write amplification falls from 2.44 to 1.77, at no cost to
  write throughput.
- **On data that cannot be compressed, nothing is saved and nothing is lost on
  disk:** the engine keeps blocks raw when compression saves less than 12.5%,
  and the disk sizes match to within 1 MiB. Writes cost nothing measurable.
  Random reads are 6% slower, consistently (0.92-0.98), so there is a small
  read cost even when nothing is compressed.
- **Reads on compressible data are unclear:** the median of the ratios is 1.02
  but the medians of the raw throughputs differ by 9% the other way, and the
  range is 0.91-1.02. Three repetitions cannot separate "no change" from a
  small loss.
- **The cache does not benefit.** The block cache holds decompressed blocks and
  is charged their full size, so the hit rate is 12% either way. Compression
  here saves disk space and write volume, not cache capacity.
- This is why compression stays **off by default**: it is a space-for-CPU trade
  and the read side is not free.
