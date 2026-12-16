# Phase 5 diagnosis: write scaling and uniform reads, 2026-12-16

**Not a publishable result**, for the same reasons as the
[Phase 1 baseline](2026-12-08-windows-nvme.md). These runs exist to test two
explanations before changing any engine code.

FerriteDB at `02f301b` (clean tree), same Windows laptop, on AC power, buffered
writes, 100 B values, 5 repetitions, configurations interleaved. Raw reports:
`2026-12-16-windows-nvme-phase5-diagnosis.jsonl`.

## Why do buffered writes not scale?

Hypothesis: handing each writer in a group its own memtable insert costs more
in thread wake-ups than the insert itself.

`fillrandom`, 200,000 operations. The ratio is the median (min-max) of the five
per-repetition ratios of leader-only to parallel throughput.

| threads | parallel inserts, ops/s | leader inserts, ops/s | leader / parallel | writers per group | time the leader waited for followers |
|---|---|---|---|---|---|
| 1 | 68,366 | 65,375 | 0.99 (0.88-1.06) | 1.0 | 0% |
| 2 | 43,088 | 51,447 | 1.19 (1.18-1.23) | 1.4 | 17% |
| 4 | 52,488 | 68,107 | 1.29 (1.13-1.32) | 2.4 | 21% |
| 8 | 65,795 | 89,393 | 1.34 (1.25-1.49) | 4.5 | 27% |

**Confirmed.** For small values, parallel inserts are slower at every thread
count above 1, in every repetition. With them on, the leader spends 17-27% of
the run waiting for followers to finish. Large batches were not measured.

## Why did uniform reads over 220 MiB not improve in Phase 2?

Hypothesis: the preload leaves an L0 compaction pending, which then runs during
the timed reads.

`readrandom`, 2,000,000 keys, 200,000 reads, with and without `--settle`
(wait for compactions before timing).

| | ops/s, median | cache hit rate | compacted during the run |
|---|---|---|---|
| as before | 38,075 | 23% | 195 MiB |
| `--settle` | 40,440 | 28% | 0 |

Per-repetition ratio: 1.06 (1.03-1.94).

**Mostly not the explanation.** The compaction does run during the timed reads
and causes at least one bad outlier, but removing it gains about 6%. With a
64 MiB cache over 220 MiB of data, 72% of reads still miss even when settled, so
throughput is set by the cost of a cache miss. That path is the thing to
profile and optimize.
