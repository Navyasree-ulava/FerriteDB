# Phase 4 against Phase 3, 2026-12-16

**Not a publishable result**, for the same reasons as the
[Phase 1 baseline](2026-12-08-windows-nvme.md): Windows rather than Linux, data
that fits in the page cache, and a laptop that was not isolated.

| | |
|---|---|
| Machine | same as the Phase 1 baseline (i3-1315U, 7.7 GiB, NVMe, NTFS, Windows 11), on AC power |
| Phase 3 | `f60d68a`, clean tree |
| Phase 4 | `a081afa`, clean tree |
| Command | `bench/run-phase4.sh target/phase3-src bench-data/phase4` |
| Raw reports | `2026-12-16-windows-nvme-phase4.jsonl` (95 runs; tell them apart by `git_sha` and `txn`) |

200,000 keys, 16 B keys, 100 B values, default options, 5 repetitions.

## Without snapshots or transactions

The two builds alternate run by run. The ratio is the median (min-max) of the
five per-repetition ratios; ops/s columns are plain medians.

| workload | durability | threads | Phase 3 ops/s | Phase 4 ops/s | Phase 4 / Phase 3 | p99 us |
|---|---|---|---|---|---|---|
| readrandom | buffered | 1 | 175,655 | 195,871 | 1.11 (0.99-1.21) | 28 → 25 |
| scan | buffered | 1 | 16,844 | 17,007 | 1.01 (0.96-1.02) | 149 → 160 |
| fillrandom | buffered | 1 | 66,120 | 63,737 | 1.00 (0.89-1.10) | 56 → 57 |
| overwrite | buffered | 1 | 62,782 | 64,954 | 1.01 (0.94-1.09) | 55 → 60 |
| ycsb-a | buffered | 1 | 91,417 | 95,265 | 1.02 (0.98-1.13) | 58 → 51 |
| ycsb-f | buffered | 1 | 83,516 | 86,061 | 1.04 (0.90-1.70) | 77 → 82 |
| fillrandom | sync | 1 | 1,039 | 962 | 0.95 (0.86-1.11) | 2,122 → 3,207 |
| fillrandom | sync | 8 | 4,121 | 4,449 | 0.98 (0.89-1.37) | 4,829 → 4,502 |

No workload shows a change that stands out from run-to-run noise.

## Cost of transactions

YCSB F (50% reads, 50% read-modify-writes), buffered, Phase 4 build, with the
read-modify-write done raw or in a transaction that retries on conflict.

| threads | raw ops/s | transactional ops/s | difference | p99 us | conflicts |
|---|---|---|---|---|---|
| 1 | 86,061 | 73,108 | -15% | 82 → 103 | 0 |
| 4 | 92,781 | 76,995 | -17% | 353 → 386 | about 1,700 per 100,000 transactions (1.7%) |

The raw read-modify-write is not atomic and can lose updates at 4 threads; the
transactional one cannot.

## Not measured

The disk space and write amplification cost of holding a snapshot open for a
long time.
