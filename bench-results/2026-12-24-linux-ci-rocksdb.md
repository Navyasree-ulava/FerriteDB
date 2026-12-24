# FerriteDB against RocksDB, 2026-12-24 (Linux)

GitHub-hosted runners (4 vCPU Intel Xeon 6975P-C, 16 GiB, ext4, kernel 7.0),
one machine per value size. Each run limited to 1 GiB of memory, 2 GiB of data,
buffered writes, one client thread, 5 repetitions, configuration order rotated.
Raw reports: `2026-12-24-linux-ci-rocksdb.jsonl`. Run by `.github/workflows/compare.yml`.

**Read with care.** These are shared virtual machines, so compare configurations
in one row and do not quote absolute speeds. "Matched" RocksDB has FerriteDB's
default bloom filter (10 bits) and block cache (64 MiB). RocksDB compresses with
LZ4 and FerriteDB does not; the values are random, so it should matter little.

**Gap:** with 16 KiB values, 7 RocksDB runs were killed for exceeding the 1 GiB
limit. That is a problem with this setup, not a result: the affected cells are
marked and their medians only cover the runs that finished.

## Throughput, operations per second (median)

| workload | value | FerriteDB | FerriteDB, large-value storage | RocksDB default | RocksDB matched | RocksDB matched + BlobDB |
|---|---|---|---|---|---|---|
| fillrandom | 1 KiB | 29,076 | 78,249 | 47,685 | 51,599 | 93,516 |
| fillrandom | 4 KiB | 17,482 | 29,356 | 30,156 | 25,011 | 33,852 |
| fillrandom | 16 KiB | 4,005 | 6,462 | 5,657 | 5,351 | 7,355 |
| overwrite | 1 KiB | 22,367 | 37,061 | 42,527 | 38,830 | 26,690 |
| overwrite | 4 KiB | 12,573 | 20,758 | 21,212 | 24,097 | 12,695 |
| overwrite | 16 KiB | 3,269 | 4,782 | 5,232 (3 of 5) | 4,804 (3 of 5) | 5,786 (4 of 5) |
| readrandom | 1 KiB | 8,054 | 9,211 | 8,708 | 8,579 | 8,674 |
| readrandom | 4 KiB | 9,908 | 11,477 | 11,052 | 11,194 | 11,417 |
| readrandom | 16 KiB | 12,572 | 13,573 | 12,601 (4 of 5) | 13,163 (4 of 5) | 11,641 |
| scan | 1 KiB | 1,786 | 1,213 | 1,334 | 1,301 | 1,048 |
| scan | 4 KiB | 2,407 | 2,714 | 1,572 | 1,584 | 634 |
| scan | 16 KiB | 2,009 | 2,434 | 1,159 | 1,180 | 644 |

## Write p99, ms (median)

| workload | value | FerriteDB | FerriteDB, large-value storage | RocksDB default | RocksDB matched | RocksDB matched + BlobDB |
|---|---|---|---|---|---|---|
| fillrandom | 1 KiB | 1.065 | 0.008 | 0.033 | 0.021 | 0.012 |
| fillrandom | 4 KiB | 1.067 | 0.030 | 0.019 | 0.046 | 0.019 |
| fillrandom | 16 KiB | 1.081 | 0.095 | 0.061 | 0.060 | 0.049 |
| overwrite | 1 KiB | 1.067 | 1.063 | 1.067 | 1.066 | 1.075 |
| overwrite | 4 KiB | 1.070 | 1.066 | 1.072 | 0.035 | 2.134 |
| overwrite | 16 KiB | 1.097 | 1.073 | 1.059 (3 of 5) | 0.195 (3 of 5) | 2.154 (4 of 5) |

## Write p99.9, ms (median)

| workload | value | FerriteDB | FerriteDB, large-value storage | RocksDB default | RocksDB matched | RocksDB matched + BlobDB |
|---|---|---|---|---|---|---|
| fillrandom | 1 KiB | 1.07 | 1.06 | 2.13 | 2.13 | 1.07 |
| fillrandom | 4 KiB | 1.08 | 0.05 | 2.13 | 2.14 | 0.19 |
| fillrandom | 16 KiB | 1.16 | 0.12 | 15.06 | 13.02 | 10.02 |
| overwrite | 1 KiB | 1.08 | 1.07 | 2.13 | 2.13 | 2.14 |
| overwrite | 4 KiB | 1.10 | 1.07 | 2.15 | 2.16 | 2.17 |
| overwrite | 16 KiB | 1.18 | 1.11 | 11.13 (3 of 5) | 14.12 (3 of 5) | 11.71 (4 of 5) |

## What this shows

- **T2 (beat RocksDB on writes of 1 KiB and up) is not met.** On random inserts
  FerriteDB with large-value storage runs at 0.84-0.88x of RocksDB with BlobDB
  at every size. Against the best RocksDB configuration of each row it is behind
  in all six write rows, though it beats some individual configurations.
- **At its defaults FerriteDB writes much slower than RocksDB at its defaults**:
  0.5-0.7x.
- **T3 (tail latency) is not claimed.** At its defaults FerriteDB's write p99 is
  about 1 ms in every row, which matches the fixed 1 ms delay it applies when
  compaction falls behind; RocksDB's p99 on random inserts is 0.02-0.06 ms. Its
  p99.9 is lower than that of RocksDB default and matched (about 1.1 ms against
  2 ms, or 13-15 ms on 16 KiB inserts), but not always lower than BlobDB's, and
  each engine ran at its own speed, so the load was not the same.
- **Scans are FerriteDB's clearest win**: at its defaults 1.3-1.7x RocksDB at its
  defaults. Point reads are within about 10%. With large-value storage on,
  1 KiB scans are slower than without it, as measured before.
