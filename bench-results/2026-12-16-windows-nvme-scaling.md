# Phase 3 thread scaling, 2026-12-16

**Not a publishable result**, for the same reasons as the
[Phase 1 baseline](2026-12-08-windows-nvme.md): Windows rather than Linux, data
that fits in the page cache, and a laptop that was not isolated.

| | |
|---|---|
| Machine | same as the Phase 1 baseline (i3-1315U: 6 cores, 8 hardware threads; 7.7 GiB; NVMe; NTFS; Windows 11), on AC power |
| Commit | `e8220b0`, clean tree |
| Command | `bench/run-scaling.sh bench-data/scaling.jsonl` |
| Raw reports | `2026-12-16-windows-nvme-scaling.jsonl` (300 runs, 5 per configuration) |

200,000 keys, 16 B keys, 100 B values, default engine options. Synced runs do
4,000 operations and buffered runs 200,000, split across the client threads.

## What it says about FerriteDB

* **Synced writes scale, which is what group commit is for:** 3.4x from 1 to 8
  threads (median of the per-repetition ratios, range 2.9-4.8), from about 960
  to 3,400 ops/s. At 8 threads that is 3.7x fjall and slightly above LMDB, whose
  range overlaps. At 1 thread LMDB is still about 3x faster.
* **Buffered writes do not scale.** Compared with the 1-thread run of the same
  repetition, 2 and 4 threads are about a third slower and 8 threads is level
  (0.95x). With no sync to
  share, the queue handoff and the single WAL append are the cost. sled is about
  5x FerriteDB here at 4 threads and 2.7x at 8.
* **YCSB A is roughly flat:** 1.29x at 2 threads, 0.90x at 4 and 1.18x at 8,
  with wide spreads. Lock-free reads do not make up for the write half. sled is
  about 4-5x faster at 4 and 8 threads.
* **Tail latency rises with threads**, from 54 to 450 us p99 on buffered writes
  at 8 threads. That is lower than fjall, LMDB, redb and sled on that workload,
  but on YCSB A sled stays far lower (63 us against 503 us).

The causes given for the buffered results are the likely ones from the design.
They have not been profiled.

## Random writes, synced

Throughput, ops/s, median (min-max):

| threads | ferritedb | fjall | lmdb | redb | sled |
|---|---|---|---|---|---|
| 1 | 956 (710-1,254) | 897 (738-1,118) | 3,052 (1,336-3,966) | 462 (408-817) | 923 (793-1,026) |
| 2 | 1,475 (1,204-1,540) | 1,153 (884-1,216) | 3,284 (2,719-5,014) | 513 (426-783) | 1,003 (917-1,159) |
| 4 | 2,198 (1,802-2,829) | 982 (754-1,186) | 3,274 (2,230-3,962) | 481 (403-775) | 1,271 (1,065-1,564) |
| 8 | 3,433 (2,977-4,210) | 929 (807-1,168) | 2,980 (1,854-3,298) | 539 (430-798) | 1,128 (1,064-2,006) |

p99 latency of the worst operation type, us, median:

| threads | ferritedb | fjall | lmdb | redb | sled |
|---|---|---|---|---|---|
| 1 | 3,850 | 4,256 | 1,485 | 5,067 | 2,830 |
| 2 | 4,061 | 15,532 | 2,554 | 6,250 | 4,841 |
| 4 | 6,250 | 85,066 | 3,566 | 6,033 | 9,388 |
| 8 | 5,964 | 247,988 | 6,291 | 7,352 | 17,711 |

## Random writes, buffered

Throughput, ops/s, median (min-max):

| threads | ferritedb | fjall | lmdb | redb | sled |
|---|---|---|---|---|---|
| 1 | 65,457 (62,864-123,573) | 79,671 (42,112-160,554) | 16,485 (15,160-36,020) | 28,080 (24,531-50,673) | 108,198 (65,564-117,735) |
| 2 | 68,664 (41,205-86,060) | 125,782 (49,861-135,961) | 16,793 (14,363-36,910) | 23,964 (23,156-30,162) | 158,133 (143,446-228,269) |
| 4 | 47,973 (38,385-81,432) | 55,643 (51,376-84,509) | 15,165 (9,985-35,081) | 24,662 (22,139-37,116) | 231,360 (188,633-317,818) |
| 8 | 67,855 (62,226-93,035) | 56,172 (53,698-75,574) | 16,425 (14,140-26,946) | 24,610 (23,158-39,741) | 184,825 (121,370-293,816) |

p99 latency of the worst operation type, us, median:

| threads | ferritedb | fjall | lmdb | redb | sled |
|---|---|---|---|---|---|
| 1 | 54 | 39 | 294 | 87 | 97 |
| 2 | 171 | 83 | 445 | 966 | 111 |
| 4 | 365 | 592 | 857 | 2,333 | 202 |
| 8 | 450 | 1,487 | 1,799 | 5,313 | 809 |

## YCSB A (50% reads, 50% updates), buffered

Throughput, ops/s, median (min-max):

| threads | ferritedb | fjall | lmdb | redb | sled |
|---|---|---|---|---|---|
| 1 | 93,736 (85,968-184,552) | 107,631 (95,498-210,202) | 35,300 (33,914-76,131) | 51,187 (33,599-80,554) | 217,148 (165,068-273,101) |
| 2 | 185,852 (74,508-238,653) | 198,834 (89,452-283,523) | 29,078 (27,712-58,394) | 37,987 (35,630-61,532) | 307,928 (287,758-490,000) |
| 4 | 94,495 (80,753-138,115) | 93,370 (78,068-136,539) | 29,210 (26,822-49,282) | 37,908 (36,842-56,367) | 503,474 (494,425-554,461) |
| 8 | 120,453 (110,485-175,518) | 90,338 (73,923-119,641) | 34,381 (28,359-46,742) | 35,751 (32,479-45,785) | 509,748 (451,942-744,448) |

p99 latency of the worst operation type, us, median:

| threads | ferritedb | fjall | lmdb | redb | sled |
|---|---|---|---|---|---|
| 1 | 63 | 38 | 171 | 151 | 44 |
| 2 | 136 | 118 | 395 | 693 | 53 |
| 4 | 312 | 531 | 945 | 2,051 | 58 |
| 8 | 503 | 1,373 | 1,938 | 4,801 | 63 |
