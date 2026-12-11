# Phase 2 against Phase 1, 2026-12-11

**Not a publishable result**, for the same reasons as the
[Phase 1 baseline](2026-12-08-windows-nvme.md): Windows rather than Linux,
data that fits in the page cache, and a laptop that was not isolated.

| | |
|---|---|
| Machine | same as the Phase 1 baseline (i3-1315U, 7.7 GiB, NVMe, NTFS, Windows 11) |
| Phase 1 | `491647e`, clean tree |
| Phase 2 | `a291e52`, clean tree |
| Raw reports | `2026-12-11-windows-nvme.jsonl` (210 runs; tell the builds apart by `git_sha`) |

Both builds ran with default options and the same harness code, alternating
run by run, five repetitions. The machine's speed drifted by about 2x during
the session, so the ratio column compares each Phase 2 run with the Phase 1 run
just before it and shows the median (min-max) of those five ratios. The ops/s
columns are plain medians. Values are 100 B, keys 16 B, one client thread.

Each build was run from its own checkout, because the harness takes `git_sha`
from the working directory rather than from the binary.

## What it says

* **Reads of data that fits in the 64 MiB block cache are much faster:**
  `readrandom` 4.9x, YCSB C 5.4x, B 2.7x, D 2.4x, E 2.3x, scans 2.1x.
* **With about 220 MiB of data the gain shrinks** to 1.75x on Zipfian YCSB C
  and 1.29x on B.
* **Uniform `readrandom` at 2,000,000 keys did not improve** (1.05x), and its
  median p99 was higher. The cache can hold under a third of the data here.
  Why even those hits do not show up has not been profiled.
* **Compaction costs write throughput once it runs:** at 2,000,000 keys
  `fillrandom` is at 0.92x and `overwrite` at 0.87x, and disk usage falls by
  28% and 32%. At 200,000 keys the writes never leave the memtable and
  throughput is unchanged.
* **Synced writes are unchanged**, within a wide spread.

## Phase 2 against Phase 1

| workload | durability | keys | Phase 1 ops/s | Phase 2 ops/s | Phase 2 / Phase 1 | p99 us | disk MiB |
|---|---|---|---|---|---|---|---|
| fillrandom | buffered | 200,000 | 69,827 | 74,600 | 1.01 (0.97-1.07) | 59.7 → 53.6 | 21.8 → 21.9 |
| fillseq | buffered | 200,000 | 102,396 | 94,073 | 0.99 (0.89-1.06) | 34.3 → 43.8 | 21.9 → 22.2 |
| overwrite | buffered | 200,000 | 78,124 | 72,217 | 1.03 (0.89-1.15) | 48.8 → 50.8 | 43.7 → 44.1 |
| readrandom | buffered | 200,000 | 49,978 | 263,514 | 4.94 (3.47-6.54) | 54.3 → 19.8 | 21.9 → 22.2 |
| scan | buffered | 200,000 | 9,829 | 21,053 | 2.14 (1.96-5.51) | 250.1 → 104.4 | 21.9 → 22.2 |
| ycsb-a | buffered | 200,000 | 110,020 | 134,881 | 1.23 (1.15-1.40) | 40.1 → 29.1 | 32.8 → 33.0 |
| ycsb-b | buffered | 200,000 | 98,380 | 259,295 | 2.71 (2.50-3.26) | 48.7 → 39.2 | 23.0 → 23.3 |
| ycsb-c | buffered | 200,000 | 52,730 | 286,752 | 5.44 (4.70-5.70) | 47.5 → 19.1 | 21.9 → 22.2 |
| ycsb-d | buffered | 200,000 | 145,742 | 356,636 | 2.42 (2.19-2.46) | 34.6 → 30.8 | 23.0 → 23.3 |
| ycsb-e | buffered | 200,000 | 17,724 | 39,961 | 2.33 (2.11-3.45) | 143.0 → 64.7 | 23.0 → 23.3 |
| ycsb-f | buffered | 200,000 | 80,241 | 116,887 | 1.51 (1.32-1.69) | 61.2 → 50.8 | 32.8 → 33.0 |
| fillrandom | buffered | 2,000,000 | 78,426 | 71,087 | 0.92 (0.90-1.11) | 32.5 → 33.1 | 219.6 → 158.1 |
| overwrite | buffered | 2,000,000 | 73,236 | 68,143 | 0.87 (0.82-0.95) | 47.1 → 31.8 | 438.9 → 299.1 |
| readrandom | buffered | 2,000,000 | 47,009 | 46,382 | 1.05 (0.40-1.10) | 54.4 → 75.0 | 219.3 → 221.7 |
| ycsb-b | buffered | 2,000,000 | 70,915 | 97,630 | 1.29 (1.04-1.65) | 55.6 → 51.7 | 220.4 → 222.8 |
| ycsb-c | buffered | 2,000,000 | 53,169 | 93,339 | 1.75 (1.44-1.82) | 50.4 → 48.3 | 219.3 → 221.7 |
| fillseq | sync | 2,000 | 1,261 | 1,120 | 0.97 (0.83-1.07) | 1,609.7 → 2,304.0 | 0.2 → 0.2 |
| fillrandom | sync | 200,000 | 1,224 | 1,202 | 0.98 (0.88-1.16) | 1,852.4 → 1,758.2 | 0.2 → 0.2 |
| overwrite | sync | 200,000 | 1,206 | 1,120 | 0.97 (0.91-1.00) | 1,757.2 → 2,164.7 | 22.2 → 22.4 |
| ycsb-a | sync | 200,000 | 2,331 | 2,226 | 1.00 (0.83-1.02) | 2,062.3 → 1,796.1 | 22.0 → 22.3 |
| ycsb-f | sync | 200,000 | 2,179 | 2,062 | 1.02 (0.79-1.12) | 2,187.3 → 2,721.8 | 22.0 → 22.3 |

p99 is the median over runs of the worst operation type. Write amplification is
in the raw reports; the Windows counter is only good for comparing these two
builds with each other (2.18 to 2.77 on `fillrandom` and 3.19 on `overwrite`
at 2,000,000 keys).
