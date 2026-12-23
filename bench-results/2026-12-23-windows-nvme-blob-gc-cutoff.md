# Blob garbage collection cutoff, 2026-12-23

**Not a publishable result**, for the same reasons as the
[Phase 1 baseline](2026-12-08-windows-nvme.md), and only 3 repetitions of one
workload. It follows the [2 GB run](2026-12-23-windows-nvme-large-values-2gb.md),
where overwrites with blob storage on were 17% slower than with it off.

Power source not verified during the run (the charger has dropped to battery
between runs on this laptop before), so absolute speeds are indicative only and
the paired, interleaved ratios are what to read. `main` at `cffd735`, `overwrite` (settled), 16 KiB values, 130,944
keys (2 GB), buffered writes. `blob_value_threshold=512` with three values of
`blob_gc_age_cutoff`, each against blobs off. 3 repetitions, configurations
rotated. Raw reports: `2026-12-23-windows-nvme-blob-gc-cutoff.jsonl`. The cutoff is the fraction of the oldest
blob files whose live values every compaction rewrites into new files.

| config | ops/s | throughput vs off | p99 vs off | write amplification | disk MiB | relocated MiB | garbage left MiB | blob files | stall s |
|---|---|---|---|---|---|---|---|---|---|
| blobs off | 4,341 | 1.00 | 1.00 | 4.17 | 3,185 | 0 | 0 | 0 | 17.2 |
| cutoff 0.25 (was the default) | 3,559 | **0.82** (0.82-1.49) | 1.06 | 3.70 | 3,018 | 3,406 | 446 | 76 | 22.2 |
| cutoff 0.1 | 5,131 | **1.22** (1.18-1.24) | 0.95 | 2.86 | 3,227 | 1,627 | 691 | 76 | 12.2 |
| cutoff 0 | 9,551 | **2.20** (2.01-4.31) | **0.21** | **2.07** | 4,049 | 70 | 1,591 | 47 | 0.1 |

## What this shows

- **The old default relocated more data than the database holds** (3.4 GB for
  about 3 GB of values) to reclaim 446 MiB of garbage, and that rewriting cost
  more than the separation saved.
- **The cutoff is a dial between speed and disk space.** At 0, routine
  relocation stops (only forced compaction of very dirty files remains):
  overwrites are 2.2 times faster with half the write amplification, but 1.6 GB
  of garbage stays on disk and the database is 27% larger than with blobs off.
  At 0.1, throughput is 22% better than blobs off at about the same disk use.
- **The default is now 0.1.** It is the setting that beats blobs off on speed
  and write amplification without using more disk. Anyone who cares more about
  space than speed should raise it, and anyone who cares more about speed can
  set 0.
- Limits: one workload, one value size, 3 repetitions, one machine. The 0.1
  default has not been tried on fillrandom or reads (neither creates much
  garbage, so none is expected), and a cutoff between 0 and 0.1 was not tried.
