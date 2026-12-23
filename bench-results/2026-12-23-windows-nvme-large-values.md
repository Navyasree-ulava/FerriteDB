# Large values: blobs off against on, 2026-12-23

**Not a publishable result**, for the same reasons as the
[Phase 1 baseline](2026-12-08-windows-nvme.md). Plugged in (AC power), 256 MB of
logical data per run, buffered writes, 5 repetitions with the two
configurations interleaved, `main` at `6b65b3c`. Raw reports: `2026-12-23-windows-nvme-large-values.jsonl`.
Produced by `bench/run-blobs.sh` and `python bench/summarize.py --paired`.

"On" means `blob_value_threshold=512`: values of 512 bytes or more go to blob
files. The 100-byte rows also include a threshold of 32, which pushes small
values into blob files on purpose, to show what that costs. Every number in the
table is the median per-repetition ratio of on to off, so **above 1.00 is better
for throughput and worse for disk, p99 and write amplification.** The feature
was engaged in every "on" run (3 to 9 blob files, about 190 MiB written through
them), so a flat result is a result, not a no-op.

| workload | value B | keys | engine / config | n | throughput x | p99 x | disk x | space amp x | write amp x | blob garbage MiB | peak RSS x |
|---|---|---|---|---|---|---|---|---|---|---|---|
| fillrandom | 100 | 1,000,000 | ferritedb (blob_value_threshold=32) | 5 | 0.99 | 0.94 | 1.30 | 1.30 | 1.14 | 0.0 | 1.01 |
| fillrandom | 100 | 1,000,000 | ferritedb (blob_value_threshold=512) | 5 | 0.99 | 1.05 | 1.00 | 1.00 | 1.00 | 0.0 | 1.00 |
| fillrandom | 1024 | 258,111 | ferritedb (blob_value_threshold=512) | 5 | 1.01 | 0.99 | 1.02 | 1.02 | 1.00 | 0.0 | 1.01 |
| fillrandom | 4096 | 65,280 | ferritedb (blob_value_threshold=512) | 5 | 1.06 | 0.99 | 0.99 | 0.99 | 1.00 | 0.0 | 0.97 |
| fillrandom | 16384 | 16,368 | ferritedb (blob_value_threshold=512) | 5 | 0.98 | 1.01 | 1.00 | 1.00 | 0.99 | 0.0 | 0.94 |
| fillrandom | 65536 | 4,095 | ferritedb (blob_value_threshold=512) | 5 | 1.03 | 1.05 | 1.00 | 1.00 | 1.00 | 0.0 | 0.99 |
| overwrite | 100 | 1,000,000 | ferritedb (settle) (blob_value_threshold=32) | 5 | 1.00 | 1.02 | 1.50 | 1.50 | 0.94 | 34.3 | 1.13 |
| overwrite | 100 | 1,000,000 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.01 | 1.01 | 1.00 | 1.00 | 1.00 | 0.0 | 1.00 |
| overwrite | 1024 | 258,111 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.00 | 1.01 | 1.02 | 1.02 | 1.00 | 0.0 | 0.99 |
| overwrite | 4096 | 65,280 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.02 | 1.00 | 0.99 | 0.99 | 0.99 | 0.0 | 1.00 |
| overwrite | 16384 | 16,368 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.01 | 1.00 | 0.70 | 0.70 | 0.94 | 66.5 | 1.00 |
| overwrite | 65536 | 4,095 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.04 | 1.09 | 1.06 | 1.06 | 1.03 | 0.0 | 1.00 |
| readrandom | 100 | 1,000,000 | ferritedb (settle) (blob_value_threshold=32) | 5 | 0.79 | 0.89 | 1.30 | 1.30 | - | 0.0 | 1.13 |
| readrandom | 100 | 1,000,000 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.04 | 0.95 | 1.00 | 1.00 | - | 0.0 | 1.00 |
| readrandom | 1024 | 258,111 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.10 | 0.79 | 1.02 | 1.02 | - | 0.0 | 0.99 |
| readrandom | 4096 | 65,280 | ferritedb (settle) (blob_value_threshold=512) | 5 | 0.97 | 0.73 | 0.99 | 0.99 | - | 0.0 | 1.00 |
| readrandom | 16384 | 16,368 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.10 | 0.88 | 1.00 | 1.00 | - | 0.0 | 1.00 |
| readrandom | 65536 | 4,095 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.12 | 0.81 | 1.00 | 1.00 | - | 0.0 | 1.00 |
| scan | 100 | 1,000,000 | ferritedb (settle) (blob_value_threshold=32) | 5 | 0.28 | 2.09 | 1.30 | 1.30 | - | 0.0 | 1.12 |
| scan | 100 | 1,000,000 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.00 | 1.02 | 1.00 | 1.00 | - | 0.0 | 0.99 |
| scan | 1024 | 258,111 | ferritedb (settle) (blob_value_threshold=512) | 5 | 0.61 | 1.10 | 1.02 | 1.02 | - | 0.0 | 0.99 |
| scan | 4096 | 65,280 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.18 | 0.75 | 0.99 | 0.99 | - | 0.0 | 1.00 |
| scan | 16384 | 16,368 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.09 | 0.80 | 1.00 | 1.00 | - | 0.0 | 1.00 |
| scan | 65536 | 4,095 | ferritedb (settle) (blob_value_threshold=512) | 5 | 1.06 | 0.73 | 1.00 | 1.00 | - | 0.0 | 1.00 |

## What this shows

- **No write benefit at this size.** Throughput and write amplification are
  within noise (about 5%) of "off" for 1 KiB to 64 KiB values, and write
  amplification sits at 2.0 in both configurations. That is the floor
  (log plus flush): 256 MB of data barely triggers compaction, so there is almost
  nothing for blob files to save. The point of key-value separation is to stop
  rewriting large values when data is compacted down many levels, which needs
  far more data than this. **This run does not test that claim**; a larger run
  is needed before saying anything about it.
- **Reads and scans of 4 KiB and larger values are faster:** point reads 0.97-1.12
  and scans 1.06-1.18, with p99 12-27% lower. Smaller tables mean the key lookups
  touch less data.
- **Losses, as expected:**
  - Scans at 1 KiB are **39% slower** (0.61). Each value is now a separate read
    from a blob file.
  - With the threshold forced down to 32 bytes on 100-byte values, scans are
    **72% slower** (0.28), point reads 21% slower, and disk use is 30-50%
    higher. This is why the option is off by default and the threshold is 512.
- **Overwrites are noisy.** At 16 KiB, disk use fell 30% (0.70) with 66 MiB of
  garbage still waiting for collection, but at 64 KiB it rose 6%. The result
  depends on when garbage collection happened to run, so read the disk column for
  overwrite as unreliable.
- Disk use and space amplification are read after the final flush, without
  waiting for compactions, as the harness docs note.
