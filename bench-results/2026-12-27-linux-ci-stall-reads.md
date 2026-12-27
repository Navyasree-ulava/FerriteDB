# Reads under a write backlog, 2026-12-27 (Linux)

Stalling writers later (20/36 files in L0 instead of 8/12) speeds writes up
([2026-12-25](2026-12-25-linux-ci-stall-thresholds.md)) by letting more files
pile up, which reads have to search. This measures that cost.

`read-while-writing`: 80% overwrite, 20% read, uniform keys. GitHub-hosted
runners (4 vCPU, one machine per value size), 2 GiB of data, 2 GiB memory
limit, buffered writes, one client thread, 5 repetitions. Ratios are 20/36
against 8/12, median (min-max) of per-repetition ratios. Times below 1 are
better. Raw reports: `2026-12-27-linux-ci-stall-reads.jsonl`. Shared virtual
machines, so treat as indicative.

| value | large-value storage | throughput | read p50 | read mean | read p99 | read p99.9 |
|---|---|---|---|---|---|---|
| 1 KiB | off | 0.99 (0.96-1.05) | 1.00 (0.97-1.04) | 1.01 (0.94-1.04) | 1.03 (0.86-1.10) | 1.05 (0.88-1.20) |
| 1 KiB | on | 0.98 (0.97-1.03) | 1.01 (0.99-1.04) | 1.02 (0.96-1.04) | 0.97 (0.92-1.02) | 1.01 (0.98-1.36) |
| 4 KiB | off | 1.28 (1.19-1.36) | 1.05 (1.01-1.41) | 1.09 (1.00-1.17) | 1.07 (1.00-1.30) | 1.10 (0.80-1.11) |
| 4 KiB | on | 1.00 (1.00-1.01) | 0.99 (0.91-1.03) | 0.95 (0.79-1.05) | 0.97 (0.79-1.22) | 0.88 (0.78-1.05) |
| 16 KiB | off | 1.16 (1.14-1.20) | 1.05 (1.03-1.07) | 0.89 (0.85-0.91) | 0.61 (0.53-0.68) | 0.90 (0.80-0.99) |
| 16 KiB | on | 1.20 (1.19-1.21) | 1.02 (0.93-1.07) | 0.91 (0.88-0.92) | 0.99 (0.99-1.00) | 0.92 (0.72-1.01) |

## What this shows

- Reads hold up. The clearest cost is at 4 KiB without large-value storage,
  where typical reads are 5-10% slower while throughput is 28% higher.
- At 16 KiB, p99 without large-value storage and mean read time are better with
  20/36.
- At 1 KiB writers never stalled in either setting, so those rows say little
  about reading during a backlog.
- Not measured: several reader threads, or data much larger than 2 GiB.

On this evidence 20/36 became the default.
