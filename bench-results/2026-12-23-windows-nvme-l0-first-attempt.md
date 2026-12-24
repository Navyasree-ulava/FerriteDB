# Compacting L0 first: tried, not kept, 2026-12-23

**Not a publishable result**, and a negative one. Tag `attempt/l0-first`
(`a3e6284`) makes the single compaction thread take L0 ahead of any deeper level
once L0 reaches the slowdown trigger (8 files). It was measured against `main`
at `8b7b5e7` (the same build as the
[write delay attempt](2026-12-23-windows-nvme-write-delay-attempt.md)), 3
repetitions, interleaved, 100 ms timelines recorded. **Not merged.** Raw reports:
`2026-12-23-windows-nvme-l0-first-attempt.jsonl`.

Power source: Online at 24-34% during the run; the laptop went to sleep for part
of repetition 3 of the blobs-on workload, giving one write of 45 minutes, so that
pair is excluded (2 pairs remain). The reports are in the file in the order the
script's variable bug wrote them, not by repetition; the paired values below
were reassembled by repetition.

| workload | ops/s before -> after | throughput | p99 | time stalled | write amp |
|---|---|---|---|---|---|
| overwrite 16 KiB, 2 GB | 3,487 -> 3,533 | 0.97 (0.96-1.06) | 1.00 (1.00-1.07) | 20.9 s -> 19.8 s | 0.97 |
| same, large-value storage on (2 pairs) | 5,115 -> 5,087 | 0.99 (0.97-1.02) | 1.04 (1.02-1.06) | 10.3 s -> 10.4 s | 1.00 |
| fillrandom 1 KiB, 4 threads | 31,041 -> 30,198 | 0.97 (0.92-1.02) | 1.03 | none | 1.00 |
| fillrandom 100 B, 4 threads | 46,741 -> 46,736 | 0.96 (0.95-1.05) | 0.99 | none | 1.00 |

Timelines, overwrite 16 KiB (per repetition): L0 at 8 files or more for
63%, 62%, 62% of the run before and 66%, 60%, 59% after; L0 peaked at 10 in
both; the slowest write was 0.29-0.31 s before and 0.21-0.25 s after.

## What this shows

- **No effect.** Throughput, p99, time stalled and time spent with a backlog are
  all within noise. A slightly lower worst case (0.25 s against 0.30 s) is the
  only movement and three repetitions cannot confirm it.
- **The guess behind the change was wrong.** It assumed the compaction thread
  was busy on a deeper level while L0 piled up. In this workload L0 compactions
  are already what the thread does, and they are slower than writers fill L0.
- **Where this leaves T3.** Neither slowing writers nor reordering one thread's
  work changes the backlog, because compaction throughput is the limit. What
  could: more compaction parallelism (a second compaction thread, or splitting
  one compaction into key ranges that run on different threads), or less
  compaction work. That is new scope, and it is not started. T3 is **not
  claimed**, and there is still no RocksDB comparison.
