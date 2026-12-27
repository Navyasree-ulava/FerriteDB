# Smooth write latency (Phase 5, step D2, target T3)

Status: commit 1 (timeline) is done. Commit 2 (proportional delay) was built
and measured and **not kept**: it did not reduce the L0 backlog and made p99
worse ([results](../bench-results/2026-12-23-windows-nvme-write-delay-attempt.md),
tag `attempt/write-delay`). Commit 3 (compact L0 first) was built and measured
and **not kept either**: no change at all
([results](../bench-results/2026-12-23-windows-nvme-l0-first-attempt.md), tag
`attempt/l0-first`). The backlog is limited by compaction throughput, so the next
idea, splitting a compaction across threads, was then built and measured on
Linux and **not kept**
([results](../bench-results/2026-12-24-linux-ci-subcompaction.md)). Target T3 in the [roadmap](ROADMAP.md) is
p99/p99.9 write latency under sustained load, against RocksDB. This document
says what goes wrong today, what to measure first, and what to change.

## 1. How stalls work today

The defaults shown here were 8 and 12 when this was written; they have been 20
and 36 since 2026-12-27 ([why](../bench-results/2026-12-27-linux-ci-stall-reads.md)).

All of it is in `DbInner::make_room` (`crates/ferrite-lsm/src/db.rs`), which a
group-commit leader calls before writing its group, while holding `log`:

| L0 files (defaults) | what happens |
|---|---|
| < 8 (`level0_slowdown_writes_trigger`) | nothing |
| >= 8 | the leader sleeps a fixed `SLOWDOWN_DELAY` of 1 ms, once per group, whatever the group's size; `slowdowns += 1` |
| >= 12 (`level0_stop_writes_trigger`), and the memtable is full | the leader waits on `done_cv` until a compaction finishes; `stops += 1` |
| any, with `max_write_buffer_number` (2) memtables and the active one full | same wait, for a flush |

Because the leader holds `log`, every other writer queues behind the sleep or
the wait. There is one compaction thread; `compaction::pick` takes the level
with the highest score (L0: files / 4; other levels: bytes / limit), so an
L1->L2 job with a higher score runs while L0 piles up behind it.

**Observed failure mode.** The blob GC cutoff runs
([2026-12-23](../bench-results/2026-12-23-windows-nvme-blob-gc-cutoff.md);
overwrite, 16 KiB values, 2 GB, 1 thread, Windows) show it in `engine_stats`:

| config | elapsed | stalled | slowdowns | stops | p99 | p99.9 | max |
|---|---|---|---|---|---|---|---|
| blobs off | 30.2 s | 16.2 s (54%) | 10,367 (7.9% of writes) | 3 | 1.98 ms | 4.5 ms | 190 ms |
| cutoff 0.25 | 36.9 s | 22.2 s (60%) | 14,297 (10.9%) | 1 | 2.10 ms | 5.1 ms | 224 ms |
| cutoff 0 | 13.7 s | 0.6 s | 0 | 4 | 0.43 ms | 1.6 ms | 461 ms |

What this tells us:

- **The p99 is the sleep.** More than 1% of writes slept, and each sleep cost
  about 1.55 ms (stall time / slowdowns, an upper bound because a few stops
  are included). So p99 ~ 2 ms is set by `SLOWDOWN_DELAY`, not by I/O.
- **The max is a stop.** Hundreds of milliseconds with no progress at all.
  In the cutoff-0 run there were no slowdowns, so L0 never reached 8 files,
  let alone 12: those four stops waited for a **flush** (both memtables
  full), not for compaction. An L0-based delay alone would not touch them.
- **The fixed delay is unfair per byte.** 1 ms per group is ~10 MB/s for a
  16 KiB write but ~0.1 MB/s for a 100 B write. It also does not grow: at 11
  L0 files it is the same 1 ms as at 8, and then it jumps to "stop".
- We cannot yet say *when* stalls happen in a run: the report has totals only.

## 2. Measure first: a per-interval timeline in the harness

Add `--interval-ms N` (off by default; 100 is the intended value) to
`ferrite-bench`. With it the report gains one optional field:

```json
"timeline": { "interval_ms": 100,
  "ops": [..], "write_p99_us": [..], "write_max_us": [..],
  "l0_files": [..], "imm_memtables": [..], "stall_micros": [..] }
```

- Each client thread keeps one small histogram per interval (2 significant
  digits, a few KB each), indexed by the op's **completion** time since the
  timed phase was released. A 400 ms stop then shows as empty intervals
  followed by one slow op. Threads' histograms are merged per interval.
- A sampler thread reads `Db::stats()` once per interval for the gauges and
  the `stall_micros` delta. `stats()` loads the SuperVersion without a lock,
  so 10 calls a second do not perturb the run. Other engines get only `ops`
  and the latency arrays.
- **Schema impact: additive.** The field is omitted without the flag, so
  `schema_version` stays 3, as with `compressibility`. A 60 s run is ~600
  entries per array, ~15 KB per report line.
- `bench/summarize.py --timeline` prints, per run: intervals with zero ops,
  the worst interval's ops as a fraction of the median interval, and the
  largest per-interval p99. These are the "smoothness" numbers for T3.

## 3. Proportional write delay

Replace the fixed 1 ms with a **write rate** that falls smoothly as pressure
rises, and charge each group for its bytes:

```
p_l0      = clamp((L0 - slowdown + 1) / (stop - slowdown + 1), 0, 1)
p_pending = clamp(pending_bytes / soft_pending_limit - 1, 0, 1)
p         = max(p_l0, p_pending)                 # 0 = no pressure
rate      = delayed_write_rate * 2^(-4p)         # full rate down to 1/16
debt     += group_bytes / rate                   # when p > 0, else debt = 0
```

- `pending_bytes`: L0 bytes once L0 is at its trigger, plus, for each of
  L1..L5, bytes over its limit. Computed when a Version is installed.
- New options: `delayed_write_rate` (start at 16 MiB/s, RocksDB's default,
  and revisit with the timeline) and `soft_pending_compaction_bytes_limit`
  (start at 4 x `max_bytes_for_level_base`). The stop trigger stays as the
  last resort; there is **no** new stop condition on pending bytes, since that
  would be another abrupt stall.
- **Batch the sleeps.** The leader sleeps only once `debt` reaches a floor of
  2 ms, sleeps `debt`, then subtracts the time it *actually* slept (so
  oversleeping is credited, not paid twice). `debt` lives in `LogState`,
  which only the leader touches, so it needs no atomics.
- Charging by bytes makes group commit fair: a bigger group pays more, and
  writers that queued during a sleep form one larger group.
- Flush-bound stops (section 1): the same pressure input could include "the
  active memtable is the last one allowed and more than half full". Whether
  that is worth it, or whether raising `max_write_buffer_number` to 3 is
  simpler, is decided from the timeline, not now.

## 4. Compaction prioritisation and rate limiting

**Worth doing: L0 first under pressure.** In `compaction::pick`, when L0 has
at least `level0_slowdown_writes_trigger` files, pick L0->L1 regardless of
other scores. It is a few lines, and it attacks the cause of the delay rather
than its symptom. Below the slowdown trigger, scoring is unchanged, so L1 is
not starved in steady state. Forced blob GC stays after size-based picks.

**Not now: a compaction I/O rate limiter.** Our measured problem is that
compaction cannot keep up; throttling it makes that worse. RocksDB's limiter
mainly protects foreground *reads* from compaction bandwidth on a shared
disk, which T3 does not measure, and our runs fit in the page cache, so I/O
bursts are absorbed. Revisit only if the timeline shows p99 spikes while L0
is *low* that line up with compaction output (for example at `fsync`).

**Not now: preempting a running L1+ compaction or a second compaction
thread.** Both would let L0 skip ahead of a long L1->L2 job, but they break
the invariant that only one thread removes files from a version
(ARCHITECTURE.md) and need Opus-level concurrency work. Prioritising at pick
time bounds the wait to one job; measure that first.

## 5. Risks

- **Starving compaction.** The delay itself does not slow compaction, but
  "L0 first" can let L1 grow past its limit, making every L0->L1 job bigger
  (it overlaps all of L1) and raising write amplification. `p_pending`
  pushes back on that; watch write amplification in the results.
- **Delay too gentle or too harsh.** Too gentle: L0 still reaches the stop
  trigger and the max does not improve. Too harsh: throughput drops for no
  tail benefit. The timeline is how we tune `delayed_write_rate`.
- **Group commit.** The sleep happens while holding `log`, as today, so all
  writers wait together. With `Sync` durability the WAL sync after the sleep
  is shared by a larger group, which is fine; with 8 threads, a 2 ms sleep
  shows up in every queued writer's latency at once.
- **Windows timer resolution.** We measured ~1.55 ms for a 1 ms sleep, so
  sleeps below ~1-2 ms are not available, and on machines where `sleep`
  falls back to the default 15.6 ms tick each sleep could be 15 ms. Batching
  debt to a 2 ms floor and crediting actual sleep time handles both. We do
  not spin: on this 2P+4E laptop a spinning leader competes with the
  compaction thread. A unit test with a fake clock checks the arithmetic; a
  1-second microbenchmark of `thread::sleep(1 ms)` goes in the results.
- **p99 has a floor.** If more than 1% of groups sleep, p99 includes a
  sleep (~2 ms). Smoothing lowers p99.9 and the max; only less total delay
  (section 4) lowers p99.
- **No new hangs.** The delay never waits on a condition and each sleep is
  capped (100 ms), so the "a stalled leader always wakes" argument in
  ARCHITECTURE.md is unchanged.

## 6. Measuring success, and what we publish

Workloads, each 5 repetitions, builds alternated, paired ratios
([BENCHMARKING.md](BENCHMARKING.md)): the stall case above (overwrite, 16 KiB,
2 GB, blobs off, and cutoff 0 for flush-bound stops); fillrandom 100 B,
1 and 8 threads, buffered and `Sync`. All with `--interval-ms 100`.
Baseline is the build from commit 1 (run from its checkout: `git_sha` comes
from the working directory).

Success: in the stall case, write p99.9 and max at least 2x lower, no
zero-op intervals, worst interval at least half the median, and throughput
at least 0.95x. Publish regardless: throughput change on every workload, p99
if it is not lower (it may not be, see the floor above), write amplification,
and any workload that got slower. T3 is a comparison with RocksDB; until that
is run, and Linux numbers exist, T3 is **not claimed**.

## 7. Commits (at most 4)

1. **Add a per-interval timeline to the benchmark harness** (Sonnet).
   `bench/ferrite-bench/src/{metrics.rs,runner.rs,report.rs,engines/ferritedb.rs}`,
   `bench/summarize.py`, `docs/BENCHMARKING.md`. Tests: bucketing and merge
   of interval histograms; report without the flag serialises as before.
2. **Replace the fixed slowdown with a proportional write delay** (Opus).
   `crates/ferrite-lsm/src/{db.rs,options.rs,stats.rs,background_tests.rs}`,
   new `write_delay.rs` (pure pressure/rate/debt functions, unit-tested with a
   fake clock), `docs/ARCHITECTURE.md`. Update
   `slowdowns_are_counted_once_per_group`; add a test that delay grows with
   L0 count and that large groups pay more than small ones.
3. **Compact L0 first when it reaches the slowdown trigger** (Sonnet).
   `crates/ferrite-lsm/src/compaction.rs` and its tests, `docs/ARCHITECTURE.md`.
   Test: with L0 at the trigger and L1 over its limit, `pick` returns L0.
4. **Record the write latency results** (Sonnet runs the script, main agent
   reviews). `bench-results/<date>-windows-nvme-write-latency.{md,jsonl}`,
   the timeline plot data, `docs/ROADMAP.md` (T3 status, and the decision not
   to rate-limit compaction yet).

Each commit passes the five checks in CLAUDE.md; 2 and 3 are independent and
each can be reverted alone.

## Open risks

- The flush-bound stops (the worst max, 461 ms) are not addressed by L0 or
  pending-bytes pressure; the fix depends on what the timeline shows.
- `delayed_write_rate` and the pending-bytes limit start from borrowed
  defaults and must be tuned on measured data, on Windows only for now.
- p99 may not improve at all while any delay is active, because of the
  Windows sleep floor; the win may be limited to p99.9 and max.
- L0-first picking may raise write amplification on long runs.
- No RocksDB comparison and no Linux numbers yet, so T3 cannot be claimed.
