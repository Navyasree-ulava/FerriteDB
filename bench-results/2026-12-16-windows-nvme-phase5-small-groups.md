# Phase 5: leader-only inserts for small write groups, 2026-12-16

**Not a publishable result**, for the same reasons as the
[Phase 1 baseline](2026-12-08-windows-nvme.md). This is the before/after for the
change suggested by the Phase 5 diagnosis.

`fbee0a7` (before) against `51d6927` (after), clean trees, same Windows laptop on
AC power, `fillrandom`, buffered, 200,000 keys. 5 repetitions, builds alternating
and swapping which goes first. Raw reports: `2026-12-16-windows-nvme-phase5-small-groups.jsonl`.

| threads | value size | before, ops/s | after, ops/s | after / before | p99 us |
|---|---|---|---|---|---|
| 1 | 100 B | 74,138 | 76,463 | 1.01 (0.95-1.13) | 38 → 35 |
| 2 | 100 B | 49,380 | 55,509 | 1.09 (1.09-1.28) | 144 → 118 |
| 4 | 100 B | 54,465 | 70,204 | 1.28 (1.27-1.33) | 212 → 167 |
| 8 | 100 B | 66,989 | 92,652 | 1.36 (1.30-1.54) | 358 → 236 |
| 4 | 1 KiB | 43,387 | 51,364 | 1.20 (1.16-1.27) | 314 → 258 |

Ops/s columns are medians; the ratio is the median (min-max) of the five
per-repetition ratios. The change was kept. Groups large enough to still insert
in parallel (32 KiB of follower data or more) were not measured.
